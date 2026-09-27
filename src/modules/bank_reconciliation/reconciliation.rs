use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{bindings, matching, model, storage};

pub(super) async fn run(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: api::ReconcileRequest,
) -> Result<api::Reconciliation, Status> {
    storage::lock(connection, schema).await?;
    let binding = storage::binding(connection, schema, &input.binding_id).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    let end = model::date(&input.through_date)?;
    let start = model::date(&binding.ledger_start_date)?;
    if end < start {
        return Err(Status::invalid_argument(
            "Reconciliation end precedes the ledger opening date",
        ));
    }
    let mut ledger = Vec::new();
    let mut source_count = 0;
    for mapping in binding
        .sources
        .iter()
        .filter(|source| source.kind == api::SourceKind::Ledger as i32)
    {
        source_count += 1;
        let source = bindings::source(connection, schema, role, &binding, mapping).await?;
        let sql = format!(
            "LOCK TABLE {} IN SHARE MODE",
            source.table.physical_relation()
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        for record in bindings::records(connection, &source, &binding).await? {
            if record.date < binding.ledger_start_date || record.date > input.through_date {
                continue;
            }
            if record.currency != binding.currency {
                return Err(Status::failed_precondition(
                    "Ledger movement currency differs from the bank account; map account-currency amounts",
                ));
            }
            ledger.push(record);
        }
    }
    if source_count == 0 {
        return Err(Status::failed_precondition(
            "Configure a ledger source before reconciling balances",
        ));
    }
    let mut fingerprint = binding.encode_to_vec();
    for record in &ledger {
        fingerprint.extend(record.reference.encode_to_vec());
        fingerprint.extend(record.amount.to_string().as_bytes());
        fingerprint.extend(record.date.as_bytes());
    }
    let rows = sqlx::query("SELECT id, statement, issues FROM bank_statements WHERE schema_id = $1 AND binding_id = $2 AND from_date >= $3::TEXT::DATE AND to_date <= $4::TEXT::DATE ORDER BY from_date, to_date, id")
        .bind(schema).bind(model::id(&binding.id)?).bind(&binding.ledger_start_date).bind(&input.through_date).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let opening = model::decimal(&binding.ledger_opening_balance)?;
    let closing =
        model::sum(std::iter::once(opening).chain(ledger.iter().map(|record| record.amount)))?;
    let mut report = api::Reconciliation {
        binding_id: binding.id.clone(),
        through_date: input.through_date.clone(),
        ledger_opening_balance: opening.to_string(),
        ledger_closing_balance: closing.to_string(),
        created_at: storage::timestamp(connection).await?,
        ..Default::default()
    };
    let mut coverage = model::Coverage::new(start);
    let mut covered_ledger = HashMap::<(String, String), Decimal>::new();
    let mut seen_entries = HashSet::new();
    for row in rows {
        let statement: api::Statement = storage::decode(
            &row.try_get::<Vec<u8>, _>("statement")
                .map_err(crate::error::internal)?,
        )?;
        fingerprint.extend(statement.encode_to_vec());
        let issue_count = report.issues.len();
        let from = model::date(&statement.from_date)?;
        let to = model::date(&statement.to_date)?;
        let expected = coverage.expected()?;
        if from > expected {
            report.issues.push(model::issue(
                api::IssueKind::StatementGap,
                format!(
                    "No statement coverage from {expected} to {}",
                    from.yesterday().map_err(crate::error::internal)?
                ),
                true,
            ));
        }
        let saved_issues: api::ImportPreview = storage::decode(
            &row.try_get::<Vec<u8>, _>("issues")
                .map_err(crate::error::internal)?,
        )?;
        for mut issue in saved_issues
            .issues
            .into_iter()
            .filter(|issue| issue.kind == api::IssueKind::IncompleteCoverage as i32)
        {
            issue.blocking = true;
            report.issues.push(issue);
        }
        let ledger_opening = model::sum(
            std::iter::once(opening).chain(
                ledger
                    .iter()
                    .filter(|record| record.date < statement.from_date)
                    .map(|record| record.amount),
            ),
        )?;
        let ledger_closing = model::sum(
            std::iter::once(ledger_opening).chain(
                ledger
                    .iter()
                    .filter(|record| {
                        record.date >= statement.from_date && record.date <= statement.to_date
                    })
                    .map(|record| record.amount),
            ),
        )?;
        if model::decimal(&statement.opening_balance)? != ledger_opening {
            report.issues.push(model::issue(
                api::IssueKind::BalanceDifference,
                format!(
                    "{} opening: bank {}, ledger {ledger_opening}",
                    statement.bank_reference, statement.opening_balance
                ),
                true,
            ));
        }
        if model::decimal(&statement.closing_balance)? != ledger_closing {
            report.issues.push(model::issue(
                api::IssueKind::BalanceDifference,
                format!(
                    "{} closing: bank {}, ledger {ledger_closing}",
                    statement.bank_reference, statement.closing_balance
                ),
                true,
            ));
        }
        if report.statement_opening_balance.is_empty() {
            report.statement_opening_balance = statement.opening_balance.clone();
        }
        if coverage.covered.is_none_or(|previous| to >= previous) {
            report.statement_closing_balance = statement.closing_balance.clone();
        }
        let entry_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT entry_id FROM bank_statement_entries WHERE statement_id = $1 ORDER BY ordinal",
        )
        .bind(model::id(&statement.id)?)
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let mut statement_ledger = HashMap::<(String, String), Decimal>::new();
        for entry_id in entry_ids {
            let (_, mut entry) = storage::entry(connection, schema, &entry_id.to_string()).await?;
            let matches = storage::matches(connection, schema, entry_id).await?;
            for matching in &matches {
                fingerprint.extend(matching.encode_to_vec());
            }
            matching::states(connection, schema, role, &binding, &mut entry, &matches).await?;
            if entry.ledger_state != api::EntryState::Matched as i32 {
                let kind = if entry.ledger_state == api::EntryState::Conflict as i32 {
                    api::IssueKind::StaleMatch
                } else {
                    api::IssueKind::MissingLedger
                };
                report.issues.push(api::Issue {
                    entry_id: entry.id.clone(),
                    ..model::issue(
                        kind,
                        format!(
                            "Bank transaction {} is not fully matched to the current ledger",
                            entry.id
                        ),
                        true,
                    )
                });
                if entry
                    .bank_transaction_code
                    .split('/')
                    .any(|code| matches!(code, "CHRG" | "FEES"))
                {
                    report.issues.push(api::Issue {
                        entry_id: entry.id.clone(),
                        ..model::issue(
                            api::IssueKind::Fee,
                            "Bank fee needs an explicit accounting entry",
                            true,
                        )
                    });
                }
            }
            let first_seen = seen_entries.insert(entry_id);
            for matching in matches.iter().filter(|matching| {
                matching.kind == api::SourceKind::Ledger as i32
                    && matching.state == api::MatchState::Confirmed as i32
            }) {
                for allocation in &matching.allocations {
                    let reference = allocation
                        .record
                        .as_ref()
                        .ok_or_else(|| Status::data_loss("Missing ledger reference"))?;
                    let key = (reference.table_id.clone(), reference.row_id.clone());
                    let amount = model::decimal(&allocation.amount)?;
                    let current = statement_ledger.entry(key.clone()).or_default();
                    *current = model::sum([*current, amount])?;
                    if first_seen {
                        let current = covered_ledger.entry(key).or_default();
                        *current = model::sum([*current, amount])?;
                    }
                    if !ledger.iter().any(|record| {
                        record.reference.table_id == reference.table_id
                            && record.reference.row_id == reference.row_id
                            && record.date >= statement.from_date
                            && record.date <= statement.to_date
                    }) {
                        report.issues.push(api::Issue { entry_id: entry.id.clone(), record_id: reference.row_id.clone(), ..model::issue(api::IssueKind::MissingLedger, "Matched ledger movement falls outside this statement period or is no longer available", true) });
                    }
                }
            }
        }
        for record in ledger
            .iter()
            .filter(|record| record.date >= statement.from_date && record.date <= statement.to_date)
        {
            let amount = statement_ledger
                .get(&(
                    record.reference.table_id.clone(),
                    record.reference.row_id.clone(),
                ))
                .copied()
                .unwrap_or_default();
            if amount != record.amount.abs() {
                let kind = if amount.is_zero() {
                    api::IssueKind::MissingBank
                } else {
                    api::IssueKind::AmountDifference
                };
                report.issues.push(api::Issue {
                    record_id: record.reference.row_id.clone(),
                    ..model::issue(
                        kind,
                        format!(
                            "Ledger record {} has amount {} but bank allocations total {amount}",
                            record.reference.row_id,
                            record.amount.abs()
                        ),
                        true,
                    )
                });
            }
        }
        coverage.observe(from, to, issue_count == report.issues.len())?;
        report.reconciled_through = coverage
            .reconciled
            .map(|date| date.to_string())
            .unwrap_or_default();
    }
    if coverage.covered.is_none_or(|date| date < end) {
        report.issues.push(model::issue(
            api::IssueKind::StatementGap,
            "Statement coverage does not reach the requested end date",
            true,
        ));
    }
    for record in &ledger {
        if !covered_ledger.contains_key(&(
            record.reference.table_id.clone(),
            record.reference.row_id.clone(),
        )) {
            report.issues.push(api::Issue {
                record_id: record.reference.row_id.clone(),
                ..model::issue(
                    api::IssueKind::MissingBank,
                    "Ledger movement has no bank transaction in the covered statements",
                    true,
                )
            });
        }
    }
    report.source_fingerprint = model::sha256(&fingerprint);
    let id: i64 = sqlx::query_scalar("INSERT INTO bank_reconciliation_runs (schema_id, binding_id, report, actor) VALUES ($1, $2, $3, $4) RETURNING id")
        .bind(schema).bind(model::id(&binding.id)?).bind(report.encode_to_vec()).bind(actor).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    report.id = id.to_string();
    sqlx::query("UPDATE bank_reconciliation_runs SET report = $3 WHERE schema_id = $1 AND id = $2")
        .bind(schema)
        .bind(id)
        .bind(report.encode_to_vec())
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    storage::audit(
        connection,
        schema,
        model::id(&binding.id)?,
        None,
        None,
        actor,
        storage::AuditAction::Reconciled,
        "",
        &report.encode_to_vec(),
    )
    .await?;
    Ok(report)
}
