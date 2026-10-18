use jiff_sqlx::ToSqlx;
use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use rust_decimal::Decimal;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{bindings, matching, model, storage};
use crate::column_types::money::format_decimal;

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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-fd9df20f70d3",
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
        let source = bindings::source(connection, schema, Some(role), &binding, mapping).await?;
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
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-eeb690d8e362",
                ));
            }
            ledger.push(record);
        }
    }
    if source_count == 0 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-3340b2f5aa71",
        ));
    }
    let mut fingerprint = binding.encode_to_vec();
    for record in &ledger {
        fingerprint.extend(record.reference.encode_to_vec());
        fingerprint.extend(format_decimal(&record.amount).as_bytes());
        fingerprint.extend(record.date.as_bytes());
    }
    let rows = sqlx::query("SELECT id, statement, issues FROM bank_statements WHERE schema_id = $1 AND binding_id = $2 AND from_date >= $3 AND to_date <= $4 ORDER BY from_date, to_date, id")
        .bind(schema).bind(model::id(&binding.id)?).bind(start.to_sqlx()).bind(end.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let opening = model::decimal(&binding.ledger_opening_balance)?;
    let closing = model::sum(
        &binding.currency,
        std::iter::once(opening).chain(ledger.iter().map(|record| record.amount)),
    )?;
    let mut report = api::Reconciliation {
        binding_id: binding.id.clone(),
        through_date: input.through_date.clone(),
        ledger_opening_balance: format_decimal(&opening),
        ledger_closing_balance: format_decimal(&closing),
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
                crate::i18n::text_args(
                    "server-bank-coverage-gap",
                    &[
                        ("from", expected.to_string()),
                        (
                            "to",
                            from.yesterday()
                                .map_err(crate::error::internal)?
                                .to_string(),
                        ),
                    ],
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
            &binding.currency,
            std::iter::once(opening).chain(
                ledger
                    .iter()
                    .filter(|record| record.date < statement.from_date)
                    .map(|record| record.amount),
            ),
        )?;
        let ledger_closing = model::sum(
            &binding.currency,
            std::iter::once(ledger_opening).chain(
                ledger
                    .iter()
                    .filter(|record| {
                        record.date >= statement.from_date && record.date <= statement.to_date
                    })
                    .map(|record| record.amount),
            ),
        )?;
        if !model::money(
            model::decimal(&statement.opening_balance)?,
            &binding.currency,
        )?
        .eq(&model::money(ledger_opening, &binding.currency)?)
        .map_err(Status::out_of_range)?
        {
            report.issues.push(model::issue(
                api::IssueKind::BalanceDifference,
                crate::i18n::text_args(
                    "server-bank-opening-difference",
                    &[
                        ("reference", statement.bank_reference.clone()),
                        ("bank", statement.opening_balance.clone()),
                        ("ledger", format_decimal(&ledger_opening)),
                    ],
                ),
                true,
            ));
        }
        if !model::money(
            model::decimal(&statement.closing_balance)?,
            &binding.currency,
        )?
        .eq(&model::money(ledger_closing, &binding.currency)?)
        .map_err(Status::out_of_range)?
        {
            report.issues.push(model::issue(
                api::IssueKind::BalanceDifference,
                crate::i18n::text_args(
                    "server-bank-closing-difference",
                    &[
                        ("reference", statement.bank_reference.clone()),
                        ("bank", statement.closing_balance.clone()),
                        ("ledger", format_decimal(&ledger_closing)),
                    ],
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
                        crate::i18n::text_args(
                            "server-bank-transaction-unmatched",
                            &[("id", entry.id.clone())],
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
                            crate::i18n::text("server-575f29234d16"),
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
                    let reference = allocation.record.as_ref().ok_or_else(|| {
                        crate::i18n::status(tonic::Code::DataLoss, "server-ae0f8bb7b39b")
                    })?;
                    let key = (reference.table_id.clone(), reference.row_id.clone());
                    let amount = model::decimal(&allocation.amount)?;
                    let current = statement_ledger.entry(key.clone()).or_default();
                    *current = model::sum(&binding.currency, [*current, amount])?;
                    if first_seen {
                        let current = covered_ledger.entry(key).or_default();
                        *current = model::sum(&binding.currency, [*current, amount])?;
                    }
                    if !ledger.iter().any(|record| {
                        record.reference.table_id == reference.table_id
                            && record.reference.row_id == reference.row_id
                            && record.date >= statement.from_date
                            && record.date <= statement.to_date
                    }) {
                        report.issues.push(api::Issue {
                            entry_id: entry.id.clone(),
                            record_id: reference.row_id.clone(),
                            ..model::issue(
                                api::IssueKind::MissingLedger,
                                crate::i18n::text("server-7cfe2e6fa3c5"),
                                true,
                            )
                        });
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
            let record_amount = model::money(record.amount, &record.currency)?.abs();
            let allocated = model::money(amount, &record.currency)?;
            if !allocated.eq(&record_amount).map_err(Status::out_of_range)? {
                let kind = if allocated.is_zero() {
                    api::IssueKind::MissingBank
                } else {
                    api::IssueKind::AmountDifference
                };
                report.issues.push(api::Issue {
                    record_id: record.reference.row_id.clone(),
                    ..model::issue(
                        kind,
                        crate::i18n::text_args(
                            "server-bank-allocation-difference",
                            &[
                                ("id", record.reference.row_id.clone()),
                                ("record", format_decimal(record_amount.amount())),
                                ("allocated", format_decimal(&amount)),
                            ],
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
            crate::i18n::text("server-02b02f82a249"),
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
                    crate::i18n::text("server-68b91ad654f3"),
                    true,
                )
            });
        }
    }
    report.source_fingerprint = crate::digest::sha256_hex(&fingerprint);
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
