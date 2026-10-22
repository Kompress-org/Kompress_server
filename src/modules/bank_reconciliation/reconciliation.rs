use crate::column_types::money as amounts;
use jiff_sqlx::ToSqlx;
use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{bindings, matching, model, storage};
use crate::column_types::money::{IsoMoney, money_text, money_to_proto};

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
        for record in bindings::records(connection, &source).await? {
            if record.date < binding.ledger_start_date || record.date > input.through_date {
                continue;
            }
            if record.currency() != binding.currency {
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
    let mut fingerprint = ledger_fingerprint(&binding, &ledger);
    let rows = sqlx::query("SELECT id, statement, issues FROM bank_statements WHERE schema_id = $1 AND binding_id = $2 AND from_date >= $3 AND to_date <= $4 ORDER BY from_date, to_date, id")
        .bind(schema).bind(model::id(&binding.id)?).bind(start.to_sqlx()).bind(end.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let opening =
        amounts::read_money_proto_in(binding.ledger_opening_balance.as_ref(), &binding.currency)?;
    let closing = amounts::sum(
        &binding.currency,
        std::iter::once(opening).chain(ledger.iter().map(|record| record.amount)),
    )?;
    let mut report = api::Reconciliation {
        binding_id: binding.id.clone(),
        through_date: input.through_date.clone(),
        ledger_opening_balance: Some(money_to_proto(&opening)),
        ledger_closing_balance: Some(money_to_proto(&closing)),
        created_at: storage::timestamp(connection).await?,
        ..Default::default()
    };
    let mut coverage = model::Coverage::new(start);
    let mut covered_ledger = HashMap::<model::RecordKey, IsoMoney>::new();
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
        let ledger_opening = amounts::sum(
            &binding.currency,
            std::iter::once(opening).chain(
                ledger
                    .iter()
                    .filter(|record| record.date < statement.from_date)
                    .map(|record| record.amount),
            ),
        )?;
        let ledger_closing = amounts::sum(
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
        let statement_opening =
            amounts::read_money_proto_in(statement.opening_balance.as_ref(), &binding.currency)?;
        let statement_closing =
            amounts::read_money_proto_in(statement.closing_balance.as_ref(), &binding.currency)?;
        if !statement_opening
            .eq(&ledger_opening)
            .map_err(crate::error::money)?
        {
            report.issues.push(model::issue(
                api::IssueKind::BalanceDifference,
                crate::i18n::text_args(
                    "server-bank-opening-difference",
                    &[
                        ("reference", statement.bank_reference.clone()),
                        ("bank", money_text(&statement_opening)),
                        ("ledger", money_text(&ledger_opening)),
                    ],
                ),
                true,
            ));
        }
        if !statement_closing
            .eq(&ledger_closing)
            .map_err(crate::error::money)?
        {
            report.issues.push(model::issue(
                api::IssueKind::BalanceDifference,
                crate::i18n::text_args(
                    "server-bank-closing-difference",
                    &[
                        ("reference", statement.bank_reference.clone()),
                        ("bank", money_text(&statement_closing)),
                        ("ledger", money_text(&ledger_closing)),
                    ],
                ),
                true,
            ));
        }
        if report.statement_opening_balance.is_none() {
            report.statement_opening_balance = Some(money_to_proto(&statement_opening));
        }
        if coverage.covered.is_none_or(|previous| to >= previous) {
            report.statement_closing_balance = Some(money_to_proto(&statement_closing));
        }
        let entry_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT entry_id FROM bank_statement_entries WHERE statement_id = $1 ORDER BY ordinal",
        )
        .bind(model::id(&statement.id)?)
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let mut statement_ledger = HashMap::<model::RecordKey, IsoMoney>::new();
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
                    let key = model::RecordKey::parse(reference)?;
                    let amount = amounts::read_money_proto_in(allocation.amount.as_ref(), &binding.currency)?;
                    let zero = amounts::zero(&binding.currency)?;
                    let current = statement_ledger.entry(key).or_insert(zero);
                    *current = amounts::add(*current, amount)?;
                    if first_seen {
                        let current = covered_ledger.entry(key).or_insert(zero);
                        *current = amounts::add(*current, amount)?;
                    }
                    if !ledger.iter().any(|record| {
                        record.key == key
                            && record.date >= statement.from_date
                            && record.date <= statement.to_date
                    }) {
                        report.issues.push(api::Issue {
                            entry_id: entry.id.clone(),
                            record_id: key.row_id.to_string(),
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
            let allocated = match statement_ledger.get(&record.key) {
                Some(allocated) => *allocated,
                None => amounts::zero(record.currency())?,
            };
            let record_amount = record.amount.abs();
            if !allocated.eq(&record_amount).map_err(crate::error::money)? {
                let kind = if allocated.is_zero() {
                    api::IssueKind::MissingBank
                } else {
                    api::IssueKind::AmountDifference
                };
                report.issues.push(api::Issue {
                    record_id: record.key.row_id.to_string(),
                    ..model::issue(
                        kind,
                        crate::i18n::text_args(
                            "server-bank-allocation-difference",
                            &[
                                ("id", record.key.row_id.to_string()),
                                ("record", money_text(&record_amount)),
                                ("allocated", money_text(&allocated)),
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
        if !covered_ledger.contains_key(&record.key) {
            report.issues.push(api::Issue {
                record_id: record.key.row_id.to_string(),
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

/// The binding and ledger part of a run's source fingerprint. Money goes in
/// only as `money_to_proto`, never as hand-made text, so equal amounts hash
/// alike however many decimals they were stored with: `10.5` and `10.50` EUR
/// give the same fingerprint. The test below guards this.
fn ledger_fingerprint(binding: &api::Binding, ledger: &[bindings::Record]) -> Vec<u8> {
    let mut fingerprint = binding.encode_to_vec();
    for record in ledger {
        fingerprint.extend(record.reference().encode_to_vec());
        fingerprint.extend(money_to_proto(&record.amount).encode_to_vec());
        fingerprint.extend(record.date.as_bytes());
    }
    fingerprint
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(amount: &str) -> bindings::Record {
        bindings::Record {
            key: model::RecordKey {
                kind: api::SourceKind::Ledger,
                table_id: 1,
                row_id: 2,
            },
            revision: 3,
            amount: amounts::money(amount, "EUR").unwrap(),
            date: "2026-09-01".into(),
            payment_reference: String::new(),
            counterparty: String::new(),
            links: Vec::new(),
        }
    }

    #[test]
    fn equal_amounts_give_the_same_ledger_fingerprint() {
        let binding = api::Binding {
            ledger_opening_balance: Some(money_to_proto(&amounts::money("100", "EUR").unwrap())),
            currency: "EUR".into(),
            ..Default::default()
        };
        let fingerprint = ledger_fingerprint(&binding, &[record("10.5")]);
        for amount in ["10.50", "10.500"] {
            assert_eq!(fingerprint, ledger_fingerprint(&binding, &[record(amount)]));
        }
        assert_ne!(fingerprint, ledger_fingerprint(&binding, &[record("10.51")]));
    }
}
