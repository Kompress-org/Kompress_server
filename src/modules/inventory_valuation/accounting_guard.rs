use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

async fn installed(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = 'inventory_accounting_obligations' AND deleted = FALSE)")
        .bind(schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)
}

// Call after locking the journal. This also observes ownership committed by a
// concurrent inventory operation before a generic writer acquired that lock.
pub(crate) async fn guard_accounting_journal(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    journal_id: i64,
) -> Result<(), Status> {
    if !installed(tx, schema_id).await? {
        return Ok(());
    }
    let owned: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_accounting_obligations WHERE schema_id = $1 AND journal_id = $2)")
        .bind(schema_id).bind(journal_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if owned {
        return Err(Status::failed_precondition(
            "This journal records accepted inventory valuation; use an inventory correction instead of adding, editing or deleting journal lines",
        ));
    }
    Ok(())
}

pub(crate) async fn guard_accounting_row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    let table = context.table;
    if !matches!(table.table_name, "general_ledger" | "journal_lines")
        || (phase == RowPhase::BeforeWrite && context.mutation == RowMutation::Insert)
        || (phase == RowPhase::AfterWrite && context.mutation == RowMutation::Delete)
    {
        return Ok(());
    }
    if !installed(tx, table.schema_id).await? {
        return Ok(());
    }
    let id = context
        .record_id
        .ok_or_else(|| crate::error::internal("Accounting row guard requires a stored row"))?;
    let journal_id = if table.table_name == "general_ledger" {
        id
    } else {
        sqlx::query_scalar(
            "SELECT journal_entry_id FROM journal_lines WHERE schema_id = $1 AND id = $2",
        )
        .bind(table.schema_id)
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?
    };
    // Row APIs can already hold a line lock. Do not wait behind the inverse
    // journal-then-line ordering used by explicit accounting operations.
    let journal: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM general_ledger WHERE schema_id = $1 AND id = $2 FOR UPDATE NOWAIT",
    )
    .bind(table.schema_id)
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        if error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref()
            == Some("55P03")
        {
            Status::aborted("The journal is being changed; retry this row operation")
        } else {
            crate::error::internal(error)
        }
    })?;
    if journal.is_none() {
        return Err(Status::failed_precondition(
            "Journal line must reference a journal in this profile",
        ));
    }
    guard_accounting_journal(tx, table.schema_id, journal_id).await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use common::proto::komp_ac::accounting as book;
    use prost_types::{Value, value::Kind};
    use rust_decimal_macros::dec;
    use sqlx::PgPool;

    use super::super::accounting_tests::{setup, update};
    use super::super::operation_tests::{movements, post, receipt};

    fn value(text: impl ToString) -> Value {
        Value {
            kind: Some(Kind::StringValue(text.to_string())),
        }
    }

    fn line() -> book::JournalLineInput {
        book::JournalLineInput {
            account: "100".into(),
            amount: "1".into(),
            side: book::JournalSide::Debit.into(),
            ..Default::default()
        }
    }

    fn owned(error: tonic::Status) {
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("inventory correction"), "{error}");
    }

    #[sqlx::test(migrations = false)]
    async fn inventory_journals_reject_generic_changes_and_allow_normal_closing(pool: PgPool) {
        let fixture = setup(&pool, false).await;
        post(
            &pool,
            &fixture,
            movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
        )
        .await;
        let (journal, original): (i64, i64) = sqlx::query_as("SELECT obligation.journal_id, MIN(line.id) FROM inventory_accounting_obligations obligation JOIN journal_lines line ON line.schema_id = obligation.schema_id AND line.journal_entry_id = obligation.journal_id WHERE obligation.schema_id = $1 GROUP BY obligation.journal_id")
            .bind(fixture.operation.schema_id).fetch_one(&pool).await.unwrap();
        owned(
            crate::modules::accounting::post_journal_for_actor(
                &pool,
                book::PostJournalRequest {
                    profile_name: "inventory_first".into(),
                    journal_id: Some(journal),
                    accounting_date: "2026-01-01".into(),
                    lines: vec![line()],
                    ..Default::default()
                },
                fixture.operation.actor_id,
            )
            .await
            .unwrap_err(),
        );
        owned(
            crate::modules::accounting::soft_delete_journal_line(
                &pool,
                book::SoftDeleteJournalLineRequest {
                    profile_name: "inventory_first".into(),
                    journal_id: journal,
                    journal_line_id: original,
                },
            )
            .await
            .unwrap_err(),
        );
        owned(
            update(
                &pool,
                &fixture,
                "journal_lines",
                original,
                HashMap::from([("amount".into(), value("99"))]),
            )
            .await
            .unwrap_err(),
        );
        owned(
            update(
                &pool,
                &fixture,
                "general_ledger",
                journal,
                HashMap::from([("description".into(), value("Changed outside valuation"))]),
            )
            .await
            .unwrap_err(),
        );
        let ordinary = crate::modules::accounting::post_journal_for_actor(
            &pool,
            book::PostJournalRequest {
                profile_name: "inventory_first".into(),
                journal_name: "ORDINARY".into(),
                currency: "EUR".into(),
                accounting_date: "2026-01-01".into(),
                lines: vec![line()],
                ..Default::default()
            },
            fixture.operation.actor_id,
        )
        .await
        .unwrap();
        owned(
            update(
                &pool,
                &fixture,
                "journal_lines",
                ordinary.lines[0].id,
                HashMap::from([
                    ("journal_entry_id".into(), value(journal)),
                    ("line_number".into(), value(3)),
                ]),
            )
            .await
            .unwrap_err(),
        );
        owned(
            update(
                &pool,
                &fixture,
                "journal_lines",
                original,
                HashMap::from([
                    ("journal_entry_id".into(), value(ordinary.id)),
                    ("line_number".into(), value(3)),
                ]),
            )
            .await
            .unwrap_err(),
        );
        let unchanged: (i64, i32) =
            sqlx::query_as("SELECT journal_entry_id, line_number FROM journal_lines WHERE id = $1")
                .bind(ordinary.lines[0].id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(unchanged, (ordinary.id, 1));
        crate::modules::accounting::close_journal(
            &pool,
            book::CloseJournalRequest {
                profile_name: "inventory_first".into(),
                journal_id: journal,
            },
            fixture.operation.actor_id,
        )
        .await
        .unwrap();
        owned(
            crate::modules::accounting::correct_journal(
                &pool,
                book::CorrectJournalRequest {
                    profile_name: "inventory_first".into(),
                    journal_id: journal,
                    tax_point_date: "2026-01-01".into(),
                    corrections: vec![book::JournalLineCorrection {
                        journal_line_id: original,
                        currency: "EUR".into(),
                        correction_reason: "Must use valuation correction".into(),
                        replacement: Some(line()),
                    }],
                },
                fixture.operation.actor_id,
            )
            .await
            .unwrap_err(),
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM journal_lines WHERE journal_entry_id = $1 AND deleted = FALSE"
            )
            .bind(journal)
            .fetch_one(&pool)
            .await
            .unwrap(),
            2
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM journal_line_corrections WHERE journal_id = $1"
            )
            .bind(journal)
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
    }
}
