use common::proto::komp_ac::accounting::{
    AddJournalLineRequest, CreateJournalRequest, GetJournalRequest, Journal, JournalLine,
    JournalSide, SoftDeleteJournalLineRequest,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::str::FromStr;
use tonic::Status;

use crate::steel::server::money::{SteelMoney, require_iso_currency_code};

use super::{AccountSide, PostingLine};

const MAX_JOURNAL_DESCRIPTION_LENGTH: usize = 1_000;

pub async fn create_journal(
    db_pool: &PgPool,
    request: CreateJournalRequest,
) -> Result<Journal, Status> {
    require_iso_currency_code(&request.currency).map_err(Status::invalid_argument)?;
    if request.description.chars().count() > MAX_JOURNAL_DESCRIPTION_LENGTH {
        return Err(Status::invalid_argument(format!(
            "Journal description cannot exceed {} characters",
            MAX_JOURNAL_DESCRIPTION_LENGTH
        )));
    }

    let schema_id = schema_id(db_pool, &request.profile_name).await?;
    let journal_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO journal_entries (schema_id, currency, description)
           VALUES ($1, $2, $3)
           RETURNING id"#,
    )
    .bind(schema_id)
    .bind(&request.currency)
    .bind(&request.description)
    .fetch_one(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to create journal: {}", error)))?;

    load_journal(db_pool, &request.profile_name, journal_id, true).await
}

pub async fn get_journal(
    db_pool: &PgPool,
    request: GetJournalRequest,
) -> Result<Journal, Status> {
    validate_journal_id(request.journal_id)?;
    load_journal(
        db_pool,
        &request.profile_name,
        request.journal_id,
        request.include_deleted,
    )
    .await
}

pub async fn add_journal_line(
    db_pool: &PgPool,
    request: AddJournalLineRequest,
) -> Result<Journal, Status> {
    validate_journal_id(request.journal_id)?;
    let side = JournalSide::try_from(request.side)
        .map_err(|_| Status::invalid_argument("Invalid journal side"))?;
    let side = match side {
        JournalSide::Debit => AccountSide::Debit,
        JournalSide::Credit => AccountSide::Credit,
        JournalSide::Unspecified => {
            return Err(Status::invalid_argument(
                "Journal side must be debit or credit",
            ));
        }
    };

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| Status::internal(format!("Failed to start journal transaction: {}", error)))?;
    let currency = lock_journal(
        &mut tx,
        &request.profile_name,
        request.journal_id,
    )
    .await?;
    let money = SteelMoney::from_strings(currency, request.amount)
        .map_err(Status::invalid_argument)?;
    let line = match side {
        AccountSide::Debit => PostingLine::debit(request.account_code, money, request.description),
        AccountSide::Credit => {
            PostingLine::credit(request.account_code, money, request.description)
        }
    }
    .map_err(Status::invalid_argument)?;
    let line_number = next_line_number(&mut tx, request.journal_id).await?;

    sqlx::query(
        r#"INSERT INTO journal_lines
           (journal_entry_id, line_number, account_code, side, amount, description)
           VALUES ($1, $2, $3, $4, $5, $6)"#,
    )
    .bind(request.journal_id)
    .bind(line_number)
    .bind(line.account_code())
    .bind(line.side().as_str())
    .bind(line.amount())
    .bind(line.description())
    .execute(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to add journal line: {}", error)))?;

    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit journal line: {}", error)))?;
    load_journal(db_pool, &request.profile_name, request.journal_id, true).await
}

pub async fn soft_delete_journal_line(
    db_pool: &PgPool,
    request: SoftDeleteJournalLineRequest,
) -> Result<Journal, Status> {
    validate_journal_id(request.journal_id)?;
    if request.journal_line_id <= 0 {
        return Err(Status::invalid_argument(
            "Journal line ID must be positive",
        ));
    }

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| Status::internal(format!("Failed to start journal transaction: {}", error)))?;
    lock_journal(&mut tx, &request.profile_name, request.journal_id).await?;
    let deleted_line = sqlx::query_scalar::<_, i64>(
        r#"UPDATE journal_lines
           SET deleted = TRUE,
               deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP)
           WHERE id = $1 AND journal_entry_id = $2
           RETURNING id"#,
    )
    .bind(request.journal_line_id)
    .bind(request.journal_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to soft-delete journal line: {}", error)))?;
    if deleted_line.is_none() {
        return Err(Status::not_found(format!(
            "Journal line {} was not found in journal {}",
            request.journal_line_id, request.journal_id
        )));
    }

    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit journal deletion: {}", error)))?;
    load_journal(db_pool, &request.profile_name, request.journal_id, true).await
}

pub async fn soft_delete_source_lines(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    source_record_id: i64,
) -> Result<u64, Status> {
    sqlx::query(
        r#"UPDATE journal_lines
           SET deleted = TRUE,
               deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP)
           WHERE source_table_definition_id = $1
             AND source_record_id = $2
             AND deleted = FALSE"#,
    )
    .bind(table_definition_id)
    .bind(source_record_id)
    .execute(&mut **tx)
    .await
    .map(|result| result.rows_affected())
    .map_err(|error| {
        Status::internal(format!(
            "Failed to soft-delete source journal lines: {}",
            error
        ))
    })
}

async fn schema_id(db_pool: &PgPool, profile_name: &str) -> Result<i64, Status> {
    sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|error| Status::internal(format!("Profile lookup failed: {}", error)))?
        .ok_or_else(|| Status::not_found("Profile not found"))
}

fn validate_journal_id(journal_id: i64) -> Result<(), Status> {
    if journal_id > 0 {
        Ok(())
    } else {
        Err(Status::invalid_argument("Journal ID must be positive"))
    }
}

async fn lock_journal(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    journal_id: i64,
) -> Result<String, Status> {
    sqlx::query_scalar::<_, String>(
        r#"SELECT journal.currency
           FROM journal_entries journal
           JOIN schemas schema_meta ON schema_meta.id = journal.schema_id
           WHERE journal.id = $1 AND schema_meta.name = $2
           FOR UPDATE OF journal"#,
    )
    .bind(journal_id)
    .bind(profile_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to lock journal: {}", error)))?
    .ok_or_else(|| Status::not_found(format!("Journal {} was not found", journal_id)))
}

async fn next_line_number(
    tx: &mut Transaction<'_, Postgres>,
    journal_id: i64,
) -> Result<i32, Status> {
    sqlx::query_scalar::<_, i32>(
        r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1
           FROM journal_lines
           WHERE journal_entry_id = $1"#,
    )
    .bind(journal_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to number journal line: {}", error)))
}

async fn load_journal(
    db_pool: &PgPool,
    profile_name: &str,
    journal_id: i64,
    include_deleted: bool,
) -> Result<Journal, Status> {
    let header = sqlx::query(
        r#"SELECT journal.currency, journal.description, journal.created_at::TEXT AS created_at
           FROM journal_entries journal
           JOIN schemas schema_meta ON schema_meta.id = journal.schema_id
           WHERE journal.id = $1 AND schema_meta.name = $2"#,
    )
    .bind(journal_id)
    .bind(profile_name)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to load journal: {}", error)))?
    .ok_or_else(|| Status::not_found(format!("Journal {} was not found", journal_id)))?;

    let rows = sqlx::query(
        r#"SELECT line.id, line.line_number, line.side, line.account_code,
                  line.amount::TEXT AS amount, line.description, line.deleted,
                  line.created_at::TEXT AS created_at,
                  COALESCE(line.deleted_at::TEXT, '') AS deleted_at,
                  COALESCE(source_table.table_name, '') AS source_table_name,
                  line.source_record_id, line.source_row_revision, line.posting_script_id
           FROM journal_lines line
           LEFT JOIN table_definitions source_table
             ON source_table.id = line.source_table_definition_id
           WHERE line.journal_entry_id = $1
             AND ($2 OR line.deleted = FALSE)
           ORDER BY line.line_number"#,
    )
    .bind(journal_id)
    .bind(include_deleted)
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to load journal lines: {}", error)))?;

    let mut lines = Vec::with_capacity(rows.len());
    let mut total_debit = Decimal::ZERO;
    let mut total_credit = Decimal::ZERO;
    for row in rows {
        let side: String = row
            .try_get("side")
            .map_err(|error| Status::internal(format!("Failed to read journal side: {}", error)))?;
        let side = match side.as_str() {
            "debit" => JournalSide::Debit,
            "credit" => JournalSide::Credit,
            _ => return Err(Status::internal("Stored journal side is invalid")),
        };
        let amount: String = row
            .try_get("amount")
            .map_err(|error| Status::internal(format!("Failed to read journal amount: {}", error)))?;
        let amount_decimal = Decimal::from_str(&amount)
            .map_err(|_| Status::internal("Stored journal amount is invalid"))?;
        let deleted: bool = row
            .try_get("deleted")
            .map_err(|error| Status::internal(format!("Failed to read journal deletion: {}", error)))?;
        if !deleted {
            match side {
                JournalSide::Debit => {
                    total_debit = total_debit
                        .checked_add(amount_decimal)
                        .ok_or_else(|| Status::out_of_range("Journal debit total overflow"))?;
                }
                JournalSide::Credit => {
                    total_credit = total_credit
                        .checked_add(amount_decimal)
                        .ok_or_else(|| Status::out_of_range("Journal credit total overflow"))?;
                }
                JournalSide::Unspecified => {}
            }
        }

        lines.push(JournalLine {
            id: row.try_get("id").map_err(row_error)?,
            line_number: row.try_get("line_number").map_err(row_error)?,
            side: side.into(),
            account_code: row.try_get("account_code").map_err(row_error)?,
            amount,
            description: row.try_get("description").map_err(row_error)?,
            deleted,
            created_at: row.try_get("created_at").map_err(row_error)?,
            deleted_at: row.try_get("deleted_at").map_err(row_error)?,
            source_table_name: row.try_get("source_table_name").map_err(row_error)?,
            source_record_id: row
                .try_get::<Option<i64>, _>("source_record_id")
                .map_err(row_error)?
                .unwrap_or_default(),
            source_row_revision: row
                .try_get::<Option<i64>, _>("source_row_revision")
                .map_err(row_error)?
                .unwrap_or_default(),
            posting_script_id: row
                .try_get::<Option<i64>, _>("posting_script_id")
                .map_err(row_error)?
                .unwrap_or_default(),
        });
    }

    let balance = total_credit
        .checked_sub(total_debit)
        .ok_or_else(|| Status::out_of_range("Journal balance overflow"))?;
    Ok(Journal {
        id: journal_id,
        profile_name: profile_name.to_string(),
        currency: header.try_get("currency").map_err(row_error)?,
        description: header.try_get("description").map_err(row_error)?,
        created_at: header.try_get("created_at").map_err(row_error)?,
        lines,
        total_debit: total_debit.to_string(),
        total_credit: total_credit.to_string(),
        balance: balance.to_string(),
    })
}

fn row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read journal: {}", error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_side_requires_a_real_side() {
        assert_eq!(JournalSide::try_from(1).unwrap(), JournalSide::Debit);
        assert_eq!(JournalSide::try_from(2).unwrap(), JournalSide::Credit);
        assert_eq!(JournalSide::try_from(0).unwrap(), JournalSide::Unspecified);
    }
}
