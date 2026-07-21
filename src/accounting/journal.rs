use common::proto::komp_ac::accounting::{
    AccountingStatus, GetAccountingStatusRequest, GetJournalRequest, Journal, JournalLine,
    JournalLineInput, JournalSide, JournalSummary, ListUnbalancedJournalsRequest,
    ListUnbalancedJournalsResponse, LockJournalRequest, PostJournalRequest, SearchJournalsRequest,
    SearchJournalsResponse, SoftDeleteJournalLineRequest, UnbalancedJournalSummary,
};
use common::search::JOURNAL_TABLE_NAME;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::indexer::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::server::money::{SteelMoney, require_iso_currency_code};

use super::{PostingLine, PostingPlan, ValidatedPosting};

const MAX_JOURNAL_DESCRIPTION_LENGTH: usize = 1_000;
const DEFAULT_JOURNAL_PAGE_SIZE: i32 = 50;
const MAX_JOURNAL_PAGE_SIZE: i32 = 500;

pub async fn post_journal(
    db_pool: &PgPool,
    request: PostJournalRequest,
) -> Result<Journal, Status> {
    let PostJournalRequest {
        profile_name,
        journal_id,
        currency,
        description,
        lines,
        journal_name,
    } = request;
    let (new_schema_id, journal_name) = match journal_id {
        None => {
            require_iso_currency_code(&currency).map_err(Status::invalid_argument)?;
            validate_journal_description(&description)?;
            (
                Some(schema_id(db_pool, &profile_name).await?),
                validate_journal_name(&journal_name)?,
            )
        }
        Some(journal_id) => {
            validate_journal_id(journal_id)?;
            if !currency.is_empty() {
                require_iso_currency_code(&currency).map_err(Status::invalid_argument)?;
            }
            if !description.is_empty() {
                return Err(Status::invalid_argument(
                    "Journal description may only be supplied when creating a journal",
                ));
            }
            if !journal_name.is_empty() {
                return Err(Status::invalid_argument(
                    "Journal name may only be supplied when creating a journal",
                ));
            }
            (None, String::new())
        }
    };

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| Status::internal(format!("Failed to start journal transaction: {}", error)))?;
    let (journal_id, journal_currency) = match journal_id {
        None => {
            let journal_id = sqlx::query_scalar::<_, i64>(
                r#"INSERT INTO journal_entries (schema_id, journal_name, currency, description)
                   VALUES ($1, $2, $3, $4)
                   RETURNING id"#,
            )
            .bind(new_schema_id.ok_or_else(|| {
                Status::internal("New journal profile was not resolved")
            })?)
            .bind(&journal_name)
            .bind(&currency)
            .bind(&description)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| create_journal_error(&journal_name, error))?;
            (journal_id, currency)
        }
        Some(journal_id) => {
            let journal_currency =
                lock_mutable_journal(&mut tx, &profile_name, journal_id).await?;
            if !currency.is_empty() && currency != journal_currency {
                return Err(Status::failed_precondition(format!(
                    "Journal {} uses {}, but the request specifies {}",
                    journal_id, journal_currency, currency
                )));
            }
            (journal_id, journal_currency)
        }
    };
    let posting = validate_manual_posting(&journal_currency, lines)?;
    let first_line_number = next_line_number(&mut tx, journal_id).await?;
    for (index, line) in posting.lines().iter().enumerate() {
        let line_offset = i32::try_from(index)
            .map_err(|_| Status::out_of_range("Journal has too many lines"))?;
        let line_number = first_line_number
            .checked_add(line_offset)
            .ok_or_else(|| Status::out_of_range("Journal line number overflow"))?;
        sqlx::query(
            r#"INSERT INTO journal_lines
               (journal_entry_id, line_number, account_code, side, amount, description)
               VALUES ($1, $2, $3, $4, $5, $6)"#,
        )
        .bind(journal_id)
        .bind(line_number)
        .bind(line.account_code())
        .bind(line.side().as_str())
        .bind(line.amount())
        .bind(line.description())
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("post journal line", error))?;
    }
    refresh_journal_totals(&mut tx, journal_id).await?;

    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        JOURNAL_TABLE_NAME,
        journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to persist journal indexing job: {}", error))
    })?;

    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit journal posting: {}", error)))?;
    load_journal(db_pool, &profile_name, journal_id, false).await
}

pub async fn lock_journal(
    db_pool: &PgPool,
    request: LockJournalRequest,
    locked_by_user_id: Uuid,
) -> Result<Journal, Status> {
    validate_journal_id(request.journal_id)?;

    let mut tx = db_pool.begin().await.map_err(|error| {
        Status::internal(format!("Failed to start journal lock transaction: {}", error))
    })?;
    let state = sqlx::query(
        r#"SELECT journal.locked_at IS NOT NULL AS locked
           FROM journal_entries journal
           JOIN schemas schema_meta ON schema_meta.id = journal.schema_id
           WHERE journal.id = $1 AND schema_meta.name = $2
           FOR UPDATE OF journal"#,
    )
    .bind(request.journal_id)
    .bind(&request.profile_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load journal lock state: {}", error)))?
    .ok_or_else(|| {
        Status::not_found(format!("Journal {} was not found", request.journal_id))
    })?;
    let locked: bool = state.try_get("locked").map_err(row_error)?;
    if !locked {
        refresh_journal_totals(&mut tx, request.journal_id).await?;
        let balanced = sqlx::query_scalar::<_, bool>(
            "SELECT balance = 0 FROM journal_entries WHERE id = $1",
        )
        .bind(request.journal_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to verify journal balance: {error}"))
        })?;
        if !balanced {
            return Err(Status::failed_precondition(format!(
                "Journal {} must be balanced before it can be locked",
                request.journal_id
            )));
        }

        sqlx::query(
            r#"UPDATE journal_entries
               SET locked_at = CURRENT_TIMESTAMP,
                   locked_by_user_id = $2
               WHERE id = $1"#,
        )
        .bind(request.journal_id)
        .bind(locked_by_user_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("lock journal", error))?;
    }

    enqueue_search_index_job(
        &mut tx,
        &request.profile_name,
        JOURNAL_TABLE_NAME,
        request.journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to persist journal indexing job: {}", error))
    })?;

    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit journal lock: {}", error)))?;
    load_journal(
        db_pool,
        &request.profile_name,
        request.journal_id,
        false,
    )
    .await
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

pub async fn search_journals(
    db_pool: &PgPool,
    request: SearchJournalsRequest,
) -> Result<SearchJournalsResponse, Status> {
    let page_size = validate_page_size(request.page_size)?;
    let after_journal_id = decode_page_token(&request.page_token)?;
    let name_query = request.name_query.trim();
    let schema_id = schema_id(db_pool, &request.profile_name).await?;
    let fetch_limit = i64::from(page_size) + 1;
    let total_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)::BIGINT
           FROM journal_entries
           WHERE schema_id = $1
             AND STRPOS(LOWER(journal_name), LOWER($2)) > 0"#,
    )
    .bind(schema_id)
    .bind(name_query)
    .fetch_one(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to count journals: {}", error)))?;
    let rows = sqlx::query(
        r#"SELECT id AS journal_id,
                  journal_name,
                  currency,
                  description,
                  total_debit::TEXT AS total_debit,
                  total_credit::TEXT AS total_credit,
                  balance::TEXT AS balance,
                  active_line_count,
                  locked_at IS NOT NULL AS locked,
                  created_at::TEXT AS created_at
           FROM journal_entries
           WHERE schema_id = $1
             AND STRPOS(LOWER(journal_name), LOWER($2)) > 0
             AND id > $3
           ORDER BY id
           LIMIT $4"#,
    )
    .bind(schema_id)
    .bind(name_query)
    .bind(after_journal_id)
    .bind(fetch_limit)
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to search journals: {}", error)))?;

    let mut journals = rows
        .into_iter()
        .map(journal_summary_from_row)
        .collect::<Result<Vec<_>, _>>()?;
    let has_more = journals.len() > page_size as usize;
    journals.truncate(page_size as usize);
    let next_page_token = if has_more {
        journals
            .last()
            .map(|journal| journal.journal_id.to_string())
            .unwrap_or_default()
    } else {
        String::new()
    };

    Ok(SearchJournalsResponse {
        journals,
        total_count,
        next_page_token,
    })
}

pub async fn get_accounting_status(
    db_pool: &PgPool,
    request: GetAccountingStatusRequest,
) -> Result<AccountingStatus, Status> {
    let schema_id = schema_id(db_pool, &request.profile_name).await?;
    let row = sqlx::query(
        r#"SELECT COUNT(*)::BIGINT AS journal_count,
                  COUNT(*) FILTER (WHERE balance = 0)::BIGINT
                      AS balanced_journal_count,
                  COUNT(*) FILTER (WHERE balance <> 0)::BIGINT
                      AS unbalanced_journal_count,
                  CURRENT_TIMESTAMP::TEXT AS calculated_at
           FROM journal_entries
           WHERE schema_id = $1"#,
    )
    .bind(schema_id)
    .fetch_one(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to calculate accounting status: {}", error)))?;

    let unbalanced_journal_count: i64 = row
        .try_get("unbalanced_journal_count")
        .map_err(accounting_status_row_error)?;
    Ok(AccountingStatus {
        all_journals_balanced: unbalanced_journal_count == 0,
        journal_count: row
            .try_get("journal_count")
            .map_err(accounting_status_row_error)?,
        balanced_journal_count: row
            .try_get("balanced_journal_count")
            .map_err(accounting_status_row_error)?,
        unbalanced_journal_count,
        calculated_at: row
            .try_get("calculated_at")
            .map_err(accounting_status_row_error)?,
    })
}

pub async fn list_unbalanced_journals(
    db_pool: &PgPool,
    request: ListUnbalancedJournalsRequest,
) -> Result<ListUnbalancedJournalsResponse, Status> {
    let page_size = validate_page_size(request.page_size)?;
    let after_journal_id = decode_page_token(&request.page_token)?;
    let currency = if request.currency.is_empty() {
        None
    } else {
        require_iso_currency_code(&request.currency).map_err(Status::invalid_argument)?;
        Some(request.currency)
    };
    let schema_id = schema_id(db_pool, &request.profile_name).await?;
    let fetch_limit = i64::from(page_size) + 1;
    let total_unbalanced_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)::BIGINT
           FROM journal_entries
           WHERE schema_id = $1
             AND balance <> 0
             AND ($2::TEXT IS NULL OR currency = $2)"#,
    )
    .bind(schema_id)
    .bind(currency.as_deref())
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to count unbalanced journals: {}",
            error
        ))
    })?;
    let rows = sqlx::query(
        r#"SELECT id AS journal_id,
                  journal_name,
                  description,
                  currency,
                  total_debit::TEXT AS total_debit,
                  total_credit::TEXT AS total_credit,
                  balance::TEXT AS balance,
                  CASE WHEN balance > 0 THEN 'debit' ELSE 'credit' END AS missing_side,
                  ABS(balance)::TEXT AS missing_amount,
                  active_line_count,
                  created_at::TEXT AS created_at
           FROM journal_entries
           WHERE schema_id = $1
             AND balance <> 0
             AND ($2::TEXT IS NULL OR currency = $2)
             AND id > $3
           ORDER BY id
           LIMIT $4"#,
    )
    .bind(schema_id)
    .bind(currency.as_deref())
    .bind(after_journal_id)
    .bind(fetch_limit)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to list unbalanced journals: {}",
            error
        ))
    })?;

    let mut journals = rows
        .into_iter()
        .map(unbalanced_journal_from_row)
        .collect::<Result<Vec<_>, _>>()?;
    let has_more = journals.len() > page_size as usize;
    journals.truncate(page_size as usize);
    let next_page_token = if has_more {
        journals
            .last()
            .map(|journal| journal.journal_id.to_string())
            .unwrap_or_default()
    } else {
        String::new()
    };

    Ok(ListUnbalancedJournalsResponse {
        journals,
        total_unbalanced_count,
        next_page_token,
    })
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
    lock_mutable_journal(&mut tx, &request.profile_name, request.journal_id).await?;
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
    .map_err(|error| journal_mutation_error("soft-delete journal line", error))?;
    if deleted_line.is_none() {
        return Err(Status::not_found(format!(
            "Journal line {} was not found in journal {}",
            request.journal_line_id, request.journal_id
        )));
    }
    refresh_journal_totals(&mut tx, request.journal_id).await?;

    enqueue_search_index_job(
        &mut tx,
        &request.profile_name,
        JOURNAL_TABLE_NAME,
        request.journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to persist journal indexing job: {}", error))
    })?;

    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit journal deletion: {}", error)))?;
    load_journal(db_pool, &request.profile_name, request.journal_id, false).await
}

pub async fn soft_delete_source_lines(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    source_record_id: i64,
) -> Result<u64, Status> {
    let affected_journals = sqlx::query(
        r#"SELECT journal.id, schema_meta.name AS profile_name,
                  journal.locked_at IS NOT NULL AS locked
           FROM journal_entries journal
           JOIN schemas schema_meta ON schema_meta.id = journal.schema_id
           WHERE EXISTS (
               SELECT 1
               FROM journal_lines line
               WHERE line.journal_entry_id = journal.id
                 AND line.source_table_definition_id = $1
                 AND line.source_record_id = $2
                 AND line.deleted = FALSE
           )
           ORDER BY journal.id
           FOR UPDATE OF journal"#,
    )
    .bind(table_definition_id)
    .bind(source_record_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to load affected journals: {}", error))
    })?;

    for journal in &affected_journals {
        if journal.try_get::<bool, _>("locked").map_err(row_error)? {
            let journal_id: i64 = journal.try_get("id").map_err(row_error)?;
            return Err(Status::failed_precondition(format!(
                "Journal {} is permanently locked",
                journal_id
            )));
        }
    }

    let rows_affected = sqlx::query(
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
    .map_err(|error| journal_mutation_error("soft-delete source journal lines", error))?
    .rows_affected();

    for journal in affected_journals {
        let journal_id: i64 = journal.try_get("id").map_err(row_error)?;
        let profile_name: String = journal.try_get("profile_name").map_err(row_error)?;
        refresh_journal_totals(tx, journal_id).await?;
        enqueue_search_index_job(
            tx,
            &profile_name,
            JOURNAL_TABLE_NAME,
            journal_id,
            SearchIndexOperation::Upsert,
        )
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to persist journal indexing job: {}", error))
        })?;
    }

    Ok(rows_affected)
}

pub(super) async fn refresh_journal_totals(
    tx: &mut Transaction<'_, Postgres>,
    journal_id: i64,
) -> Result<(), Status> {
    let updated = sqlx::query(
        r#"UPDATE journal_entries journal
           SET total_debit = totals.total_debit,
               total_credit = totals.total_credit,
               active_line_count = totals.active_line_count
           FROM (
               SELECT COALESCE(SUM(amount) FILTER (WHERE side = 'debit'), 0) AS total_debit,
                      COALESCE(SUM(amount) FILTER (WHERE side = 'credit'), 0) AS total_credit,
                      COUNT(*)::BIGINT AS active_line_count
               FROM journal_lines
               WHERE journal_entry_id = $1 AND deleted = FALSE
           ) totals
           WHERE journal.id = $1"#,
    )
    .bind(journal_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("refresh journal totals", error))?;
    if updated.rows_affected() != 1 {
        return Err(Status::not_found(format!(
            "Journal {} was not found",
            journal_id
        )));
    }
    Ok(())
}

fn validate_journal_description(description: &str) -> Result<(), Status> {
    if description.chars().count() > MAX_JOURNAL_DESCRIPTION_LENGTH {
        Err(Status::invalid_argument(format!(
            "Journal description cannot exceed {} characters",
            MAX_JOURNAL_DESCRIPTION_LENGTH
        )))
    } else {
        Ok(())
    }
}

fn validate_journal_name(journal_name: &str) -> Result<String, Status> {
    let journal_name = journal_name.trim();
    if journal_name.is_empty() {
        Err(Status::invalid_argument(
            "Journal name is required when creating a journal",
        ))
    } else {
        Ok(journal_name.to_string())
    }
}

fn validate_manual_posting(
    currency: &str,
    inputs: Vec<JournalLineInput>,
) -> Result<ValidatedPosting, Status> {
    let lines = inputs
        .into_iter()
        .enumerate()
        .map(|(index, input)| {
            let line_number = index + 1;
            let side = JournalSide::try_from(input.side).map_err(|_| {
                Status::invalid_argument(format!(
                    "Journal line {} has an invalid side",
                    line_number
                ))
            })?;
            let money = SteelMoney::from_strings(currency.to_string(), input.amount).map_err(
                |error| {
                    Status::invalid_argument(format!(
                        "Journal line {}: {}",
                        line_number, error
                    ))
                },
            )?;
            let line = match side {
                JournalSide::Debit => {
                    PostingLine::debit(input.account_code, money, input.description)
                }
                JournalSide::Credit => {
                    PostingLine::credit(input.account_code, money, input.description)
                }
                JournalSide::Unspecified => {
                    return Err(Status::invalid_argument(format!(
                        "Journal line {} side must be debit or credit",
                        line_number
                    )));
                }
            };
            line.map_err(|error| {
                Status::invalid_argument(format!("Journal line {}: {}", line_number, error))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    PostingPlan::new(lines)
        .validate()
        .map_err(Status::invalid_argument)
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

async fn lock_mutable_journal(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    journal_id: i64,
) -> Result<String, Status> {
    let row = sqlx::query(
        r#"SELECT journal.currency,
                  journal.locked_at IS NOT NULL AS locked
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
    .ok_or_else(|| Status::not_found(format!("Journal {} was not found", journal_id)))?;
    let locked: bool = row.try_get("locked").map_err(row_error)?;
    if locked {
        return Err(Status::failed_precondition(format!(
            "Journal {} is permanently locked",
            journal_id
        )));
    }
    row.try_get("currency").map_err(row_error)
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
        r#"SELECT journal.journal_name, journal.currency, journal.description,
                  journal.created_at::TEXT AS created_at,
                  journal.total_debit::TEXT AS total_debit,
                  journal.total_credit::TEXT AS total_credit,
                  journal.balance::TEXT AS balance,
                  journal.locked_at IS NOT NULL AS locked,
                  COALESCE(journal.locked_at::TEXT, '') AS locked_at,
                  COALESCE(journal.locked_by_user_id::TEXT, '') AS locked_by_user_id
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
        let deleted: bool = row
            .try_get("deleted")
            .map_err(|error| Status::internal(format!("Failed to read journal deletion: {}", error)))?;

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

    Ok(Journal {
        id: journal_id,
        profile_name: profile_name.to_string(),
        journal_name: header.try_get("journal_name").map_err(row_error)?,
        currency: header.try_get("currency").map_err(row_error)?,
        description: header.try_get("description").map_err(row_error)?,
        created_at: header.try_get("created_at").map_err(row_error)?,
        lines,
        total_debit: header.try_get("total_debit").map_err(row_error)?,
        total_credit: header.try_get("total_credit").map_err(row_error)?,
        balance: header.try_get("balance").map_err(row_error)?,
        locked: header.try_get("locked").map_err(row_error)?,
        locked_at: header.try_get("locked_at").map_err(row_error)?,
        locked_by_user_id: header.try_get("locked_by_user_id").map_err(row_error)?,
    })
}

fn validate_page_size(page_size: i32) -> Result<i32, Status> {
    match page_size {
        0 => Ok(DEFAULT_JOURNAL_PAGE_SIZE),
        1..=MAX_JOURNAL_PAGE_SIZE => Ok(page_size),
        _ => Err(Status::invalid_argument(format!(
            "page_size must be between 1 and {}, or zero for the default",
            MAX_JOURNAL_PAGE_SIZE
        ))),
    }
}

fn decode_page_token(page_token: &str) -> Result<i64, Status> {
    if page_token.is_empty() {
        return Ok(0);
    }

    page_token
        .parse::<i64>()
        .ok()
        .filter(|journal_id| *journal_id > 0)
        .ok_or_else(|| Status::invalid_argument("page_token is invalid"))
}

fn unbalanced_journal_from_row(
    row: sqlx::postgres::PgRow,
) -> Result<UnbalancedJournalSummary, Status> {
    let journal_id = row
        .try_get("journal_id")
        .map_err(unbalanced_journal_row_error)?;
    let missing_side: String = row
        .try_get("missing_side")
        .map_err(unbalanced_journal_row_error)?;
    let missing_side = match missing_side.as_str() {
        "debit" => JournalSide::Debit,
        "credit" => JournalSide::Credit,
        _ => return Err(Status::internal("Calculated missing journal side is invalid")),
    };

    Ok(UnbalancedJournalSummary {
        journal_id,
        journal_name: row
            .try_get("journal_name")
            .map_err(unbalanced_journal_row_error)?,
        description: row
            .try_get("description")
            .map_err(unbalanced_journal_row_error)?,
        currency: row
            .try_get("currency")
            .map_err(unbalanced_journal_row_error)?,
        total_debit: row
            .try_get("total_debit")
            .map_err(unbalanced_journal_row_error)?,
        total_credit: row
            .try_get("total_credit")
            .map_err(unbalanced_journal_row_error)?,
        balance: row
            .try_get("balance")
            .map_err(unbalanced_journal_row_error)?,
        missing_side: missing_side.into(),
        missing_amount: row
            .try_get("missing_amount")
            .map_err(unbalanced_journal_row_error)?,
        active_line_count: row
            .try_get("active_line_count")
            .map_err(unbalanced_journal_row_error)?,
        created_at: row
            .try_get("created_at")
            .map_err(unbalanced_journal_row_error)?,
    })
}

fn journal_summary_from_row(row: sqlx::postgres::PgRow) -> Result<JournalSummary, Status> {
    Ok(JournalSummary {
        journal_id: row.try_get("journal_id").map_err(journal_search_row_error)?,
        journal_name: row
            .try_get("journal_name")
            .map_err(journal_search_row_error)?,
        currency: row.try_get("currency").map_err(journal_search_row_error)?,
        description: row
            .try_get("description")
            .map_err(journal_search_row_error)?,
        total_debit: row
            .try_get("total_debit")
            .map_err(journal_search_row_error)?,
        total_credit: row
            .try_get("total_credit")
            .map_err(journal_search_row_error)?,
        balance: row.try_get("balance").map_err(journal_search_row_error)?,
        active_line_count: row
            .try_get("active_line_count")
            .map_err(journal_search_row_error)?,
        locked: row.try_get("locked").map_err(journal_search_row_error)?,
        created_at: row
            .try_get("created_at")
            .map_err(journal_search_row_error)?,
    })
}

fn row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read journal: {}", error))
}

pub(super) fn journal_mutation_error(action: &str, error: sqlx::Error) -> Status {
    if error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .is_some_and(|code| code == "55000")
    {
        let message = error
            .as_database_error()
            .map(|database_error| database_error.message().to_string())
            .unwrap_or_else(|| "Journal is permanently locked".to_string());
        Status::failed_precondition(message)
    } else {
        Status::internal(format!("Failed to {}: {}", action, error))
    }
}

fn create_journal_error(journal_name: &str, error: sqlx::Error) -> Status {
    if error
        .as_database_error()
        .and_then(|database_error| database_error.constraint())
        == Some("journal_entries_profile_name_unique")
    {
        Status::already_exists(format!(
            "Journal '{}' already exists in this profile",
            journal_name
        ))
    } else {
        Status::internal(format!("Failed to create journal: {}", error))
    }
}

fn accounting_status_row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read accounting status: {}", error))
}

fn unbalanced_journal_row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read unbalanced journal: {}", error))
}

fn journal_search_row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read journal search result: {}", error))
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

    #[test]
    fn unbalanced_journal_page_size_has_a_bounded_default() {
        assert_eq!(validate_page_size(0).unwrap(), 50);
        assert_eq!(validate_page_size(1).unwrap(), 1);
        assert_eq!(validate_page_size(500).unwrap(), 500);
        assert!(validate_page_size(-1).is_err());
        assert!(validate_page_size(501).is_err());
    }

    #[test]
    fn unbalanced_journal_page_token_is_a_positive_journal_id() {
        assert_eq!(decode_page_token("").unwrap(), 0);
        assert_eq!(decode_page_token("84").unwrap(), 84);
        assert!(decode_page_token("0").is_err());
        assert!(decode_page_token("-1").is_err());
        assert!(decode_page_token("journal-84").is_err());
    }

    #[test]
    fn journal_name_is_required_and_trimmed() {
        assert_eq!(validate_journal_name("  Sales 2026  ").unwrap(), "Sales 2026");
        assert!(validate_journal_name("").is_err());
        assert!(validate_journal_name("   ").is_err());
    }

    #[test]
    fn manual_posting_accepts_multiple_unbalanced_lines() {
        let posting = validate_manual_posting(
            "EUR",
            vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account_code: "311".to_string(),
                    amount: "120".to_string(),
                    description: "Receivable".to_string(),
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account_code: "604".to_string(),
                    amount: "100".to_string(),
                    description: "Revenue".to_string(),
                },
            ],
        )
        .expect("an unbalanced journal contribution must be accepted");

        assert_eq!(posting.lines().len(), 2);
        assert_eq!(posting.balance().unwrap().to_string(), "-20");
    }

    #[test]
    fn manual_posting_requires_at_least_one_line() {
        let error = validate_manual_posting("EUR", Vec::new())
            .expect_err("an empty journal posting must be rejected");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}
