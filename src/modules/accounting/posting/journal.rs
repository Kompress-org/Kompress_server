//! Journal lifecycle and operations.

use crate::column_types::stored_money::{read_money, read_optional_money_pair};

use crate::currency_conversion::CurrencyConversionOptions;
use common::proto::komp_ac::accounting::{
    AccountingStatus, CloseJournalRequest, CorrectJournalRequest, GetAccountingStatusRequest,
    GetJournalRequest, Journal, JournalLine, JournalLineInput, JournalSide, JournalStatusFilter,
    JournalSummary,
    ListUnbalancedJournalsRequest, ListUnbalancedJournalsResponse, PostJournalRequest,
    ReopenJournalRequest, SearchJournalsRequest, SearchJournalsResponse,
    SoftDeleteJournalLineRequest, UnbalancedJournalSummary,
};
use common::proto::komp_ac::table_definition::MoneyRounding;
use common::search::JOURNAL_TABLE_NAME;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::HashSet;
use tonic::Status;
use uuid::Uuid;

use crate::column_types::money::{
    self as amounts, IsoMoney, money_to_proto, require_iso_currency_code,
};
use crate::currency_conversion::{
    ConversionContext, ConversionRequest, ConversionTarget, RecordReference,
};
use crate::search::{SearchIndexOperation, enqueue_search_index_job};

use super::{AccountPath, AccountSide, PostingLine, PostingPlan, ValidatedPosting};
use crate::modules::accounting::accounts::tracking::{
    load_account_full_paths, resolve_account_path_id, resolve_account_tracking_relation,
};
use crate::modules::accounting::periods::lifecycle::{
    ensure_journal_period_mutable, resolve_accounting_period, resolve_create_accounting_date,
};
use crate::modules::accounting::relations::{
    AccountingRelations, accounting_currency, find_accounting_relations_in_transaction,
    journal_lines_definition_id, resolve_accounting_relations,
    resolve_accounting_relations_in_transaction,
};

/// Physical column the exchange-rate evidence of a journal line points at.
const JOURNAL_LINE_AMOUNT_COLUMN: &str = "amount";
const MAX_JOURNAL_DESCRIPTION_LENGTH: usize = 1_000;
const MAX_CORRECTION_REASON_LENGTH: usize = 1_000;
const MAX_JOURNAL_CORRECTIONS: usize = 1_000;
pub(super) const MAX_JOURNAL_NAME_LENGTH: usize = 10;
const DEFAULT_JOURNAL_PAGE_SIZE: i32 = 50;
const MAX_JOURNAL_PAGE_SIZE: i32 = 500;

pub(super) struct PreparedJournalAmount {
    pub(super) amount: IsoMoney,
    pub(super) original: Option<IsoMoney>,
    pub(super) conversion_evidence_id: Option<i64>,
    pub(super) conversion_table_definition_id: Option<i64>,
}

pub async fn post_journal(
    db_pool: &PgPool,
    request: PostJournalRequest,
) -> Result<Journal, Status> {
    post_journal_with_actor(db_pool, request, None).await
}

pub async fn post_journal_for_actor(
    db_pool: &PgPool,
    request: PostJournalRequest,
    actor: Uuid,
) -> Result<Journal, Status> {
    post_journal_with_actor(db_pool, request, Some(actor)).await
}

async fn post_journal_with_actor(
    db_pool: &PgPool,
    request: PostJournalRequest,
    actor: Option<Uuid>,
) -> Result<Journal, Status> {
    let profile_name = request.profile_name.clone();
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let journal_id = post_journal_in_transaction(&mut tx, request, actor).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    load_journal(db_pool, &profile_name, journal_id, false).await
}

pub(crate) async fn post_journal_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    request: PostJournalRequest,
    actor: Option<Uuid>,
) -> Result<i64, Status> {
    let mut savepoint = sqlx::Acquire::begin(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    match post_journal_changes(&mut savepoint, request, actor).await {
        Ok(id) => {
            savepoint.commit().await.map_err(crate::error::internal)?;
            Ok(id)
        }
        Err(error) => {
            savepoint.rollback().await.map_err(crate::error::internal)?;
            Err(error)
        }
    }
}

async fn post_journal_changes(
    tx: &mut Transaction<'_, Postgres>,
    request: PostJournalRequest,
    actor: Option<Uuid>,
) -> Result<i64, Status> {
    let PostJournalRequest {
        profile_name,
        journal_id,
        currency,
        description,
        lines,
        journal_name,
        accounting_date,
    } = request;
    let relations = resolve_accounting_relations_in_transaction(tx, &profile_name).await?;
    let (journal_name, create_accounting_date) = match journal_id {
        None => {
            require_iso_currency_code(&currency).map_err(Status::invalid_argument)?;
            validate_journal_description(&description)?;
            (
                validate_journal_name(&journal_name)?,
                Some(resolve_create_accounting_date(&accounting_date)?),
            )
        }
        Some(journal_id) => {
            validate_journal_id(journal_id)?;
            if !currency.is_empty() {
                require_iso_currency_code(&currency).map_err(Status::invalid_argument)?;
            }
            if !description.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-0e52524c2fcd",
                ));
            }
            if !journal_name.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-53762a3cd321",
                ));
            }
            (
                String::new(),
                Some(resolve_create_accounting_date(&accounting_date)?),
            )
        }
    };

    let accounting_currency = accounting_currency(tx, &relations).await?;
    let (journal_id, posting_currency, transaction_date) = match journal_id {
        None => {
            let create_accounting_date = create_accounting_date
                .ok_or_else(|| crate::error::internal("New journal has no accounting date"))?;
            let period_id =
                resolve_accounting_period(tx, relations.schema_id(), create_accounting_date)
                    .await?;
            let journal_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                r#"INSERT INTO {} (schema_id, journal_name, currency, description, accounting_period_id)
                   VALUES ({profile_id}, $1, $2, $3, $4)
                   RETURNING id"#,
                relations.general_ledger_storage(),
                profile_id = relations.schema_id()
            )))
            .bind(&journal_name)
            .bind(&accounting_currency)
            .bind(&description)
            .bind(period_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| create_journal_error(&journal_name, error))?;
            (journal_id, currency, create_accounting_date)
        }
        Some(journal_id) => {
            let journal_currency = lock_mutable_journal(tx, &relations, journal_id).await?;
            let period_id = ensure_journal_period_mutable(tx, &relations, journal_id).await?;
            let accounting_date = create_accounting_date.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-1429ffdbc096")
            })?;
            if resolve_accounting_period(tx, relations.schema_id(), accounting_date).await?
                != period_id
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1e23f1bd773e",
                ));
            }
            if journal_currency != accounting_currency {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-99b23fc070ec",
                    &[
                        ("v0", format!("{}", journal_id)),
                        ("v1", format!("{}", journal_currency)),
                        ("v2", format!("{}", accounting_currency)),
                    ],
                ));
            }
            let posting_currency = if currency.is_empty() {
                accounting_currency.clone()
            } else {
                currency
            };
            (journal_id, posting_currency, accounting_date)
        }
    };
    let line_conversion_options = lines
        .iter()
        .map(|line| line.conversion_options.clone())
        .collect::<Vec<_>>();
    let posting = validate_manual_posting(&posting_currency, lines)?;
    let first_line_number = next_line_number(tx, &relations, journal_id).await?;
    let lines_definition_id = journal_lines_definition_id(tx, &relations).await?;
    let mut inserted_line_ids = Vec::with_capacity(posting.lines().len());
    for (index, (line, conversion_options)) in posting
        .lines()
        .iter()
        .zip(line_conversion_options)
        .enumerate()
    {
        let line_offset = i32::try_from(index)
            .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-554e8d248e94"))?;
        let line_number = first_line_number
            .checked_add(line_offset)
            .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-2027d56be049"))?;

        // A line arriving in another currency is converted into the profile accounting
        // currency and its direct-rate evidence is retained atomically.
        let line_id = reserve_journal_line_id(tx, &relations).await?;
        let prepared_amount = prepare_journal_amount(
            tx,
            &relations,
            lines_definition_id,
            line_id,
            &line.money(),
            &accounting_currency,
            transaction_date,
            conversion_options,
            actor,
        )
        .await?;
        let account_id = crate::modules::accounting::accounts::tracking::resolve_account_path_id(
            tx,
            &relations,
            line.account(),
            line.currency_code(),
        )
        .await?;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO {}
               (schema_id, id, journal_entry_id, line_number, account_ref, side, amount, description,
                original_amount, original_currency, conversion_evidence_id, conversion_table_definition_id,
                posting_date)
               VALUES ({profile_id}, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)"#,
            relations.journal_lines_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(line_id)
        .bind(journal_id)
        .bind(line_number)
        .bind(account_id)
        .bind(line.side().as_str())
        .bind(*prepared_amount.amount.amount())
        .bind(line.description())
        .bind(prepared_amount.original.map(|money| *money.amount()))
        .bind(prepared_amount.original.map(|money| money.currency().iso_alpha_code))
        .bind(prepared_amount.conversion_evidence_id)
        .bind(prepared_amount.conversion_table_definition_id)
        .bind(transaction_date.to_sqlx())
        .execute(&mut **tx)
        .await
        .map_err(|error| journal_mutation_error("post journal line", error))?;
        inserted_line_ids.push(line_id);
    }
    refresh_journal_totals(tx, &relations, journal_id).await?;
    crate::modules::accounting::accounts::tracking::record_inserted_journal_lines(
        tx,
        &relations,
        &inserted_line_ids,
    )
    .await?;

    enqueue_search_index_job(
        tx,
        &profile_name,
        JOURNAL_TABLE_NAME,
        journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist journal indexing job: {}", error))
    })?;

    Ok(journal_id)
}

pub async fn close_journal(
    db_pool: &PgPool,
    request: CloseJournalRequest,
    closed_by_user_id: Uuid,
) -> Result<Journal, Status> {
    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start journal transaction: {error}"))
    })?;
    close_journal_in_transaction(&mut tx, &request, closed_by_user_id).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit journal transaction: {error}"))
    })?;
    load_journal(db_pool, &request.profile_name, request.journal_id, false).await
}

pub(crate) async fn close_journal_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    request: &CloseJournalRequest,
    closed_by_user_id: Uuid,
) -> Result<(), Status> {
    validate_journal_id(request.journal_id)?;
    let relations = resolve_accounting_relations_in_transaction(tx, &request.profile_name).await?;
    let state = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT closed_at IS NOT NULL AS closed
           FROM {}
           WHERE id = $1
           FOR UPDATE"#,
        relations.general_ledger()
    )))
    .bind(request.journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load journal close state: {}", error))
    })?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", request.journal_id))],
        )
    })?;
    let closed: bool = state.try_get("closed").map_err(row_error)?;
    if !closed {
        ensure_journal_period_mutable(tx, &relations, request.journal_id).await?;
        refresh_journal_totals(tx, &relations, request.journal_id).await?;
        let balanced = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT balance = 0 FROM {} WHERE id = $1",
            relations.general_ledger()
        )))
        .bind(request.journal_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to verify journal balance: {error}"))
        })?;
        if !balanced {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-6a871d66df86",
                &[("v0", format!("{}", request.journal_id))],
            ));
        }

        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"UPDATE {}
               SET closed_at = CURRENT_TIMESTAMP,
                   closed_by = $2
               WHERE schema_id = {profile_id} AND id = $1"#,
            relations.general_ledger_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(request.journal_id)
        .bind(closed_by_user_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| journal_mutation_error("close journal", error))?;
        crate::modules::accounting::accounts::tracking::record_journal_closed(
            tx,
            &relations,
            request.journal_id,
        )
        .await?;
    }

    enqueue_search_index_job(
        tx,
        &request.profile_name,
        JOURNAL_TABLE_NAME,
        request.journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist journal indexing job: {}", error))
    })?;

    Ok(())
}

pub async fn reopen_journal(
    db_pool: &PgPool,
    request: ReopenJournalRequest,
) -> Result<Journal, Status> {
    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start journal transaction: {error}"))
    })?;
    reopen_journal_in_transaction(&mut tx, &request).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit journal transaction: {error}"))
    })?;
    load_journal(db_pool, &request.profile_name, request.journal_id, false).await
}

pub(crate) async fn reopen_journal_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    request: &ReopenJournalRequest,
) -> Result<(), Status> {
    validate_journal_id(request.journal_id)?;
    let relations = resolve_accounting_relations_in_transaction(tx, &request.profile_name).await?;
    let closed = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        r#"SELECT closed_at IS NOT NULL
           FROM {}
           WHERE id = $1
           FOR UPDATE"#,
        relations.general_ledger()
    )))
    .bind(request.journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load journal state: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", request.journal_id))],
        )
    })?;

    if closed {
        ensure_journal_period_mutable(tx, &relations, request.journal_id).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"UPDATE {}
               SET closed_at = NULL,
                   closed_by = NULL
               WHERE schema_id = {profile_id} AND id = $1"#,
            relations.general_ledger_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(request.journal_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| journal_mutation_error("reopen journal", error))?;
        crate::modules::accounting::accounts::tracking::record_journal_reopened(
            tx,
            &relations,
            request.journal_id,
        )
        .await?;
    }

    enqueue_search_index_job(
        tx,
        &request.profile_name,
        JOURNAL_TABLE_NAME,
        request.journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist journal indexing job: {error}"))
    })?;
    Ok(())
}

pub async fn get_journal(db_pool: &PgPool, request: GetJournalRequest) -> Result<Journal, Status> {
    validate_journal_id(request.journal_id)?;
    load_journal(
        db_pool,
        &request.profile_name,
        request.journal_id,
        request.include_deleted,
    )
    .await
}

pub(crate) async fn journal_id_for_source(
    db_pool: &PgPool,
    profile_name: &str,
    table_definition_id: i64,
    source_record_id: i64,
) -> Result<Option<i64>, Status> {
    let relations = resolve_accounting_relations(db_pool, profile_name).await?;
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT journal_entry_id
           FROM {}
           WHERE source_table_definition_id = $1
             AND source_record_id = $2
             AND source_component = 'primary'
             AND deleted = FALSE"#,
        relations.journal_lines()
    )))
    .bind(table_definition_id)
    .bind(source_record_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve journal for source row: {error}"))
    })
}

pub async fn search_journals(
    db_pool: &PgPool,
    request: SearchJournalsRequest,
) -> Result<SearchJournalsResponse, Status> {
    let page_size = validate_page_size(request.page_size)?;
    let after_journal_id = decode_page_token(&request.page_token)?;
    let name_query = request.name_query.trim();
    let status = JournalStatusFilter::try_from(request.status)
        .map_err(|_| Status::invalid_argument("journal status filter is invalid"))?;
    let status_code: i32 = match status {
        JournalStatusFilter::Unspecified => 0,
        JournalStatusFilter::Open => 1,
        JournalStatusFilter::Closed => 2,
        JournalStatusFilter::Unbalanced => 3,
    };
    let period_from = parse_optional_search_date(&request.period_from, "period_from")?;
    let period_to = parse_optional_search_date(&request.period_to, "period_to")?;
    let account = request.account.trim();
    let account = (!account.is_empty()).then_some(account);
    let relations = resolve_accounting_relations(db_pool, &request.profile_name).await?;
    let accounts = resolve_account_tracking_relation(db_pool, &request.profile_name).await?;
    let fetch_limit = i64::from(page_size) + 1;
    let filters = format!(
        r#"(STRPOS(LOWER(journal.journal_name), LOWER($1)) > 0
              OR STRPOS(LOWER(journal.description), LOWER($1)) > 0)
           AND ($2 = 0
                OR ($2 = 1 AND journal.closed_at IS NULL)
                OR ($2 = 2 AND journal.closed_at IS NOT NULL)
                OR ($2 = 3 AND journal.balance <> 0))
           AND ($3::DATE IS NULL OR journal.period_end >= $3)
           AND ($4::DATE IS NULL OR journal.period_start <= $4)
           AND ($5::TEXT IS NULL OR EXISTS (
                SELECT 1 FROM {lines} line JOIN {accounts} account ON account.id = line.account_ref
                WHERE line.journal_entry_id = journal.id AND line.deleted = FALSE
                  AND (account.full_path = $5 OR LEFT(account.full_path, LENGTH($5) + 1) = $5 || '/')))"#,
        lines = relations.journal_lines(),
        accounts = accounts.table(),
    );
    let total_count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*)::BIGINT FROM {} journal WHERE {filters}",
        relations.general_ledger()
    )))
    .bind(name_query)
    .bind(status_code)
    .bind(period_from.map(|date| date.to_sqlx()))
    .bind(period_to.map(|date| date.to_sqlx()))
    .bind(account)
    .fetch_one(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to count journals: {}", error)))?;
    // Descending pages start above every id, so an empty cursor means "from the newest".
    let (cursor, order) = if request.newest_first {
        (
            if after_journal_id == 0 { i64::MAX } else { after_journal_id },
            ("journal.id < $6", "DESC"),
        )
    } else {
        (after_journal_id, ("journal.id > $6", "ASC"))
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT journal.id AS journal_id,
                  journal.journal_name,
                  journal.currency,
                  journal.description,
                  journal.total_debit,
                  journal.total_credit,
                  journal.balance,
                  journal.active_line_count,
                  journal.closed_at IS NOT NULL AS closed,
                  journal.created_at,
                  journal.accounting_period_id, journal.period_start, journal.period_end,
                  (SELECT MIN(line.posting_date) FROM {lines} line
                    WHERE line.journal_entry_id = journal.id AND line.deleted = FALSE) AS first_posting_date,
                  (SELECT MAX(line.posting_date) FROM {lines} line
                    WHERE line.journal_entry_id = journal.id AND line.deleted = FALSE) AS last_posting_date
           FROM {} journal
           WHERE {filters}
             AND {}
           ORDER BY journal.id {}
           LIMIT $7"#,
        relations.general_ledger(),
        order.0,
        order.1,
        lines = relations.journal_lines(),
    )))
    .bind(name_query)
    .bind(status_code)
    .bind(period_from.map(|date| date.to_sqlx()))
    .bind(period_to.map(|date| date.to_sqlx()))
    .bind(account)
    .bind(cursor)
    .bind(fetch_limit)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to search journals: {}", error)))?;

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

fn parse_optional_search_date(value: &str, field_name: &str) -> Result<Option<Date>, Status> {
    if value.trim().is_empty() {
        return Ok(None);
    }
    crate::modules::accounting::periods::lifecycle::parse_accounting_date(value, field_name)
        .map(Some)
}

pub async fn get_accounting_status(
    db_pool: &PgPool,
    request: GetAccountingStatusRequest,
) -> Result<AccountingStatus, Status> {
    let relations = resolve_accounting_relations(db_pool, &request.profile_name).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*)::BIGINT AS journal_count,
                  COUNT(*) FILTER (WHERE balance = 0)::BIGINT
                      AS balanced_journal_count,
                  COUNT(*) FILTER (WHERE balance <> 0)::BIGINT
                      AS unbalanced_journal_count,
                  CURRENT_TIMESTAMP AS calculated_at
           FROM {}"#,
        relations.general_ledger()
    )))
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to calculate accounting status: {}", error))
    })?;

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
        calculated_at: timestamp_text(&row, "calculated_at", accounting_status_row_error)?,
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
    let relations = resolve_accounting_relations(db_pool, &request.profile_name).await?;
    let fetch_limit = i64::from(page_size) + 1;
    let total_unbalanced_count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*)::BIGINT
           FROM {}
           WHERE balance <> 0
             AND ($1::TEXT IS NULL OR currency = $1)"#,
        relations.general_ledger()
    )))
    .bind(currency.as_deref())
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to count unbalanced journals: {}", error))
    })?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id AS journal_id,
                  journal_name,
                  description,
                  currency,
                  total_debit,
                  total_credit,
                  balance,
                  CASE WHEN balance > 0 THEN 'debit' ELSE 'credit' END AS missing_side,
                  ABS(balance) AS missing_amount,
                  active_line_count,
                  created_at,
                  accounting_period_id, period_start, period_end
           FROM {}
           WHERE balance <> 0
             AND ($1::TEXT IS NULL OR currency = $1)
             AND id > $2
           ORDER BY id
           LIMIT $3"#,
        relations.general_ledger()
    )))
    .bind(currency.as_deref())
    .bind(after_journal_id)
    .bind(fetch_limit)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to list unbalanced journals: {}", error))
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-5ccd8948b970",
        ));
    }

    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start journal transaction: {}", error))
    })?;
    let relations =
        resolve_accounting_relations_in_transaction(&mut tx, &request.profile_name).await?;
    lock_mutable_journal(&mut tx, &relations, request.journal_id).await?;
    ensure_journal_period_mutable(&mut tx, &relations, request.journal_id).await?;
    let deleted_line = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"UPDATE {}
           SET deleted = TRUE,
               deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP)
           WHERE schema_id = {profile_id} AND id = $1 AND journal_entry_id = $2 AND deleted = FALSE
           RETURNING id"#,
        relations.journal_lines_storage(),
        profile_id = relations.schema_id()
    )))
    .bind(request.journal_line_id)
    .bind(request.journal_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| journal_mutation_error("soft-delete journal line", error))?;
    if deleted_line.is_none() {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-6a9be19c1f4d",
            &[
                ("v0", format!("{}", request.journal_line_id)),
                ("v1", format!("{}", request.journal_id)),
            ],
        ));
    }
    refresh_journal_totals(&mut tx, &relations, request.journal_id).await?;
    crate::modules::accounting::accounts::tracking::record_removed_journal_lines(
        &mut tx,
        &relations,
        &[request.journal_line_id],
    )
    .await?;

    enqueue_search_index_job(
        &mut tx,
        &request.profile_name,
        JOURNAL_TABLE_NAME,
        request.journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist journal indexing job: {}", error))
    })?;

    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit journal deletion: {}", error))
    })?;
    load_journal(db_pool, &request.profile_name, request.journal_id, false).await
}

pub async fn correct_journal(
    db_pool: &PgPool,
    request: CorrectJournalRequest,
    corrected_by_user_id: Uuid,
) -> Result<Journal, Status> {
    let CorrectJournalRequest {
        profile_name,
        journal_id,
        corrections,
        tax_point_date,
    } = request;
    let correction_date = resolve_create_accounting_date(&tax_point_date)?;
    validate_journal_id(journal_id)?;
    if corrections.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-de1d359d3ed8",
        ));
    }
    if corrections.len() > MAX_JOURNAL_CORRECTIONS {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-8b43f977a57d",
            &[("v0", format!("{}", MAX_JOURNAL_CORRECTIONS))],
        ));
    }

    let mut original_line_ids = HashSet::with_capacity(corrections.len());
    let mut validated = Vec::with_capacity(corrections.len());
    for (index, correction) in corrections.into_iter().enumerate() {
        if correction.journal_line_id <= 0 {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-99a39f2ee296",
                &[("v0", format!("{}", index + 1))],
            ));
        }
        if !original_line_ids.insert(correction.journal_line_id) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-77f500c1ec5e",
                &[("v0", format!("{}", correction.journal_line_id))],
            ));
        }
        let correction_reason = correction.correction_reason.trim().to_string();
        if correction_reason.is_empty() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-b63fc239c746",
                &[("v0", format!("{}", index + 1))],
            ));
        }
        if correction_reason.chars().count() > MAX_CORRECTION_REASON_LENGTH {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-51a6ec63f273",
                &[
                    ("v0", format!("{}", index + 1)),
                    ("v1", format!("{}", MAX_CORRECTION_REASON_LENGTH)),
                ],
            ));
        }
        require_iso_currency_code(&correction.currency).map_err(Status::invalid_argument)?;
        let replacement_input = correction.replacement.ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-21a9459bdaeb",
                &[("v0", format!("{}", index + 1))],
            )
        })?;
        let conversion_options = replacement_input.conversion_options.clone();
        let replacement =
            validate_journal_line_input(&correction.currency, replacement_input, index + 1)?;
        validated.push((
            correction.journal_line_id,
            correction_reason,
            conversion_options,
            replacement,
        ));
    }

    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start journal correction: {error}"))
    })?;
    let relations = resolve_accounting_relations_in_transaction(&mut tx, &profile_name).await?;
    let journal = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT currency, accounting_period_id, closed_at IS NOT NULL AS closed
           FROM {}
           WHERE id = $1
           FOR UPDATE"#,
        relations.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock journal: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", journal_id))],
        )
    })?;
    let accounting_currency: String = journal.try_get("currency").map_err(row_error)?;
    let period_id = ensure_journal_period_mutable(&mut tx, &relations, journal_id).await?;
    if resolve_accounting_period(&mut tx, relations.schema_id(), correction_date).await?
        != period_id
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9784b7f94b76",
        ));
    }

    let was_closed = journal.try_get::<bool, _>("closed").map_err(row_error)?;
    if was_closed {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"UPDATE {}
               SET closed_at = NULL, closed_by = NULL
               WHERE schema_id = {profile_id} AND id = $1"#,
            relations.general_ledger_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(journal_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("reopen journal for correction", error))?;
        crate::modules::accounting::accounts::tracking::record_journal_reopened(
            &mut tx, &relations, journal_id,
        )
        .await?;
    }

    let mut sorted_original_ids = original_line_ids.into_iter().collect::<Vec<_>>();
    sorted_original_ids.sort_unstable();
    for original_line_id in &sorted_original_ids {
        let original = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT source_table_definition_id
               FROM {}
               WHERE id = $1 AND journal_entry_id = $2 AND deleted = FALSE
               FOR UPDATE"#,
            relations.journal_lines()
        )))
        .bind(original_line_id)
        .bind(journal_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock original line: {error}")))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-a7bfd143e459",
                &[
                    ("v0", format!("{}", original_line_id)),
                    ("v1", format!("{}", journal_id)),
                ],
            )
        })?;
        if original
            .try_get::<Option<i64>, _>("source_table_definition_id")
            .map_err(row_error)?
            .is_some()
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-9fdb4fea3375",
                &[("v0", format!("{}", original_line_id))],
            ));
        }
    }

    let first_line_number = next_line_number(&mut tx, &relations, journal_id).await?;
    let lines_definition_id = journal_lines_definition_id(&mut tx, &relations).await?;
    let mut replacement_line_ids = Vec::with_capacity(validated.len());
    let mut removed_line_ids = Vec::with_capacity(validated.len());
    for (index, (original_line_id, correction_reason, conversion_options, replacement)) in
        validated.into_iter().enumerate()
    {
        let line_offset = i32::try_from(index)
            .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-5c108e6e331e"))?;
        let line_number = first_line_number
            .checked_add(line_offset)
            .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-2027d56be049"))?;
        let account_id = resolve_account_path_id(
            &mut tx,
            &relations,
            replacement.account(),
            replacement.currency_code(),
        )
        .await?;
        let replacement_line_id = reserve_journal_line_id(&mut tx, &relations).await?;
        let prepared = prepare_journal_amount(
            &mut tx,
            &relations,
            lines_definition_id,
            replacement_line_id,
            &replacement.money(),
            &accounting_currency,
            correction_date,
            conversion_options,
            Some(corrected_by_user_id),
        )
        .await?;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"UPDATE {}
               SET deleted = TRUE, deleted_at = CURRENT_TIMESTAMP
               WHERE schema_id = {profile_id} AND id = $1"#,
            relations.journal_lines_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(original_line_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("supersede journal line", error))?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO {}
               (schema_id, id, journal_entry_id, line_number, account_ref, side, amount, description,
                original_amount, original_currency, conversion_evidence_id, conversion_table_definition_id,
                posting_date)
               VALUES ({profile_id}, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)"#,
            relations.journal_lines_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(replacement_line_id)
        .bind(journal_id)
        .bind(line_number)
        .bind(account_id)
        .bind(replacement.side().as_str())
        .bind(*prepared.amount.amount())
        .bind(replacement.description())
        .bind(prepared.original.map(|money| *money.amount()))
        .bind(prepared.original.map(|money| money.currency().iso_alpha_code))
        .bind(prepared.conversion_evidence_id)
        .bind(prepared.conversion_table_definition_id)
        .bind(correction_date.to_sqlx())
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("insert corrected journal line", error))?;
        sqlx::query(
            r#"INSERT INTO journal_line_corrections
               (schema_id, journal_id, original_line_id, replacement_line_id, reason,
                corrected_by_user_id)
               VALUES ($1, $2, $3, $4, $5, $6)"#,
        )
        .bind(relations.schema_id())
        .bind(journal_id)
        .bind(original_line_id)
        .bind(replacement_line_id)
        .bind(correction_reason)
        .bind(corrected_by_user_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("record journal line correction", error))?;
        removed_line_ids.push(original_line_id);
        replacement_line_ids.push(replacement_line_id);
    }

    refresh_journal_totals(&mut tx, &relations, journal_id).await?;
    crate::modules::accounting::accounts::tracking::record_removed_journal_lines(
        &mut tx,
        &relations,
        &removed_line_ids,
    )
    .await?;
    crate::modules::accounting::accounts::tracking::record_inserted_journal_lines(
        &mut tx,
        &relations,
        &replacement_line_ids,
    )
    .await?;
    if was_closed {
        let balanced = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT balance = 0 FROM {} WHERE id = $1",
            relations.general_ledger()
        )))
        .bind(journal_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to verify corrected journal balance: {error}"
            ))
        })?;
        if !balanced {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d1c8a8e226d8",
            ));
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"UPDATE {}
               SET closed_at = CURRENT_TIMESTAMP, closed_by = $2
               WHERE schema_id = {profile_id} AND id = $1"#,
            relations.general_ledger_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(journal_id)
        .bind(corrected_by_user_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("close corrected journal", error))?;
        crate::modules::accounting::accounts::tracking::record_journal_closed(
            &mut tx, &relations, journal_id,
        )
        .await?;
    }
    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        JOURNAL_TABLE_NAME,
        journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist journal indexing job: {error}"))
    })?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit journal correction: {error}"))
    })?;
    load_journal(db_pool, &profile_name, journal_id, false).await
}

pub async fn soft_delete_source_lines(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    source_record_id: i64,
) -> Result<(), Status> {
    let profile_name = sqlx::query_scalar::<_, String>(
        r#"SELECT schema_meta.name
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE definition.id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve source profile: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-d785a1840441"))?;
    let Some(relations) = find_accounting_relations_in_transaction(tx, &profile_name).await? else {
        return Ok(());
    };
    let affected_journals = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT journal.id,
                  journal.closed_at IS NOT NULL AS closed
           FROM {} journal
           WHERE EXISTS (
               SELECT 1
               FROM {} line
               WHERE line.journal_entry_id = journal.id
                 AND line.source_table_definition_id = $1
                 AND line.source_record_id = $2
                 AND line.deleted = FALSE
           )
           ORDER BY journal.id
           FOR UPDATE OF journal"#,
        relations.general_ledger(),
        relations.journal_lines()
    )))
    .bind(table_definition_id)
    .bind(source_record_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load affected journals: {}", error))
    })?;

    for journal in &affected_journals {
        let journal_id: i64 = journal.try_get("id").map_err(row_error)?;
        let was_closed = journal.try_get::<bool, _>("closed").map_err(row_error)?;
        ensure_journal_period_mutable(tx, &relations, journal_id).await?;
        if was_closed {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-591cdb409f97",
                &[("v0", format!("{}", journal_id))],
            ));
        }
    }

    let removed_line_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id
           FROM {}
           WHERE source_table_definition_id = $1
             AND source_record_id = $2
             AND deleted = FALSE
           ORDER BY id
           FOR UPDATE"#,
        relations.journal_lines()
    )))
    .bind(table_definition_id)
    .bind(source_record_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to lock source journal lines: {error}"))
    })?;

    if !removed_line_ids.is_empty() {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"UPDATE {}
               SET deleted = TRUE,
                   deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP)
               WHERE schema_id = {profile_id} AND id = ANY($1)"#,
            relations.journal_lines_storage(),
            profile_id = relations.schema_id()
        )))
        .bind(&removed_line_ids)
        .execute(&mut **tx)
        .await
        .map_err(|error| journal_mutation_error("soft-delete source journal lines", error))?;
    }

    crate::modules::accounting::accounts::tracking::record_removed_journal_lines(
        tx,
        &relations,
        &removed_line_ids,
    )
    .await?;

    for journal in affected_journals {
        let journal_id: i64 = journal.try_get("id").map_err(row_error)?;
        refresh_journal_totals(tx, &relations, journal_id).await?;
        enqueue_search_index_job(
            tx,
            relations.profile_name(),
            JOURNAL_TABLE_NAME,
            journal_id,
            SearchIndexOperation::Upsert,
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to persist journal indexing job: {}", error))
        })?;
    }

    Ok(())
}

pub(crate) async fn refresh_journal_totals(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<(), Status> {
    let currency = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "SELECT currency FROM {} WHERE id = $1",
        relations.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("load journal currency", error))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", journal_id))],
        )
    })?;
    let currency_definition =
        require_iso_currency_code(&currency).map_err(crate::error::internal)?;
    let mut total_debit =
        crate::column_types::money::IsoMoney::from_decimal(Decimal::ZERO, currency_definition);
    let mut total_credit =
        crate::column_types::money::IsoMoney::from_decimal(Decimal::ZERO, currency_definition);
    let lines = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT side, amount FROM {} WHERE journal_entry_id = $1 AND deleted = FALSE",
        relations.journal_lines()
    )))
    .bind(journal_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("load journal totals", error))?;
    let active_line_count = i64::try_from(lines.len())
        .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-0b247da317fc"))?;
    for line in lines {
        let side: AccountSide = line
            .try_get::<String, _>("side")
            .map_err(row_error)?
            .parse()
            .map_err(crate::error::internal)?;
        let money = read_money(&line, "amount", &currency)?;
        match side {
            AccountSide::Debit => {
                total_debit = total_debit.add(money).map_err(crate::error::money)?
            }
            AccountSide::Credit => {
                total_credit = total_credit.add(money).map_err(crate::error::money)?
            }
        }
    }

    let updated = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE {} journal
           SET total_debit = $2,
               total_credit = $3,
               active_line_count = $4
           WHERE journal.schema_id = {profile_id} AND journal.id = $1"#,
        relations.general_ledger_storage(),
        profile_id = relations.schema_id()
    )))
    .bind(journal_id)
    .bind(*total_debit.amount())
    .bind(*total_credit.amount())
    .bind(active_line_count)
    .execute(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("refresh journal totals", error))?;
    if updated.rows_affected() != 1 {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", journal_id))],
        ));
    }
    Ok(())
}

fn validate_journal_description(description: &str) -> Result<(), Status> {
    if description.chars().count() > MAX_JOURNAL_DESCRIPTION_LENGTH {
        Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-85fcaf0e7d9d",
            &[("v0", format!("{}", MAX_JOURNAL_DESCRIPTION_LENGTH))],
        ))
    } else {
        Ok(())
    }
}

fn validate_journal_name(journal_name: &str) -> Result<String, Status> {
    let journal_name = journal_name.trim();
    if journal_name.is_empty() {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-58499f9e8286",
        ))
    } else if journal_name.chars().count() > MAX_JOURNAL_NAME_LENGTH {
        Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-52bd692a29a7",
            &[("v0", format!("{}", MAX_JOURNAL_NAME_LENGTH))],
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
            validate_journal_line_input(currency, input, line_number)
        })
        .collect::<Result<Vec<_>, _>>()?;

    PostingPlan::new(lines).validate()
}

fn validate_journal_line_input(
    currency: &str,
    input: JournalLineInput,
    line_number: usize,
) -> Result<PostingLine, Status> {
    let side = JournalSide::try_from(input.side).map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-517b74a09b12",
            &[("v0", format!("{}", line_number))],
        )
    })?;
    let money = amounts::read_money_proto_in(input.amount.as_ref(), currency).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-cea61ad1f326",
            &[
                ("v0", format!("{}", line_number)),
                ("detail1", error.message().to_string()),
            ],
        )
    })?;
    let account = AccountPath::parse(&input.account).map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-cea61ad1f326",
            &[
                ("v0", format!("{}", line_number)),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    let line = match side {
        JournalSide::Debit => PostingLine::debit(account, money, input.description),
        JournalSide::Credit => PostingLine::credit(account, money, input.description),
        JournalSide::Unspecified => {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c593788a3e84",
                &[("v0", format!("{}", line_number))],
            ));
        }
    };
    line.map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-cea61ad1f326",
            &[
                ("v0", format!("{}", line_number)),
                ("detail1", format!("{}", error)),
            ],
        )
    })
}

fn validate_journal_id(journal_id: i64) -> Result<(), Status> {
    if journal_id > 0 {
        Ok(())
    } else {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f7d4cb894b48",
        ))
    }
}

async fn lock_mutable_journal(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<String, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT journal.currency,
                  journal.closed_at IS NOT NULL AS closed
           FROM {} journal
           WHERE journal.id = $1
           FOR UPDATE OF journal"#,
        relations.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock journal: {}", error)))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", journal_id))],
        )
    })?;
    let closed: bool = row.try_get("closed").map_err(row_error)?;
    if closed {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-518d8a691276",
            &[("v0", format!("{}", journal_id))],
        ));
    }
    row.try_get("currency").map_err(row_error)
}

async fn next_line_number(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<i32, Status> {
    sqlx::query_scalar::<_, i32>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1
           FROM {}
           WHERE journal_entry_id = $1"#,
        relations.journal_lines()
    )))
    .bind(journal_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to number journal line: {}", error)))
}

async fn load_journal(
    db_pool: &PgPool,
    profile_name: &str,
    journal_id: i64,
    include_deleted: bool,
) -> Result<Journal, Status> {
    let relations = resolve_accounting_relations(db_pool, profile_name).await?;
    let header = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT journal.journal_name, journal.currency, journal.description,
                  journal.created_at,
                  journal.accounting_period_id, journal.period_start, journal.period_end,
                  journal.total_debit,
                  journal.total_credit,
                  journal.balance,
                  journal.closed_at IS NOT NULL AS closed,
                  journal.closed_at,
                  COALESCE(journal.closed_by::TEXT, '') AS closed_by_user_id
           FROM {} journal
           WHERE journal.id = $1"#,
        relations.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load journal: {}", error)))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", journal_id))],
        )
    })?;
    let currency: String = header.try_get("currency").map_err(row_error)?;
    let accounts = resolve_account_tracking_relation(db_pool, profile_name).await?;

    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.id, line.line_number, line.side, account.id AS account_id,
                  line.amount, line.description, line.deleted,
                  line.created_at,
                  line.deleted_at,
                  line.posting_date,
                  COALESCE(source_table.table_name, '') AS source_table_name,
                  line.source_record_id, line.source_row_revision,
                  line.original_amount, line.original_currency,
                  line.conversion_evidence_id, line.conversion_table_definition_id,
                  correction.original_line_id AS supersedes_line_id,
                  correction.reason AS correction_reason,
                  correction.corrected_by_user_id::TEXT AS corrected_by_user_id
           FROM {} line
           JOIN {} account ON account.id = line.account_ref
           LEFT JOIN table_definitions source_table
             ON source_table.id = line.source_table_definition_id
           LEFT JOIN journal_line_corrections correction
             ON correction.schema_id = $3
            AND correction.replacement_line_id = line.id
           WHERE line.journal_entry_id = $1
             AND ($2 OR line.deleted = FALSE)
           ORDER BY line.line_number"#,
        relations.journal_lines(),
        accounts.table()
    )))
    .bind(journal_id)
    .bind(include_deleted)
    .bind(relations.schema_id())
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load journal lines: {}", error)))?;

    let account_paths = load_account_full_paths(db_pool, &accounts).await?;

    let mut lines = Vec::with_capacity(rows.len());
    for row in rows {
        let side: String = row.try_get("side").map_err(|error| {
            crate::error::internal(format!("Failed to read journal side: {}", error))
        })?;
        let side = match side.as_str() {
            "debit" => JournalSide::Debit,
            "credit" => JournalSide::Credit,
            _ => return Err(crate::error::internal("Stored journal side is invalid")),
        };
        let amount = read_money(&row, "amount", &currency)?;
        let original_money =
            read_optional_money_pair(&row, "original_amount", "original_currency")?;
        let deleted: bool = row.try_get("deleted").map_err(|error| {
            crate::error::internal(format!("Failed to read journal deletion: {}", error))
        })?;

        lines.push(JournalLine {
            id: row.try_get("id").map_err(row_error)?,
            line_number: row.try_get("line_number").map_err(row_error)?,
            side: side.into(),
            account: {
                let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
                let path = account_paths.get(&account_id).cloned().ok_or_else(|| {
                    crate::error::internal(format!("Account {account_id} was not found"))
                })?;
                path
            },
            amount: Some(money_to_proto(&amount)),
            description: row.try_get("description").map_err(row_error)?,
            deleted,
            created_at: timestamp_text(&row, "created_at", row_error)?,
            deleted_at: optional_timestamp_text(&row, "deleted_at", row_error)?,
            posting_date: date_text(&row, "posting_date", row_error)?,
            source_table_name: row.try_get("source_table_name").map_err(row_error)?,
            source_record_id: row
                .try_get::<Option<i64>, _>("source_record_id")
                .map_err(row_error)?
                .unwrap_or_default(),
            source_row_revision: row
                .try_get::<Option<i64>, _>("source_row_revision")
                .map_err(row_error)?
                .unwrap_or_default(),
            supersedes_line_id: row
                .try_get::<Option<i64>, _>("supersedes_line_id")
                .map_err(row_error)?
                .unwrap_or_default(),
            correction_reason: row
                .try_get::<Option<String>, _>("correction_reason")
                .map_err(row_error)?
                .unwrap_or_default(),
            corrected_by_user_id: row
                .try_get::<Option<String>, _>("corrected_by_user_id")
                .map_err(row_error)?
                .unwrap_or_default(),
            original: common::iso_money::optional_money_to_proto(original_money.as_ref()),
            conversion_table_definition_id: row
                .try_get::<Option<i64>, _>("conversion_table_definition_id")
                .map_err(row_error)?
                .unwrap_or_default(),
            conversion_evidence_id: row
                .try_get::<Option<i64>, _>("conversion_evidence_id")
                .map_err(row_error)?
                .unwrap_or_default(),
        });
    }

    Ok(Journal {
        id: journal_id,
        profile_name: profile_name.to_string(),
        journal_name: header.try_get("journal_name").map_err(row_error)?,
        currency: currency.clone(),
        description: header.try_get("description").map_err(row_error)?,
        created_at: timestamp_text(&header, "created_at", row_error)?,
        lines,
        total_debit: journal_money(&header, "total_debit", &currency)?,
        total_credit: journal_money(&header, "total_credit", &currency)?,
        balance: journal_money(&header, "balance", &currency)?,
        closed: header.try_get("closed").map_err(row_error)?,
        closed_at: optional_timestamp_text(&header, "closed_at", row_error)?,
        closed_by_user_id: header.try_get("closed_by_user_id").map_err(row_error)?,
        accounting_period_id: header.try_get("accounting_period_id").map_err(row_error)?,
        period_start: date_text(&header, "period_start", row_error)?,
        period_end: date_text(&header, "period_end", row_error)?,
    })
}

fn validate_page_size(page_size: i32) -> Result<i32, Status> {
    match page_size {
        0 => Ok(DEFAULT_JOURNAL_PAGE_SIZE),
        1..=MAX_JOURNAL_PAGE_SIZE => Ok(page_size),
        _ => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-57279fdad48e",
            &[("v0", format!("{}", MAX_JOURNAL_PAGE_SIZE))],
        )),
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
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-25e03c45c4b1"))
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
        _ => {
            return Err(crate::error::internal(
                "Calculated missing journal side is invalid",
            ));
        }
    };
    let currency: String = row
        .try_get("currency")
        .map_err(unbalanced_journal_row_error)?;

    Ok(UnbalancedJournalSummary {
        journal_id,
        journal_name: row
            .try_get("journal_name")
            .map_err(unbalanced_journal_row_error)?,
        description: row
            .try_get("description")
            .map_err(unbalanced_journal_row_error)?,
        currency: currency.clone(),
        total_debit: journal_money(&row, "total_debit", &currency)?,
        total_credit: journal_money(&row, "total_credit", &currency)?,
        balance: journal_money(&row, "balance", &currency)?,
        missing_side: missing_side.into(),
        missing_amount: journal_money(&row, "missing_amount", &currency)?,
        active_line_count: row
            .try_get("active_line_count")
            .map_err(unbalanced_journal_row_error)?,
        created_at: timestamp_text(&row, "created_at", unbalanced_journal_row_error)?,
        accounting_period_id: row
            .try_get("accounting_period_id")
            .map_err(unbalanced_journal_row_error)?,
        period_start: date_text(&row, "period_start", unbalanced_journal_row_error)?,
        period_end: date_text(&row, "period_end", unbalanced_journal_row_error)?,
    })
}

fn journal_summary_from_row(row: sqlx::postgres::PgRow) -> Result<JournalSummary, Status> {
    let currency: String = row.try_get("currency").map_err(journal_search_row_error)?;
    Ok(JournalSummary {
        journal_id: row
            .try_get("journal_id")
            .map_err(journal_search_row_error)?,
        journal_name: row
            .try_get("journal_name")
            .map_err(journal_search_row_error)?,
        currency: currency.clone(),
        description: row
            .try_get("description")
            .map_err(journal_search_row_error)?,
        total_debit: journal_money(&row, "total_debit", &currency)?,
        total_credit: journal_money(&row, "total_credit", &currency)?,
        balance: journal_money(&row, "balance", &currency)?,
        active_line_count: row
            .try_get("active_line_count")
            .map_err(journal_search_row_error)?,
        closed: row.try_get("closed").map_err(journal_search_row_error)?,
        created_at: timestamp_text(&row, "created_at", journal_search_row_error)?,
        accounting_period_id: row
            .try_get("accounting_period_id")
            .map_err(journal_search_row_error)?,
        period_start: date_text(&row, "period_start", journal_search_row_error)?,
        period_end: date_text(&row, "period_end", journal_search_row_error)?,
        first_posting_date: optional_date_text(&row, "first_posting_date", journal_search_row_error)?,
        last_posting_date: optional_date_text(&row, "last_posting_date", journal_search_row_error)?,
    })
}

fn timestamp_text(
    row: &sqlx::postgres::PgRow,
    column: &str,
    map_error: fn(sqlx::Error) -> Status,
) -> Result<String, Status> {
    row.try_get::<jiff_sqlx::Timestamp, _>(column)
        .map(|timestamp| timestamp.to_jiff().to_string())
        .map_err(map_error)
}

fn optional_timestamp_text(
    row: &sqlx::postgres::PgRow,
    column: &str,
    map_error: fn(sqlx::Error) -> Status,
) -> Result<String, Status> {
    row.try_get::<Option<jiff_sqlx::Timestamp>, _>(column)
        .map(|timestamp| {
            timestamp
                .map(|timestamp| timestamp.to_jiff().to_string())
                .unwrap_or_default()
        })
        .map_err(map_error)
}

fn date_text(
    row: &sqlx::postgres::PgRow,
    column: &str,
    map_error: fn(sqlx::Error) -> Status,
) -> Result<String, Status> {
    row.try_get::<jiff_sqlx::Date, _>(column)
        .map(|date| date.to_jiff().to_string())
        .map_err(map_error)
}

fn optional_date_text(
    row: &sqlx::postgres::PgRow,
    column: &str,
    map_error: fn(sqlx::Error) -> Status,
) -> Result<String, Status> {
    row.try_get::<Option<jiff_sqlx::Date>, _>(column)
        .map(|date| date.map(|date| date.to_jiff().to_string()).unwrap_or_default())
        .map_err(map_error)
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read journal: {}", error))
}

pub(super) async fn prepare_journal_amount(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_lines_definition_id: i64,
    line_id: i64,
    money: &IsoMoney,
    accounting_currency: &str,
    conversion_basis_date: Date,
    conversion_options: Option<CurrencyConversionOptions>,
    selected_by_user_id: Option<Uuid>,
) -> Result<PreparedJournalAmount, Status> {
    if money.currency().iso_alpha_code == accounting_currency {
        if conversion_options.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e246419892b9",
            ));
        }
        return Ok(PreparedJournalAmount {
            amount: *money,
            original: None,
            conversion_evidence_id: None,
            conversion_table_definition_id: None,
        });
    }
    // The server never picks a rate for the ledger on its own.
    let Some(conversion_options) = conversion_options else {
        return Err(rate_selection_required(money.currency().iso_alpha_code));
    };
    let request = ConversionRequest {
        profile_name: relations.profile_name().to_string(),
        original: *money,
        target_currency: require_iso_currency_code(accounting_currency)
            .map_err(Status::invalid_argument)?,
        basis_date: conversion_basis_date,
        rounding: MoneyRounding::HalfUp,
        purpose: crate::currency_conversion::ConversionPurpose::Posting,
        options: Some(conversion_options),
    };
    let posted_value = RecordReference {
        table_definition_id: journal_lines_definition_id,
        record_id: line_id,
        row_revision: 1,
        column_physical_name: JOURNAL_LINE_AMOUNT_COLUMN.to_string(),
    };
    let actor = selected_by_user_id
        .ok_or_else(|| crate::error::internal("Currency conversion requires an acting user"))?;
    let conversion = crate::currency_conversion::convert(
        tx,
        &request,
        ConversionContext {
            actor,
            target: ConversionTarget::Record(posted_value),
        },
    )
    .await?;
    Ok(PreparedJournalAmount {
        amount: conversion.conversion.converted,
        original: Some(*money),
        conversion_evidence_id: Some(conversion.evidence_id),
        conversion_table_definition_id: Some(conversion.table_definition_id),
    })
}

fn rate_selection_required(currency: &str) -> Status {
    let mut status = crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-c5f60a2e91d8",
        &[("v0", currency.to_string())],
    );
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            common::grpc_error::RATE_SELECTION_REQUIRED_REASON,
        ),
    );
    status
}

/// Claim the identifier of the line before inserting it, so its conversion evidence
/// can be written first and the stored row is complete at revision 1.
pub(super) async fn reserve_journal_line_id(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    relations: &AccountingRelations,
) -> Result<i64, Status> {
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT nextval(pg_get_serial_sequence('{}', 'id'))",
        relations.journal_lines_storage().replace('\'', "''")
    )))
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to reserve journal line: {error}")))
}

fn journal_money(
    row: &sqlx::postgres::PgRow,
    column: &str,
    currency: &str,
) -> Result<Option<common::proto::komp_ac::common::Money>, Status> {
    read_money(row, column, currency).map(|money| Some(money_to_proto(&money)))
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
            .unwrap_or_else(|| "Journal is closed".to_string());
        Status::failed_precondition(message)
    } else {
        crate::error::internal(format!("Failed to {}: {}", action, error))
    }
}

fn create_journal_error(journal_name: &str, error: sqlx::Error) -> Status {
    if error
        .as_database_error()
        .and_then(|database_error| database_error.constraint())
        == Some("general_ledger_name_unique")
    {
        crate::i18n::status_args(
            tonic::Code::AlreadyExists,
            "server-template-22cba8e5ea62",
            &[("v0", format!("{}", journal_name))],
        )
    } else {
        crate::error::internal(format!("Failed to create journal: {}", error))
    }
}

fn accounting_status_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read accounting status: {}", error))
}

fn unbalanced_journal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read unbalanced journal: {}", error))
}

fn journal_search_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read journal search result: {}", error))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eur(amount: &str) -> Option<common::proto::komp_ac::common::Money> {
        Some(common::proto::komp_ac::common::Money {
            amount: amount.into(),
            currency: "EUR".into(),
        })
    }

    #[sqlx::test(migrations = false)]
    async fn accounting_posts_same_currency_without_exchange_rate_storage(pool: sqlx::PgPool) {
        use common::proto::komp_ac::table_definition::{
            ColumnDefinition, PostTableDefinitionRequest,
        };
        use common::proto::komp_ac::tables_data::PostTableDataRequest;
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        crate::db::migrate_modules(&pool, &["accounting".into()])
            .await
            .unwrap();
        let schema_id = sqlx::query_scalar::<_, i64>("INSERT INTO schemas (name, accounting_currency) VALUES ('company', 'EUR') RETURNING id")
            .fetch_one(&pool).await.unwrap();
        let mut transaction = pool.begin().await.unwrap();
        crate::quantity_ledger::provision_quantity_ledger_system_table(
            &mut transaction,
            schema_id,
            "company",
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        sqlx::query(
            "INSERT INTO profile_modules (scope_name, module_id) VALUES ('company', 'accounting')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let db = crate::db::DatabaseContext::uncached(pool.clone());
        crate::table_definition::post_table_definition(
            &db,
            PostTableDefinitionRequest {
                profile_name: "company".into(),
                table_name: "accounts".into(),
                accounting_currency: "EUR".into(),
                columns: vec![ColumnDefinition {
                    name: "code".into(),
                    field_type: "account".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["code".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (indexer, _receiver) = tokio::sync::mpsc::channel::<crate::search::IndexCommand>(8);
        for code in ["311", "604"] {
            crate::tables_data::post_table_data(
                &db,
                PostTableDataRequest {
                    profile_name: "company".into(),
                    table_name: "accounts".into(),
                    data: std::collections::HashMap::from([(
                        "code".into(),
                        common::proto::komp_ac::common::CellValue {
                            kind: Some(common::proto::komp_ac::common::cell_value::Kind::Text(code.into())),
                        },
                    )]),
                },
                &indexer,
            )
            .await
            .unwrap();
        }
        crate::modules::accounting::configure_accounting_period(
            &pool,
            common::proto::komp_ac::accounting::ConfigureAccountingPeriodRequest {
                profile_name: "company".into(),
                period_start: "2026-01-01".into(),
                period_type: common::proto::komp_ac::accounting::AccountingPeriodType::Year.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let lines = vec![
            JournalLineInput {
                account: "311".into(),
                side: JournalSide::Debit.into(),
                amount: eur("100"),
                ..Default::default()
            },
            JournalLineInput {
                account: "604".into(),
                side: JournalSide::Credit.into(),
                amount: eur("100"),
                ..Default::default()
            },
        ];
        let posted = post_journal(
            &pool,
            PostJournalRequest {
                profile_name: "company".into(),
                journal_name: "LOCAL".into(),
                currency: "EUR".into(),
                accounting_date: "2026-01-01".into(),
                lines: lines.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(posted.currency, "EUR");
        assert_eq!(posted.lines.len(), 2);
        for line in posted.lines {
            assert_eq!(line.amount.unwrap().amount, "100.00");
            assert!(line.original.is_none());
            assert_eq!(line.conversion_evidence_id, 0);
            assert_eq!(line.conversion_table_definition_id, 0);
        }
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .unwrap();
        let error = post_journal_for_actor(
            &pool,
            PostJournalRequest {
                profile_name: "company".into(),
                journal_name: "FOREIGN".into(),
                currency: "CZK".into(),
                accounting_date: "2026-01-01".into(),
                lines: lines
                    .into_iter()
                    .map(|line| JournalLineInput {
                        amount: Some(common::proto::komp_ac::common::Money {
                            amount: "100".into(),
                            currency: "CZK".into(),
                        }),
                        ..line
                    })
                    .collect(),
                ..Default::default()
            },
            actor,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("No currency-conversion module"));
        let journals: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = 'company')")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(journals, 1);
        let rate_storage: bool = sqlx::query_scalar(
            r#"SELECT to_regclass('rate_imports') IS NOT NULL
                OR to_regclass('rate_sources') IS NOT NULL
                OR to_regclass('company.conversions') IS NOT NULL"#,
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(!rate_storage);

        let mut before = Vec::new();
        for table in [
            "general_ledger",
            "journal_lines",
            "quantity_ledger",
            "search_index_outbox",
        ] {
            let count: i64 =
                sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            before.push((table, count));
        }
        let request = PostJournalRequest {
            profile_name: "company".into(),
            journal_name: "ATOMIC".into(),
            currency: "EUR".into(),
            accounting_date: "2026-01-01".into(),
            lines: vec![
                JournalLineInput {
                    account: "311".into(),
                    side: JournalSide::Debit.into(),
                    amount: eur("30"),
                    ..Default::default()
                },
                JournalLineInput {
                    account: "604".into(),
                    side: JournalSide::Credit.into(),
                    amount: eur("30"),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut tx = pool.begin().await.unwrap();
        let id = post_journal_in_transaction(&mut tx, request.clone(), Some(actor))
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM journal_lines WHERE journal_entry_id = $1"
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
            2
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        tx.rollback().await.unwrap();
        for (table, count) in &before {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM {table}"
                )))
                .fetch_one(&pool)
                .await
                .unwrap(),
                *count
            );
        }

        let mut invalid = request.clone();
        invalid.lines[1].account = "999".into();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            post_journal_in_transaction(&mut tx, invalid, Some(actor))
                .await
                .is_err()
        );
        // Even callers that retain their transaction cannot commit a partial journal.
        tx.commit().await.unwrap();
        for (table, count) in &before {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM {table}"
                )))
                .fetch_one(&pool)
                .await
                .unwrap(),
                *count
            );
        }
        let mut tx = pool.begin().await.unwrap();
        let id = post_journal_in_transaction(&mut tx, request, Some(actor))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            load_journal(&pool, "company", id, false)
                .await
                .unwrap()
                .lines
                .len(),
            2
        );
    }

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
        assert_eq!(
            validate_journal_name("  Sales 2026  ").unwrap(),
            "Sales 2026"
        );
        assert!(validate_journal_name("").is_err());
        assert!(validate_journal_name("   ").is_err());
        assert!(validate_journal_name("12345678901").is_err());
    }

    #[test]
    fn journal_text_limits_are_inclusive_and_count_characters() {
        let ten_unicode_characters = "ž".repeat(MAX_JOURNAL_NAME_LENGTH);
        assert_eq!(
            validate_journal_name(&ten_unicode_characters).unwrap(),
            ten_unicode_characters
        );
        assert!(validate_journal_name(&"ž".repeat(MAX_JOURNAL_NAME_LENGTH + 1)).is_err());

        assert!(validate_journal_description(&"ž".repeat(MAX_JOURNAL_DESCRIPTION_LENGTH)).is_ok());
        assert!(
            validate_journal_description(&"ž".repeat(MAX_JOURNAL_DESCRIPTION_LENGTH + 1)).is_err()
        );
    }

    #[test]
    fn manual_posting_accepts_multiple_unbalanced_lines() {
        let posting = validate_manual_posting(
            "EUR",
            vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: "311".to_string(),
                    amount: eur("120"),
                    description: "Receivable".to_string(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: "604".to_string(),
                    amount: eur("100"),
                    description: "Revenue".to_string(),
                    conversion_options: None,
                },
            ],
        )
        .expect("an unbalanced journal contribution must be accepted");

        assert_eq!(posting.lines().len(), 2);
        assert_eq!(posting.balance().unwrap().amount().to_string(), "-20");
    }

    #[test]
    fn manual_posting_requires_at_least_one_line() {
        let error = validate_manual_posting("EUR", Vec::new())
            .expect_err("an empty journal posting must be rejected");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn manual_posting_rejects_malformed_accounts() {
        for account in ["", "/311", "311/", "Region EU"] {
            let error = validate_manual_posting(
                "EUR",
                vec![JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: account.to_string(),
                    amount: eur("1"),
                    description: String::new(),
                    conversion_options: None,
                }],
            )
            .expect_err("malformed account must be rejected");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn manual_posting_rejects_non_decimal_and_unrepresentable_amounts() {
        for amount in [
            "NaN",
            "Infinity",
            "-Infinity",
            "1e2",
            "79228162514264337593543950336",
            "8000000000000000000000000000.1",
            "0.00000000000000000000000000001",
        ] {
            let error = validate_manual_posting(
                "EUR",
                vec![JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: "311".to_string(),
                    amount: eur(amount),
                    description: String::new(),
                    conversion_options: None,
                }],
            )
            .expect_err("invalid monetary input must be rejected");
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{amount}");
        }
    }
}
