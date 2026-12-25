//! Journal lifecycle and operations.

use crate::modules::accounting::accounts::tracking::{
    record_journal_lines_with_context, record_removed_journal_lines,
    record_removed_journal_lines_with_context,
};
use crate::column_types::stored_decimal::StoredDecimal;
use crate::column_types::stored_money::{read_money, read_optional_money_pair};

use crate::currency_conversion::CurrencyConversionOptions;
use common::proto::kompress::accounting::{
    AccountingStatus, CloseJournalRequest, CorrectJournalRequest, GetAccountingStatusRequest,
    GetJournalRequest, Journal, JournalLine, JournalLineInput, JournalSide, JournalStatusFilter,
    JournalSummary,
    ListUnbalancedJournalsRequest, ListUnbalancedJournalsResponse, PostJournalRequest,
    ReopenJournalRequest, SearchJournalsRequest, SearchJournalsResponse,
    SoftDeleteJournalLineRequest, UnbalancedJournalSummary,
};
use common::proto::kompress::table_definition::MoneyRounding;
use common::search::JOURNAL_TABLE_NAME;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgPool, Postgres, QueryBuilder, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;
use uuid::Uuid;

use crate::column_types::money::{
    self as amounts, IsoMoney, money_to_proto, require_iso_currency_code,
};
use crate::currency_conversion::{
    ConversionContext, ConversionRequest, ConversionResult, ConversionTarget, RecordReference,
};
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::tables_data::write_transaction;

use super::{AccountNumber, PostingLine, PostingPlan, ValidatedPosting};
use crate::modules::accounting::accounts::tracking::{
    resolve_account_number_ids, resolve_account_tracking_relation,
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

struct PreparedJournalAmount {
    amount: IsoMoney,
    conversion: Option<ConversionResult>,
    conversion_evidence_id: Option<i64>,
    conversion_table_definition_id: Option<i64>,
}

impl PreparedJournalAmount {
    fn original(&self) -> Option<IsoMoney> {
        self.conversion.as_ref().map(|value| value.original)
    }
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
    let journal_id =
        write_transaction::retry(|| post_journal_attempt(db_pool, &request, actor)).await?;
    load_journal(db_pool, &request.profile_name, journal_id, false).await
}

async fn post_journal_attempt(
    db_pool: &PgPool,
    request: &PostJournalRequest,
    actor: Option<Uuid>,
) -> Result<i64, Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let journal_id = post_journal_in_transaction(&mut tx, request.clone(), actor).await?;
    write_transaction::commit(tx, actor).await?;
    Ok(journal_id)
}

async fn post_journal_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    request: PostJournalRequest,
    actor: Option<Uuid>,
) -> Result<i64, Status> {
    let mut savepoint = sqlx::Acquire::begin(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    match post_journal_changes(&mut savepoint, request, actor).await {
        Ok(posted) => {
            savepoint.commit().await.map_err(crate::error::internal)?;
            Ok(posted)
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
            let journal_id = sqlx::query_scalar!(
                r#"INSERT INTO journal_books (schema_id, journal_name, currency, description, accounting_period_id)
                   VALUES ($1, $2, $3, $4, $5)
                   RETURNING id"#,
                relations.schema_id(),
                &journal_name,
                &accounting_currency,
                &description,
                period_id,
            )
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
    if posting_currency == accounting_currency {
        for (line, conversion_options) in posting.lines().iter().zip(line_conversion_options) {
            let _ = journal_conversion_request(
                &relations,
                &line.money(),
                &accounting_currency,
                transaction_date,
                conversion_options,
            )?;
        }
        let account_requests = posting
            .lines()
            .iter()
            .map(|line| (line.account(), line.currency_code()))
            .collect::<Vec<_>>();
        let account_ids = resolve_account_number_ids(tx, &relations, &account_requests).await?;
        let mut prepared_rows = Vec::with_capacity(posting.lines().len());
        for (index, line) in posting.lines().iter().enumerate() {
            let line_offset = i32::try_from(index)
                .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-554e8d248e94"))?;
            let line_number = first_line_number
                .checked_add(line_offset)
                .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-2027d56be049"))?;
            let account_id = account_ids[&(line.account().to_string(), line.currency_code().to_owned())];
            prepared_rows.push((
                line_number,
                account_id,
                line.side().as_str(),
                *line.money().amount(),
                line.description(),
            ));
        }
        for chunk in prepared_rows.chunks(4_000) {
            let mut builder = QueryBuilder::<Postgres>::new(
                "INSERT INTO journal_lines \
                 (schema_id, journal_book_id, line_number, account_ref, side, amount, description, posting_date) ",
            );
            builder.push_values(
                chunk,
                |mut b, &(line_number, account_id, side, amount, description)| {
                    b.push_bind(relations.schema_id())
                        .push_bind(journal_id)
                        .push_bind(line_number)
                        .push_bind(account_id)
                        .push_bind(side)
                        .push_bind(amount)
                        .push_bind(description)
                        .push_bind(transaction_date.to_sqlx());
                },
            );
            builder.push(" RETURNING id");
            let chunk_ids: Vec<i64> = builder
                .build_query_scalar()
                .fetch_all(&mut **tx)
                .await
                .map_err(|error| journal_mutation_error("post journal line", error))?;
            inserted_line_ids.extend(chunk_ids);
        }
    } else {
        let mut prepared_lines = Vec::with_capacity(posting.lines().len());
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
            let line_id = reserve_journal_line_id(tx).await?;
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
            prepared_lines.push((line_number, line_id, line, prepared_amount));
        }
        let account_requests = posting
            .lines()
            .iter()
            .map(|line| (line.account(), line.currency_code()))
            .collect::<Vec<_>>();
        let account_ids = resolve_account_number_ids(tx, &relations, &account_requests).await?;
        for (line_number, line_id, line, prepared_amount) in prepared_lines {
            let account_id = account_ids[&(line.account().to_string(), line.currency_code().to_owned())];
            sqlx::query!(
                r#"INSERT INTO journal_lines
                   (schema_id, id, journal_book_id, line_number, account_ref, side, amount, description,
                    original_amount, original_currency, conversion_evidence_id, conversion_table_definition_id,
                    posting_date)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)"#,
                relations.schema_id(),
                line_id,
                journal_id,
                line_number,
                account_id,
                line.side().as_str(),
                *prepared_amount.amount.amount(),
                line.description(),
                prepared_amount.original().map(|money| *money.amount()),
                prepared_amount.original().map(|money| money.currency().iso_alpha_code),
                prepared_amount.conversion_evidence_id,
                prepared_amount.conversion_table_definition_id,
                transaction_date.to_sqlx() as _,
            )
            .execute(&mut **tx)
            .await
            .map_err(|error| journal_mutation_error("post journal line", error))?;
            inserted_line_ids.push(line_id);
        }
    }
    record_journal_lines_with_context(
        tx,
        &relations,
        &inserted_line_ids,
        Some(&accounting_currency),
        Some(lines_definition_id),
    )
    .await?;
    refresh_journal_totals(tx, &relations, journal_id).await?;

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
    write_transaction::retry(|| close_journal_attempt(db_pool, &request, closed_by_user_id))
        .await?;
    load_journal(db_pool, &request.profile_name, request.journal_id, false).await
}

async fn close_journal_attempt(
    db_pool: &PgPool,
    request: &CloseJournalRequest,
    closed_by_user_id: Uuid,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    close_journal_in_transaction(&mut tx, request, closed_by_user_id).await?;
    write_transaction::commit(tx, Some(closed_by_user_id)).await
}

pub(crate) async fn close_journal_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    request: &CloseJournalRequest,
    closed_by_user_id: Uuid,
) -> Result<(), Status> {
    validate_journal_id(request.journal_id)?;
    let relations = resolve_accounting_relations_in_transaction(tx, &request.profile_name).await?;
    let closed = sqlx::query_scalar!(
        r#"SELECT closed_at IS NOT NULL AS "closed!"
           FROM journal_books
           WHERE schema_id = $1 AND id = $2
           FOR UPDATE"#,
        relations.schema_id(),
        request.journal_id,
    )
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
    if !closed {
        ensure_journal_period_mutable(tx, &relations, request.journal_id).await?;
        let balanced =
            refresh_journal_totals_returning_balanced(tx, &relations, request.journal_id).await?;
        if !balanced {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-6a871d66df86",
                &[("v0", format!("{}", request.journal_id))],
            ));
        }

        sqlx::query!(
            r#"UPDATE journal_books
               SET closed_at = CURRENT_TIMESTAMP,
                   closed_by = $3
               WHERE schema_id = $1 AND id = $2"#,
            relations.schema_id(),
            request.journal_id,
            closed_by_user_id,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| journal_mutation_error("close journal", error))?;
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
    write_transaction::retry(|| reopen_journal_attempt(db_pool, &request)).await?;
    load_journal(db_pool, &request.profile_name, request.journal_id, false).await
}

async fn reopen_journal_attempt(
    db_pool: &PgPool,
    request: &ReopenJournalRequest,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    reopen_journal_in_transaction(&mut tx, request).await?;
    write_transaction::commit(tx, None).await
}

pub(crate) async fn reopen_journal_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    request: &ReopenJournalRequest,
) -> Result<(), Status> {
    validate_journal_id(request.journal_id)?;
    let relations = resolve_accounting_relations_in_transaction(tx, &request.profile_name).await?;
    let closed = sqlx::query_scalar!(
        r#"SELECT closed_at IS NOT NULL AS "closed!"
           FROM journal_books
           WHERE schema_id = $1 AND id = $2
           FOR UPDATE"#,
        relations.schema_id(),
        request.journal_id,
    )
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
        sqlx::query!(
            r#"UPDATE journal_books
               SET closed_at = NULL,
                   closed_by = NULL
               WHERE schema_id = $1 AND id = $2"#,
            relations.schema_id(),
            request.journal_id,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| journal_mutation_error("reopen journal", error))?;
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
    sqlx::query_scalar!(
        r#"SELECT line.journal_book_id
           FROM journal_lines line
           WHERE line.schema_id = $1
             AND NOT line.deleted AND line.reverses_line_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)
             AND line.source_table_definition_id = $2
             AND line.source_record_id = $3
             AND line.source_component = 'primary'"#,
        relations.schema_id(),
        table_definition_id,
        source_record_id,
    )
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
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-ae7d656cf170"))?;
    let status_code: i32 = match status {
        JournalStatusFilter::Unspecified => 0,
        JournalStatusFilter::Open => 1,
        JournalStatusFilter::Closed => 2,
        JournalStatusFilter::Unbalanced => 3,
    };
    let period_from = parse_optional_search_date(&request.period_from, "period_from")?;
    let period_to = parse_optional_search_date(&request.period_to, "period_to")?;
    let account = (!request.account.is_empty())
        .then(|| AccountNumber::parse(&request.account).map_err(Status::invalid_argument))
        .transpose()?;
    let relations = resolve_accounting_relations(db_pool, &request.profile_name).await?;
    let accounts = if account.is_some() {
        Some(resolve_account_tracking_relation(db_pool, &request.profile_name).await?)
    } else {
        None
    };
    let fetch_limit = i64::from(page_size) + 1;
    let schema = relations.schema_id();
    let effective = effective_line_predicate(schema);
    let account_filter = match &accounts {
        Some(accounts) => format!(
            " AND EXISTS (
                SELECT 1 FROM journal_lines line JOIN {} account ON account.id = line.account_ref
                WHERE line.schema_id = {schema} AND line.journal_book_id = journal.id AND line.deleted = FALSE
                  AND {effective}
                  AND LEFT(account.number, LENGTH($5)) = $5)",
            accounts.table(),
        ),
        None => String::new(),
    };
    let filters = format!(
        r#"(STRPOS(LOWER(journal.journal_name), LOWER($1)) > 0
              OR STRPOS(LOWER(journal.description), LOWER($1)) > 0)
           AND ($2 = 0
                OR ($2 = 1 AND journal.closed_at IS NULL)
                OR ($2 = 2 AND journal.closed_at IS NOT NULL)
                OR ($2 = 3 AND journal.balance <> 0))
           AND ($3::DATE IS NULL OR period.period_end >= $3)
           AND ($4::DATE IS NULL OR period.period_start <= $4){account_filter}"#,
    );
    let journals = "journal_books journal JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id";
    let (cursor_param, limit_param) = if accounts.is_some() { ("$6", "$7") } else { ("$5", "$6") };
    // Descending pages start above every id, so an empty cursor means "from the newest".
    let (cursor, order) = if request.newest_first {
        (
            if after_journal_id == 0 { i64::MAX } else { after_journal_id },
            (format!("journal.id < {cursor_param}"), "DESC"),
        )
    } else {
        (after_journal_id, (format!("journal.id > {cursor_param}"), "ASC"))
    };
    let count_fut = async {
        let mut query = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*)::BIGINT FROM {journals} WHERE journal.schema_id = {schema} AND {filters}",
        )))
        .bind(name_query)
        .bind(status_code)
        .bind(period_from.map(|date| date.to_sqlx()))
        .bind(period_to.map(|date| date.to_sqlx()));
        if let Some(account) = account.as_ref() {
            query = query.bind(account);
        }
        query
            .fetch_one(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to count journals: {}", error)))
    };
    let rows_fut = async {
        let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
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
                      journal.accounting_period_id, period.period_start, period.period_end,
                      dates.first_posting_date,
                      dates.last_posting_date
               FROM {journals}
               LEFT JOIN LATERAL (
                   SELECT MIN(line.posting_date) AS first_posting_date,
                          MAX(line.posting_date) AS last_posting_date
                   FROM journal_lines line
                   WHERE line.schema_id = {schema}
                     AND line.journal_book_id = journal.id
                     AND line.deleted = FALSE
                     AND {effective}
               ) dates ON TRUE
               WHERE journal.schema_id = {schema}
                 AND {filters}
                 AND {}
               ORDER BY journal.id {}
               LIMIT {limit_param}"#,
            order.0,
            order.1,
        )))
        .bind(name_query)
        .bind(status_code)
        .bind(period_from.map(|date| date.to_sqlx()))
        .bind(period_to.map(|date| date.to_sqlx()));
        if let Some(account) = account.as_ref() {
            query = query.bind(account);
        }
        query
            .bind(cursor)
            .bind(fetch_limit)
            .fetch_all(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to search journals: {}", error)))
    };
    let (total_count, rows) = tokio::try_join!(count_fut, rows_fut)?;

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
    let row = sqlx::query!(
        r#"SELECT COUNT(*)::BIGINT AS "journal_count!",
                  COUNT(*) FILTER (WHERE balance = 0)::BIGINT
                      AS "balanced_journal_count!",
                  COUNT(*) FILTER (WHERE balance <> 0)::BIGINT
                      AS "unbalanced_journal_count!",
                  CURRENT_TIMESTAMP AS "calculated_at!: jiff_sqlx::Timestamp"
           FROM journal_books
           WHERE schema_id = $1"#,
        relations.schema_id(),
    )
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to calculate accounting status: {}", error))
    })?;

    Ok(AccountingStatus {
        all_journals_balanced: row.unbalanced_journal_count == 0,
        journal_count: row.journal_count,
        balanced_journal_count: row.balanced_journal_count,
        unbalanced_journal_count: row.unbalanced_journal_count,
        calculated_at: row.calculated_at.to_jiff().to_string(),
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
    let count_fut = async {
        sqlx::query_scalar!(
            r#"SELECT COUNT(*)::BIGINT AS "count!"
               FROM journal_books
               WHERE schema_id = $1
                 AND balance <> 0
                 AND ($2::TEXT IS NULL OR currency = $2)"#,
            relations.schema_id(),
            currency.as_deref(),
        )
        .fetch_one(db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to count unbalanced journals: {}", error)))
    };
    let rows_fut = async {
        sqlx::query_as!(
            UnbalancedJournalRow,
            r#"SELECT journal.id AS journal_id,
                      journal.journal_name,
                      journal.description,
                      journal.currency,
                      journal.total_debit AS "total_debit: StoredDecimal",
                      journal.total_credit AS "total_credit: StoredDecimal",
                      journal.balance AS "balance: StoredDecimal",
                      CASE WHEN journal.balance > 0 THEN 'debit' ELSE 'credit' END AS "missing_side!",
                      ABS(journal.balance) AS "missing_amount: StoredDecimal",
                      journal.active_line_count,
                      journal.created_at AS "created_at: jiff_sqlx::Timestamp",
                      journal.accounting_period_id,
                      period.period_start AS "period_start: jiff_sqlx::Date",
                      period.period_end AS "period_end: jiff_sqlx::Date"
               FROM journal_books journal
               JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
               WHERE journal.schema_id = $1
                 AND journal.balance <> 0
                 AND ($2::TEXT IS NULL OR journal.currency = $2)
                 AND journal.id > $3
               ORDER BY journal.id
               LIMIT $4"#,
            relations.schema_id(),
            currency.as_deref(),
            after_journal_id,
            fetch_limit,
        )
        .fetch_all(db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to list unbalanced journals: {}", error)))
    };
    let (total_unbalanced_count, rows) = tokio::try_join!(count_fut, rows_fut)?;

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
    soft_delete_journal_line_with_actor(db_pool, request, None).await
}

pub(crate) async fn soft_delete_journal_line_with_actor(
    db_pool: &PgPool,
    request: SoftDeleteJournalLineRequest,
    actor: Option<Uuid>,
) -> Result<Journal, Status> {
    validate_journal_id(request.journal_id)?;
    if request.journal_line_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-5ccd8948b970",
        ));
    }

    write_transaction::retry(|| soft_delete_journal_line_attempt(db_pool, &request, actor)).await?;
    load_journal(db_pool, &request.profile_name, request.journal_id, false).await
}

async fn soft_delete_journal_line_attempt(
    db_pool: &PgPool,
    request: &SoftDeleteJournalLineRequest,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let relations =
        resolve_accounting_relations_in_transaction(&mut tx, &request.profile_name).await?;
    lock_mutable_journal(&mut tx, &relations, request.journal_id).await?;
    ensure_journal_period_mutable(&mut tx, &relations, request.journal_id).await?;
    let source_table_definition_id = sqlx::query_scalar!(
        r#"SELECT source_table_definition_id
           FROM journal_lines
           WHERE schema_id = $1 AND id = $2 AND journal_book_id = $3 AND deleted = FALSE
           FOR UPDATE"#,
        relations.schema_id(),
        request.journal_line_id,
        request.journal_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock journal line: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-6a9be19c1f4d",
            &[
                ("v0", format!("{}", request.journal_line_id)),
                ("v1", format!("{}", request.journal_id)),
            ],
        )
    })?;
    // A source-backed line follows its managed row; unhooking it here would
    // free the row from the journal and period locks.
    if source_table_definition_id.is_some() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-e1887592fe1a",
            &[("v0", format!("{}", request.journal_line_id))],
        ));
    }
    let deleted_line = sqlx::query_scalar!(
        r#"UPDATE journal_lines
           SET deleted = TRUE,
               deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP)
           WHERE schema_id = $1 AND id = $2 AND journal_book_id = $3 AND deleted = FALSE
           RETURNING id"#,
        relations.schema_id(),
        request.journal_line_id,
        request.journal_id,
    )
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
    record_removed_journal_lines(&mut tx, &relations, &[request.journal_line_id]).await?;
    refresh_journal_totals(&mut tx, &relations, request.journal_id).await?;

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

    write_transaction::commit(tx, actor).await
}

/// One validated line of a journal correction.
struct LineCorrection {
    original_line_id: i64,
    reason: String,
    conversion_options: Option<CurrencyConversionOptions>,
    replacement: PostingLine,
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
        validated.push(LineCorrection {
            original_line_id: correction.journal_line_id,
            reason: correction_reason,
            conversion_options,
            replacement,
        });
    }

    write_transaction::retry(|| {
        correct_journal_attempt(
            db_pool,
            &profile_name,
            journal_id,
            correction_date,
            &validated,
            corrected_by_user_id,
        )
    })
    .await?;
    load_journal(db_pool, &profile_name, journal_id, false).await
}

async fn correct_journal_attempt(
    db_pool: &PgPool,
    profile_name: &str,
    journal_id: i64,
    correction_date: Date,
    corrections: &[LineCorrection],
    corrected_by_user_id: Uuid,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let relations = resolve_accounting_relations_in_transaction(&mut tx, profile_name).await?;
    let journal = sqlx::query!(
        r#"SELECT currency, accounting_period_id, closed_at IS NOT NULL AS "closed!"
           FROM journal_books
           WHERE schema_id = $1 AND id = $2
           FOR UPDATE"#,
        relations.schema_id(),
        journal_id,
    )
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
    let accounting_currency = journal.currency;
    let period_id = ensure_journal_period_mutable(&mut tx, &relations, journal_id).await?;
    if resolve_accounting_period(&mut tx, relations.schema_id(), correction_date).await?
        != period_id
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9784b7f94b76",
        ));
    }

    let was_closed = journal.closed;
    if was_closed {
        sqlx::query!(
            r#"UPDATE journal_books
               SET closed_at = NULL, closed_by = NULL
               WHERE schema_id = $1 AND id = $2"#,
            relations.schema_id(),
            journal_id,
        )
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("reopen journal for correction", error))?;
    }

    let mut sorted_original_ids =
        corrections.iter().map(|correction| correction.original_line_id).collect::<Vec<_>>();
    sorted_original_ids.sort_unstable();
    let locked_originals: HashMap<i64, Option<i64>> = sqlx::query_as::<_, (i64, Option<i64>)>(
        "SELECT id, source_table_definition_id
         FROM journal_lines
         WHERE schema_id = $1 AND journal_book_id = $2 AND deleted = FALSE AND id = ANY($3)
         ORDER BY id
         FOR UPDATE",
    )
    .bind(relations.schema_id())
    .bind(journal_id)
    .bind(&sorted_original_ids)
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock original line: {error}")))?
    .into_iter()
    .collect();
    for original_line_id in &sorted_original_ids {
        let source_table_definition_id = locked_originals
            .get(original_line_id)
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
        if source_table_definition_id.is_some() {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-9fdb4fea3375",
                &[("v0", format!("{}", original_line_id))],
            ));
        }
    }

    let first_line_number = next_line_number(&mut tx, &relations, journal_id).await?;
    let lines_definition_id = journal_lines_definition_id(&mut tx, &relations).await?;
    let account_requests = corrections
        .iter()
        .map(|correction| {
            (
                correction.replacement.account(),
                correction.replacement.currency_code(),
            )
        })
        .collect::<Vec<_>>();
    let account_ids = resolve_account_number_ids(&mut tx, &relations, &account_requests).await?;
    let mut removed_line_ids = Vec::with_capacity(corrections.len());
    let mut replacement_line_ids = Vec::with_capacity(corrections.len());
    for (index, correction) in corrections.iter().enumerate() {
        let LineCorrection { original_line_id, reason, conversion_options, replacement } = correction;
        let original_line_id = *original_line_id;
        let line_offset = i32::try_from(index)
            .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-5c108e6e331e"))?;
        let line_number = first_line_number
            .checked_add(line_offset)
            .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-2027d56be049"))?;
        let account_id =
            account_ids[&(replacement.account().to_string(), replacement.currency_code().to_owned())];
        let replacement_line_id = reserve_journal_line_id(&mut tx).await?;
        let prepared = prepare_journal_amount(
            &mut tx,
            &relations,
            lines_definition_id,
            replacement_line_id,
            &replacement.money(),
            &accounting_currency,
            correction_date,
            conversion_options.clone(),
            Some(corrected_by_user_id),
        )
        .await?;

        sqlx::query!(
            r#"UPDATE journal_lines
               SET deleted = TRUE, deleted_at = CURRENT_TIMESTAMP
               WHERE schema_id = $1 AND id = $2"#,
            relations.schema_id(),
            original_line_id,
        )
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("supersede journal line", error))?;
        removed_line_ids.push(original_line_id);
        sqlx::query!(
            r#"INSERT INTO journal_lines
               (schema_id, id, journal_book_id, line_number, account_ref, side, amount, description,
                original_amount, original_currency, conversion_evidence_id, conversion_table_definition_id,
                posting_date)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)"#,
            relations.schema_id(),
            replacement_line_id,
            journal_id,
            line_number,
            account_id,
            replacement.side().as_str(),
            *prepared.amount.amount(),
            replacement.description(),
            prepared.original().map(|money| *money.amount()),
            prepared.original().map(|money| money.currency().iso_alpha_code),
            prepared.conversion_evidence_id,
            prepared.conversion_table_definition_id,
            correction_date.to_sqlx() as _,
        )
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("insert corrected journal line", error))?;
        replacement_line_ids.push(replacement_line_id);
        sqlx::query!(
            r#"INSERT INTO journal_line_corrections
               (schema_id, journal_id, original_line_id, replacement_line_id, reason,
                corrected_by_user_id)
               VALUES ($1, $2, $3, $4, $5, $6)"#,
            relations.schema_id(),
            journal_id,
            original_line_id,
            replacement_line_id,
            reason,
            corrected_by_user_id,
        )
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("record journal line correction", error))?;
    }

    record_removed_journal_lines_with_context(
        &mut tx,
        &relations,
        &removed_line_ids,
        Some(&accounting_currency),
        Some(lines_definition_id),
    )
    .await?;
    record_journal_lines_with_context(
        &mut tx,
        &relations,
        &replacement_line_ids,
        Some(&accounting_currency),
        Some(lines_definition_id),
    )
    .await?;
    let balanced =
        refresh_journal_totals_returning_balanced(&mut tx, &relations, journal_id).await?;
    if was_closed {
        if !balanced {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d1c8a8e226d8",
            ));
        }
        sqlx::query!(
            r#"UPDATE journal_books
               SET closed_at = CURRENT_TIMESTAMP, closed_by = $3
               WHERE schema_id = $1 AND id = $2"#,
            relations.schema_id(),
            journal_id,
            corrected_by_user_id,
        )
        .execute(&mut *tx)
        .await
        .map_err(|error| journal_mutation_error("close corrected journal", error))?;
    }
    enqueue_search_index_job(
        &mut tx,
        profile_name,
        JOURNAL_TABLE_NAME,
        journal_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist journal indexing job: {error}"))
    })?;
    write_transaction::commit(tx, Some(corrected_by_user_id)).await
}

pub(crate) async fn refresh_journal_totals(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<(), Status> {
    refresh_journal_totals_returning_balanced(tx, relations, journal_id).await?;
    Ok(())
}

async fn refresh_journal_totals_returning_balanced(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<bool, Status> {
    let balanced = sqlx::query_scalar::<_, bool>(
        "UPDATE journal_books journal
         SET total_debit = totals.total_debit,
             total_credit = totals.total_credit,
             active_line_count = totals.active_line_count
         FROM (
             SELECT COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0) AS total_debit,
                    COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS total_credit,
                    COUNT(*)::BIGINT AS active_line_count
             FROM journal_lines line
             WHERE line.schema_id = $1
               AND NOT line.deleted AND line.reverses_line_id IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM journal_lines reversal
                   WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id
               )
               AND line.journal_book_id = $2
         ) totals
         WHERE journal.schema_id = $1 AND journal.id = $2
         RETURNING COALESCE(journal.balance = 0, FALSE)",
    )
    .bind(relations.schema_id())
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| journal_mutation_error("refresh journal totals", error))?;
    balanced.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", journal_id))],
        )
    })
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
    let account = AccountNumber::parse(&input.account).map_err(|error| {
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
    let row = sqlx::query!(
        r#"SELECT journal.currency,
                  journal.closed_at IS NOT NULL AS "closed!"
           FROM journal_books journal
           WHERE journal.schema_id = $1 AND journal.id = $2
           FOR UPDATE OF journal"#,
        relations.schema_id(),
        journal_id,
    )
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
    if row.closed {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-518d8a691276",
            &[("v0", format!("{}", journal_id))],
        ));
    }
    Ok(row.currency)
}

async fn next_line_number(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<i32, Status> {
    sqlx::query_scalar!(
        r#"SELECT COALESCE(MAX(line_number), 0)::INTEGER + 1 AS "line_number!"
           FROM journal_lines
           WHERE schema_id = $1 AND journal_book_id = $2"#,
        relations.schema_id(),
        journal_id,
    )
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
    let header_fut = async {
        sqlx::query!(
            r#"SELECT journal.journal_name, journal.currency, journal.description,
                      journal.created_at AS "created_at: jiff_sqlx::Timestamp",
                      journal.accounting_period_id,
                      period.period_start AS "period_start: jiff_sqlx::Date",
                      period.period_end AS "period_end: jiff_sqlx::Date",
                      journal.total_debit AS "total_debit: StoredDecimal",
                      journal.total_credit AS "total_credit: StoredDecimal",
                      journal.balance AS "balance: StoredDecimal",
                      journal.closed_at IS NOT NULL AS "closed!",
                      journal.closed_at AS "closed_at: jiff_sqlx::Timestamp",
                      COALESCE(journal.closed_by::TEXT, '') AS "closed_by_user_id!"
               FROM journal_books journal
               JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
               WHERE journal.schema_id = $1 AND journal.id = $2"#,
            relations.schema_id(),
            journal_id,
        )
        .fetch_optional(db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load journal: {}", error)))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-afc9a7b5fb7e",
                &[("v0", format!("{}", journal_id))],
            )
        })
    };
    let (header, accounts) = tokio::try_join!(
        header_fut,
        resolve_account_tracking_relation(db_pool, profile_name),
    )?;
    let currency = header.currency;

    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.id, line.line_number, line.side, account.number AS account_number,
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
           FROM journal_lines line
           JOIN {} account ON account.id = line.account_ref
           LEFT JOIN table_definitions source_table
             ON source_table.id = line.source_table_definition_id
           LEFT JOIN journal_line_corrections correction
             ON correction.schema_id = $3
            AND correction.replacement_line_id = line.id
           WHERE line.schema_id = $3
             AND line.journal_book_id = $1
             AND ($2 OR line.deleted = FALSE)
           ORDER BY line.line_number"#,
        accounts.table()
    )))
    .bind(journal_id)
    .bind(include_deleted)
    .bind(relations.schema_id())
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load journal lines: {}", error)))?;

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
            account: row
                .try_get::<AccountNumber, _>("account_number")
                .map_err(row_error)?
                .to_string(),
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
        journal_name: header.journal_name,
        currency: currency.clone(),
        description: header.description,
        created_at: header.created_at.to_jiff().to_string(),
        lines,
        total_debit: stored_journal_money(header.total_debit, &currency)?,
        total_credit: stored_journal_money(header.total_credit, &currency)?,
        balance: computed_journal_money(header.balance, &currency)?,
        closed: header.closed,
        closed_at: header
            .closed_at
            .map(|timestamp| timestamp.to_jiff().to_string())
            .unwrap_or_default(),
        closed_by_user_id: header.closed_by_user_id,
        accounting_period_id: header.accounting_period_id,
        period_start: header.period_start.to_jiff().to_string(),
        period_end: header.period_end.to_jiff().to_string(),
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

struct UnbalancedJournalRow {
    journal_id: i64,
    journal_name: String,
    description: String,
    currency: String,
    total_debit: StoredDecimal,
    total_credit: StoredDecimal,
    balance: Option<StoredDecimal>,
    missing_side: String,
    missing_amount: Option<StoredDecimal>,
    active_line_count: i64,
    created_at: jiff_sqlx::Timestamp,
    accounting_period_id: i64,
    period_start: jiff_sqlx::Date,
    period_end: jiff_sqlx::Date,
}

fn unbalanced_journal_from_row(row: UnbalancedJournalRow) -> Result<UnbalancedJournalSummary, Status> {
    let missing_side = match row.missing_side.as_str() {
        "debit" => JournalSide::Debit,
        "credit" => JournalSide::Credit,
        _ => {
            return Err(crate::error::internal(
                "Calculated missing journal side is invalid",
            ));
        }
    };
    let currency = row.currency;

    Ok(UnbalancedJournalSummary {
        journal_id: row.journal_id,
        journal_name: row.journal_name,
        description: row.description,
        currency: currency.clone(),
        total_debit: stored_journal_money(row.total_debit, &currency)?,
        total_credit: stored_journal_money(row.total_credit, &currency)?,
        balance: computed_journal_money(row.balance, &currency)?,
        missing_side: missing_side.into(),
        missing_amount: computed_journal_money(row.missing_amount, &currency)?,
        active_line_count: row.active_line_count,
        created_at: row.created_at.to_jiff().to_string(),
        accounting_period_id: row.accounting_period_id,
        period_start: row.period_start.to_jiff().to_string(),
        period_end: row.period_end.to_jiff().to_string(),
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

fn journal_conversion_request(
    relations: &AccountingRelations, money: &IsoMoney, accounting_currency: &str,
    conversion_basis_date: Date, conversion_options: Option<CurrencyConversionOptions>,
) -> Result<Option<ConversionRequest>, Status> {
    if money.currency().iso_alpha_code == accounting_currency {
        if conversion_options.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e246419892b9",
            ));
        }
        return Ok(None);
    }
    // The server never picks a rate for the ledger on its own.
    let Some(conversion_options) = conversion_options else {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-c5f60a2e91d8",
            &[("v0", money.currency().iso_alpha_code.to_string())],
        ));
    };
    Ok(Some(ConversionRequest {
        profile_name: relations.profile_name().to_string(),
        original: *money,
        target_currency: require_iso_currency_code(accounting_currency)
            .map_err(Status::invalid_argument)?,
        basis_date: conversion_basis_date,
        rounding: MoneyRounding::HalfUp,
        purpose: crate::currency_conversion::ConversionPurpose::Posting,
        options: Some(conversion_options),
    }))
}

async fn prepare_journal_amount(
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
    let Some(request) = journal_conversion_request(relations, money, accounting_currency,
        conversion_basis_date, conversion_options)? else {
        return Ok(PreparedJournalAmount { amount: *money, conversion: None,
            conversion_evidence_id: None, conversion_table_definition_id: None });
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
        conversion: Some(conversion.conversion),
        conversion_evidence_id: Some(conversion.evidence_id),
        conversion_table_definition_id: Some(conversion.table_definition_id),
    })
}

/// Claim the identifier of the line before inserting it, so its conversion evidence
/// can be written first and the stored row is complete at revision 1.
pub(super) async fn reserve_journal_line_id(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<i64, Status> {
    sqlx::query_scalar!(r#"SELECT nextval(pg_get_serial_sequence('journal_lines', 'id')) AS "id!""#)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to reserve journal line: {error}")))
}

fn journal_money(
    row: &sqlx::postgres::PgRow,
    column: &str,
    currency: &str,
) -> Result<Option<common::proto::kompress::common::Money>, Status> {
    read_money(row, column, currency).map(|money| Some(money_to_proto(&money)))
}

fn stored_money(amount: StoredDecimal, currency: &str) -> Result<IsoMoney, Status> {
    amounts::money_from_decimal(amount.0, currency).map_err(crate::error::internal)
}

fn stored_journal_money(
    amount: StoredDecimal,
    currency: &str,
) -> Result<Option<common::proto::kompress::common::Money>, Status> {
    stored_money(amount, currency).map(|money| Some(money_to_proto(&money)))
}

/// Generated and derived journal amounts carry no NOT NULL metadata, but are never null.
fn computed_journal_money(
    amount: Option<StoredDecimal>,
    currency: &str,
) -> Result<Option<common::proto::kompress::common::Money>, Status> {
    let amount = amount.ok_or_else(|| crate::error::internal("Computed journal amount is missing"))?;
    stored_journal_money(amount, currency)
}

/// Effective-line predicate for the journal queries that must stay dynamic.
fn effective_line_predicate(schema_id: i64) -> String {
    format!(
        "NOT line.deleted AND line.reverses_line_id IS NULL
         AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = {schema_id} AND reversal.reverses_line_id = line.id)"
    )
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
        == Some("journal_books_name_unique")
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

fn journal_search_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read journal search result: {}", error))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eur(amount: &str) -> Option<common::proto::kompress::common::Money> {
        Some(common::proto::kompress::common::Money {
            amount: amount.into(),
            currency: "EUR".into(),
        })
    }

    #[sqlx::test(migrations = false)]
    async fn accounting_posts_same_currency_without_exchange_rate_storage(pool: sqlx::PgPool) {
        use common::proto::kompress::exchange_rates::{
            ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
        };
        use common::proto::kompress::table_definition::{
            ColumnDefinition, PostTableDefinitionRequest,
        };
        use common::proto::kompress::tables_data::PostTableDataRequest;
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        crate::db::migrate_modules(&pool, &["accounting".into()])
            .await
            .unwrap();
        let schema_id = sqlx::query_scalar::<_, i64>("INSERT INTO schemas (name, accounting_currency) VALUES ('company', 'EUR') RETURNING id")
            .fetch_one(&pool).await.unwrap();
        let mut transaction = pool.begin().await.unwrap();
        crate::ledgers::numeric::provision_quantity_ledger_system_table(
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
                    data: common::cell_input::value_writes([(
                        "code".into(),
                        common::proto::kompress::common::CellValue {
                            kind: Some(common::proto::kompress::common::cell_value::Kind::Text(code.into())),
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
            common::proto::kompress::accounting::ConfigureAccountingPeriodRequest {
                profile_name: "company".into(),
                period_start: "2026-01-01".into(),
                period_type: common::proto::kompress::accounting::AccountingPeriodType::Year.into(),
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
        let conversion_options = crate::modules::exchange_rates::application::conversion_options(
            ExchangeRateSelection {
                date_rule: ExchangeRateDateRule::OnOrBeforeDate.into(),
                source: ExchangeRateSource::Official.into(),
                ..Default::default()
            },
        )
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
                        amount: Some(common::proto::kompress::common::Money {
                            amount: "100".into(),
                            currency: "CZK".into(),
                        }),
                        conversion_options: Some(conversion_options.clone()),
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
        assert_eq!(
            error.message(),
            crate::i18n::text("server-extra-2980b3f803f0")
        );
        let journals: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM journal_books WHERE schema_id = (SELECT id FROM schemas WHERE name = 'company')")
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
            "journal_books",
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
                "SELECT COUNT(*) FROM journal_lines WHERE journal_book_id = $1"
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
            2
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM journal_books WHERE id = $1")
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
