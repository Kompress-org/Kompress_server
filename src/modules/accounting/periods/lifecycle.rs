//! Accounting-period lifecycle and snapshots.

use crate::modules::legal_archive;
use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use crate::tables_data::write_transaction;
use serde_json::json;
use super::PeriodStatus;
use crate::column_types::money::money_to_proto;
use crate::column_types::money::money_from_decimal;
use crate::column_types::stored_decimal::StoredDecimal;
use common::proto::kompress::accounting::{
    AccountingPeriod, AccountingPeriodStatus, AccountingPeriodType, ApproveProfileRequest,
    CloseAccountingPeriodRequest, ConfigureAccountingPeriodRequest, GetAccountingPeriodRequest,
    GetProfileApprovalRequest, ListAccountingPeriodsRequest, ListAccountingPeriodsResponse,
    ListPeriodBalancesRequest, ListPeriodBalancesResponse, PeriodBalance,
    PeriodDenominationBalance, ProfileApproval, ReopenAccountingPeriodRequest,
};
use common::proto::kompress::tables_data::OwnerMovePreview;
use jiff::{ToSpan, civil::Date};
use jiff_sqlx::ToSqlx;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::AccountNumber;
use crate::modules::accounting::relations::{
    AccountingRelations, accounting_currency, resolve_accounting_relations,
    resolve_accounting_relations_in_transaction,
};

pub async fn configure_accounting_period(
    db_pool: &PgPool,
    request: ConfigureAccountingPeriodRequest,
) -> Result<AccountingPeriod, Status> {
    configure_accounting_period_with_actor(db_pool, request, None).await
}

pub(crate) async fn configure_accounting_period_with_actor(
    db_pool: &PgPool,
    request: ConfigureAccountingPeriodRequest,
    actor: Option<Uuid>,
) -> Result<AccountingPeriod, Status> {
    let period_start = parse_accounting_date(&request.period_start, "period_start")?;
    let period_type = resolve_period_type(request.period_type)?;
    let period_end = period_span_end(period_start, period_type, &request.period_end)?;

    let period_id = write_transaction::retry(|| {
        configure_accounting_period_attempt(db_pool, &request, actor, period_start, period_type, period_end)
    })
    .await?;
    load_period(db_pool, period_id).await
}

async fn configure_accounting_period_attempt(
    db_pool: &PgPool,
    request: &ConfigureAccountingPeriodRequest,
    actor: Option<Uuid>,
    period_start: Date,
    period_type: AccountingPeriodType,
    period_end: Date,
) -> Result<i64, Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let relations = resolve_accounting_relations_in_transaction(&mut tx, &request.profile_name).await?;

    lock_schema_periods_exclusive(&mut tx, relations.schema_id()).await?;
    ensure_profile_unapproved(&mut tx, relations.schema_id(), "configured").await?;
    let existing = sqlx::query!(
        r#"SELECT id, period_start AS "period_start: jiff_sqlx::Date", period_end AS "period_end: jiff_sqlx::Date", previous_period_id, period_type, status AS "status: PeriodStatus" FROM periods WHERE schema_id = $1 AND financial_year_id IS NULL FOR UPDATE"#,
        relations.schema_id(),
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(period_row_error)?;
    if existing.len() > 1 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-973e39821f8f",
        ));
    }
    let existing_id = existing.first().map(|period| period.id);
    if let Some(period) = existing.first() {
        let (id, start, end, previous, kind, status) = (
            &period.id,
            &period.period_start,
            &period.period_end,
            &period.previous_period_id,
            &period.period_type,
            &period.status,
        );
        if start.to_jiff() == period_start
            && end.to_jiff() == period_end
            && *previous == request.previous_period_id
            && kind == period_type_code(period_type)
        {
            write_transaction::commit(tx, actor).await?;
            return Ok(*id);
        }
        let has_dependents = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM periods WHERE previous_period_id = $1 OR financial_year_id = $1) AS "exists!""#,
            *id,
        )
        .fetch_one(&mut *tx).await.map_err(period_row_error)?;
        let has_journals = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM journal_books WHERE schema_id = $1) AS "exists!""#,
            relations.schema_id(),
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(period_row_error)?;
        if *status != PeriodStatus::Open || has_dependents || crate::modules::carry_manual::has_dependents(&mut tx, relations.schema_id(), *id).await? || crate::modules::carry_accounts::has_dependents(&mut tx, relations.schema_id(), *id).await? || has_journals {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-886d3f0afe50",
            ));
        }
    }
    if let Some(previous_period_id) = request.previous_period_id {
        if previous_period_id <= 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-933bbef64984",
            ));
        }
        let previous = sqlx::query!(
            r#"SELECT schema_id, period_end AS "period_end: jiff_sqlx::Date",
                    EXISTS (SELECT 1 FROM periods successor WHERE successor.previous_period_id = periods.id AND successor.financial_year_id IS NULL AND ($2::BIGINT IS NULL OR successor.id <> $2)) AS "has_successor!"
             FROM periods WHERE id = $1 AND financial_year_id IS NULL FOR UPDATE"#,
            previous_period_id, existing_id,
        )
        .fetch_optional(&mut *tx).await.map_err(period_row_error)?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::NotFound, "server-template-a1e565d20050", &[("v0", format!("{}", previous_period_id))]))?;
        if previous.schema_id == relations.schema_id() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-3e577a934dd3",
            ));
        }
        if previous.has_successor {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-0f99ee665655",
            ));
        }
        if previous.period_end.to_jiff().tomorrow().ok() != Some(period_start) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d3480974b67b",
            ));
        }
    }
    // Existing first-profile opening activity is retained. Other out-of-range
    // journals must be resolved explicitly, never hidden by a new date range.
    let outside = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1 FROM journal_books journal
               JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
               WHERE journal.schema_id = $1
                 AND (period.period_end > $3 OR ($4 AND period.period_start < $2))
           ) AS "exists!""#,
        relations.schema_id(),
        period_start.to_sqlx() as _,
        period_end.to_sqlx() as _,
        request.previous_period_id.is_some(),
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(period_row_error)?;
    if outside {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-19aeaa402818",
        ));
    }
    if let Some(id) = existing_id {
        sqlx::query!("UPDATE periods SET period_start = $2, period_end = $3, previous_period_id = $4, period_type = $5, updated_at = CURRENT_TIMESTAMP WHERE id = $1",
            id, period_start.to_sqlx() as _, period_end.to_sqlx() as _,
            request.previous_period_id, period_type_code(period_type))
            .execute(&mut *tx).await.map_err(period_row_error)?;
        write_transaction::commit(tx, actor).await?;
        return Ok(id);
    }

    let period_id = sqlx::query_scalar!(
        r#"INSERT INTO periods (
               schema_id, period_start, period_end, previous_period_id, period_type
           ) VALUES ($1, $2, $3, $4, $5)
           RETURNING id"#,
        relations.schema_id(),
        period_start.to_sqlx() as _,
        period_end.to_sqlx() as _,
        request.previous_period_id,
        period_type_code(period_type),
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(configure_period_error)?;

    write_transaction::commit(tx, actor).await?;
    Ok(period_id)
}

pub async fn close_accounting_period(
    db_pool: &PgPool,
    request: CloseAccountingPeriodRequest,
    closed_by_user_id: Uuid,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;

    write_transaction::retry(|| close_accounting_period_attempt(db_pool, &request, closed_by_user_id))
        .await?;
    load_period(db_pool, request.period_id).await
}

async fn close_accounting_period_attempt(
    db_pool: &PgPool,
    request: &CloseAccountingPeriodRequest,
    closed_by_user_id: Uuid,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let schema_id = period_schema_id(&mut tx, request.period_id).await?;
    lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    super::balance_carry_forward::lock_carry_forward_rules(&mut tx, request.period_id).await?;
    close_period_in_transaction(&mut tx, request, closed_by_user_id, CloseMode::Requested).await?;
    write_transaction::commit(tx, Some(closed_by_user_id)).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CloseMode {
    Requested,
    AnnualFinalization,
}

pub(super) async fn close_period_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    request: &CloseAccountingPeriodRequest,
    closed_by_user_id: Uuid,
    mode: CloseMode,
) -> Result<(), Status> {
    let period = sqlx::query!(
        r#"SELECT id, schema_id, period_start AS "period_start: jiff_sqlx::Date", period_end AS "period_end: jiff_sqlx::Date",
                  status AS "status: PeriodStatus", previous_period_id, financial_year_id
           FROM periods
           WHERE id = $1
           FOR UPDATE"#,
        request.period_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| crate::i18n::status_args(tonic::Code::NotFound, "server-template-c29b65925082", &[("v0", format!("{}", request.period_id))]))?;

    let financial_year_id: Option<i64> = period.financial_year_id;
    if let Some(year_id) = financial_year_id {
        let annual_status: PeriodStatus =
            sqlx::query_scalar!(r#"SELECT status AS "status: PeriodStatus" FROM periods WHERE id = $1"#, year_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(period_row_error)?;
        if annual_status != PeriodStatus::Open {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-daf4179722dd",
            ));
        }
    }
    let status: PeriodStatus = period.status;
    if status == PeriodStatus::Closed {
        return Ok(());
    }

    let schema_id: i64 = period.schema_id;
    let period_start: Date = period.period_start.to_jiff();
    let period_end: Date = period.period_end.to_jiff();
    let previous_period_id: Option<i64> = period.previous_period_id;
    if let Some(previous_period_id) = previous_period_id {
        let previous = sqlx::query!(
            r#"SELECT period_end AS "period_end: jiff_sqlx::Date", status AS "status: PeriodStatus"
               FROM periods
               WHERE id = $1
               FOR SHARE"#,
            previous_period_id,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load previous period: {error}"))
        })?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-a1e565d20050",
                &[("v0", format!("{}", previous_period_id))],
            )
        })?;
        if previous.status == PeriodStatus::Open {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-0c110e1d83cf",
                &[("v0", format!("{}", previous_period_id))],
            ));
        }
        if previous.period_end.to_jiff().tomorrow().ok() != Some(period_start) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-482efad74231",
                &[("v0", format!("{}", previous_period_id))],
            ));
        }
    }
    let relations = resolve_accounting_relations_for_schema(tx, schema_id).await?;
    let accounting_currency = accounting_currency(tx, &relations).await?;

    if financial_year_id.is_none() {
        let outside = sqlx::query_scalar!(
            r#"SELECT EXISTS (
                   SELECT 1 FROM journal_books journal
                   JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
                   WHERE journal.schema_id = $1
                     AND (period.period_end > $3 OR ($4 AND period.period_start < $2))
               ) AS "exists!""#,
            relations.schema_id(),
            period_start.to_sqlx() as _,
            period_end.to_sqlx() as _,
            previous_period_id.is_some(),
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(period_row_error)?;
        if outside {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-fa1e9ce80d82",
            ));
        }
    }

    let open_journals = sqlx::query_scalar!(
        r#"SELECT COUNT(*) AS "count!"
           FROM journal_books journal
           JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
           WHERE journal.schema_id = $1 AND period.period_start <= $2
             AND journal.closed_at IS NULL"#,
        relations.schema_id(),
        period_end.to_sqlx() as _,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect open journals: {error}")))?;
    if open_journals > 0 {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-b257abadaac4",
            &[
                ("v0", format!("{}", request.period_id)),
                ("v1", format!("{}", open_journals)),
            ],
        ));
    }
    crate::column_types::exchange_rate::require_rates_until(&mut **tx, schema_id, period_end).await?;
    crate::modules::accounting::posting::require_accounting_amounts_until(tx, schema_id, period_end).await?;

    sqlx::query!(
        r#"DELETE FROM period_balances
           WHERE period_id = $1"#,
        request.period_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to clear previous period balances: {error}"))
    })?;
    sqlx::query!(
        r#"DELETE FROM denomination_balances
           WHERE period_id = $1"#,
        request.period_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to clear previous period denomination balances: {error}"
        ))
    })?;

    if financial_year_id.is_none() {
        super::closing::ensure_final_period(tx, request.period_id).await?;
    }
    if mode == CloseMode::Requested {
        let valuations = super::revaluation::calculate(
            tx,
            &relations,
            request.period_id,
            period_start,
            period_end,
            previous_period_id,
            &accounting_currency,
            Some(closed_by_user_id),
        )
        .await?;
        let preview = serde_json::to_string(&valuations)
            .map_err(|error| crate::error::internal(error.to_string()))?;
        if (!valuations.is_empty() || !request.revaluation_preview.is_empty())
            && request.revaluation_preview != preview
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-eb2997928e2a",
            ));
        }
        super::revaluation::post_close(
            tx,
            &relations,
            request.period_id,
            period_end,
            &accounting_currency,
            closed_by_user_id,
            &valuations,
        )
        .await?;
    }
    if financial_year_id.is_none() {
        super::profit_loss::post_close(
            tx,
            &relations,
            request.period_id,
            period_start,
            period_end,
            previous_period_id,
            &accounting_currency,
            closed_by_user_id,
        )
        .await?;
        crate::modules::carry_accounts::post_close(tx, request.period_id, closed_by_user_id).await?;
        super::closing::close_remaining(tx, request.period_id, closed_by_user_id).await?;
    }

    super::balances::create_period_balance_snapshot(
        tx,
        &relations,
        request.period_id,
        schema_id,
        period_start,
        period_end,
        previous_period_id,
        &accounting_currency,
    )
    .await?;

    sqlx::query!(
        r#"UPDATE periods
           SET status = 'closed',
               closed_at = CURRENT_TIMESTAMP,
               closed_by = $2,
               denomination_balances_frozen = TRUE,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
        request.period_id,
        closed_by_user_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to close accounting period: {error}"))
    })?;
    freeze_posted_sources(tx, schema_id, request.period_id, closed_by_user_id).await?;
    if financial_year_id.is_none() {
        super::balance_carry_forward::store_carry_forward_after_close(tx, request.period_id, closed_by_user_id)
            .await?;
    }

    record_accounting_event(
        tx,
        schema_id,
        RowAuditEventKind::PeriodClosed,
        closed_by_user_id,
        json!({
            "period_id": request.period_id,
            "period_start": period_start.to_string(),
            "period_end": period_end.to_string(),
        }),
    )
    .await?;
    Ok(())
}

/// The row lock a closed period holds on the records it posted.
fn period_lock_ref(period_id: i64) -> String {
    format!("period:{period_id}")
}

/// Freezes every record whose journal lines belong to the closed period. An
/// internal period freezes its own journals' sources; the annual close
/// closes each internal period through this same path.
async fn freeze_posted_sources(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    period_id: i64,
    closed_by_user_id: Uuid,
) -> Result<(), Status> {
    let sources: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT DISTINCT line.source_table_definition_id, line.source_record_id
         FROM journal_lines line
         JOIN journal_books journal ON journal.schema_id = line.schema_id AND journal.id = line.journal_book_id
         WHERE line.schema_id = $1 AND journal.accounting_period_id = $2
           AND line.source_table_definition_id IS NOT NULL AND NOT line.deleted
         ORDER BY 1, 2",
    )
    .bind(schema_id)
    .bind(period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(period_row_error)?;
    crate::tables_data::row_locks::freeze_with_lookups(
        tx,
        schema_id,
        &sources,
        "accounting",
        &period_lock_ref(period_id),
        Some(closed_by_user_id),
        "accounting_period_closed",
        crate::tables_data::row_locks::LookupHold::Period(period_id),
    )
    .await
}

pub async fn reopen_accounting_period(
    db_pool: &PgPool,
    request: ReopenAccountingPeriodRequest,
    reopened_by_user_id: Uuid,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    write_transaction::retry(|| reopen_accounting_period_attempt(db_pool, &request, reopened_by_user_id, true))
        .await?;
    load_period(db_pool, request.period_id).await
}

pub(crate) async fn preview_reopen_accounting_period(
    db_pool: &PgPool,
    request: ReopenAccountingPeriodRequest,
    actor: Uuid,
) -> Result<OwnerMovePreview, Status> {
    validate_period_id(request.period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    write_transaction::retry(|| reopen_accounting_period_attempt(db_pool, &request, actor, false)).await
}

async fn reopen_accounting_period_attempt(
    db_pool: &PgPool,
    request: &ReopenAccountingPeriodRequest,
    reopened_by_user_id: Uuid,
    apply: bool,
) -> Result<OwnerMovePreview, Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let schema_id = period_schema_id(&mut tx, request.period_id).await?;
    lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    super::closing::ensure_reopen_allowed(&mut tx, request.period_id).await?;
    let period = sqlx::query_scalar!(
        r#"SELECT status AS "status: PeriodStatus"
           FROM periods
           WHERE id = $1
           FOR UPDATE"#,
        request.period_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c29b65925082",
            &[("v0", format!("{}", request.period_id))],
        )
    })?;

    if period == PeriodStatus::Open {
        if !apply || !request.preview_token.is_empty() {
            return Err(crate::tables_data::operations::owner_move::stale());
        }
        write_transaction::commit(tx, Some(reopened_by_user_id)).await?;
        return Ok(Default::default());
    }
    ensure_profile_unapproved(&mut tx, schema_id, "reopened").await?;

    let later_non_open = sqlx::query!(
        r#"WITH RECURSIVE successors AS (
               SELECT id, status
               FROM periods
               WHERE previous_period_id = $1
               UNION ALL
               SELECT period.id, period.status
               FROM periods period
               JOIN successors previous ON period.previous_period_id = previous.id
           )
           SELECT id AS "id!", status AS "status!: PeriodStatus"
           FROM successors
           WHERE status <> 'open'
           ORDER BY id
           LIMIT 1"#,
        request.period_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect later periods: {error}")))?;
    if let Some(later) = later_non_open {
        let (later_period_id, later_status) = (later.id, later.status);
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-9d87801251dd",
            &[
                ("v0", format!("{}", later_period_id)),
                ("v1", format!("{}", later_status)),
            ],
        ));
    }

    let previous = load_period(&mut *tx, request.period_id).await?;
    // The internal periods an annual reopen reopens with it.
    let child_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM periods WHERE schema_id = $1 AND financial_year_id = $2 ORDER BY id",
    )
    .bind(schema_id)
    .bind(request.period_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(period_row_error)?;
    record_accounting_event(
        &mut tx,
        schema_id,
        RowAuditEventKind::PeriodReopened,
        reopened_by_user_id,
        json!({
            "period_id": previous.id,
            "previous_closed_at": previous.closed_at,
            "previous_closed_by": previous.closed_by_user_id,
            "period_start": previous.period_start,
            "period_end": previous.period_end,
            "reopened_child_period_ids": child_ids,
        }),
    )
    .await?;
    sqlx::query!(
        r#"DELETE FROM period_balances
           WHERE period_id = $1"#,
        request.period_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to invalidate period balances: {error}"))
    })?;
    sqlx::query!(
        r#"DELETE FROM denomination_balances
           WHERE period_id = $1"#,
        request.period_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to invalidate period denomination balances: {error}"
        ))
    })?;
    sqlx::query!(
        r#"UPDATE periods
           SET status = 'open',
               closed_at = NULL,
               closed_by = NULL,
               denomination_balances_frozen = FALSE,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
        request.period_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to reopen accounting period: {error}"))
    })?;
    let relations = resolve_accounting_relations_for_schema(&mut tx, schema_id).await?;
    crate::modules::carry_accounts::reverse_on_reopen(&mut tx, request.period_id, reopened_by_user_id).await?;
    super::profit_loss::reverse_on_reopen(
        &mut tx,
        &relations,
        request.period_id,
        reopened_by_user_id,
    )
    .await?;
    super::revaluation::reverse_on_reopen(
        &mut tx,
        &relations,
        request.period_id,
        reopened_by_user_id,
    )
    .await?;
    super::closing::reopen_children(&mut tx, request.period_id, reopened_by_user_id).await?;
    // Reopening releases only this period's own locks, and those of the
    // internal periods the annual reopen reopened with it; other owners'
    // locks keep their rows frozen.
    let reopened: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM periods WHERE schema_id = $1 AND (id = $2 OR financial_year_id = $2) ORDER BY id",
    )
    .bind(schema_id)
    .bind(request.period_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(period_row_error)?;
    use crate::tables_data::row_locks::{self, LookupHold};
    let holds = reopened.iter().copied().map(LookupHold::Period).collect::<Vec<_>>();
    let mut released = row_locks::release_lookups(&mut tx, schema_id, &holds).await?;
    for period_id in reopened {
        released.extend(row_locks::release_module_locks(
            &mut tx, schema_id, "accounting", &period_lock_ref(period_id),
        ).await?);
    }
    let preview = crate::tables_data::operations::owner_move::review_unlock(
        &mut tx, released, Some(reopened_by_user_id), ("period", request.period_id), apply, &request.preview_token,
    ).await?;
    super::balance_carry_forward::clear_carry_forward_after_reopen(&mut tx, request.period_id, reopened_by_user_id)
        .await?;
    if apply {
        write_transaction::commit(tx, Some(reopened_by_user_id)).await?;
    } else {
        tx.rollback().await.map_err(crate::error::internal)?;
    }
    Ok(preview)
}

/// Approves the profile's financial statement. A profile is one accounting
/// period, so this happens once for the whole profile rather than once per
/// period inside it, and it is what makes those periods final.
pub async fn approve_profile(
    db_pool: &PgPool,
    request: ApproveProfileRequest,
    approved_by_user_id: Uuid,
) -> Result<ProfileApproval, Status> {
    write_transaction::retry(|| {
        approve_profile_attempt(db_pool, &request, approved_by_user_id)
    })
    .await?;
    profile_approval(db_pool, &request.profile_name).await
}

async fn approve_profile_attempt(
    db_pool: &PgPool,
    request: &ApproveProfileRequest,
    approved_by_user_id: Uuid,
) -> Result<(), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let relations = resolve_accounting_relations_in_transaction(&mut tx, &request.profile_name).await?;
    lock_schema_periods_exclusive(&mut tx, relations.schema_id()).await?;

    if load_profile_approval(&mut tx, relations.schema_id())
        .await?
        .is_some()
    {
        return write_transaction::commit(tx, Some(approved_by_user_id)).await;
    }

    let periods = sqlx::query!(
        r#"SELECT id, status AS "status: PeriodStatus"
           FROM periods
           WHERE schema_id = $1
           ORDER BY period_start, id
           FOR UPDATE"#,
        relations.schema_id(),
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to inspect profile periods: {error}"))
    })?;
    if periods.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-5d2707bebcf9",
            &[("v0", format!("{}", request.profile_name))],
        ));
    }
    if let Some(open_period_id) = periods
        .iter()
        .find(|period| period.status != PeriodStatus::Closed)
        .map(|period| period.id)
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-c28c39450d1b",
            &[("v0", format!("{}", open_period_id))],
        ));
    }

    let schema_id = relations.schema_id();
    let sealed_tables_count = seal_profile_tables(&mut tx, schema_id, approved_by_user_id).await?;

    sqlx::query!(
        r#"INSERT INTO book_approvals (schema_id, approved_by_user_id)
           VALUES ($1, $2)"#,
        relations.schema_id(),
        approved_by_user_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to approve profile: {error}")))?;

    let details = json!({
        "approved_by": approved_by_user_id,
        "closed_period_count": periods.len(),
        "sealed_tables_count": sealed_tables_count,
    });
    record_accounting_event(
        &mut tx,
        schema_id,
        RowAuditEventKind::ProfileApproved,
        approved_by_user_id,
        details.clone(),
    )
    .await?;
    if crate::capabilities::for_profile_on(&mut tx, &request.profile_name)
        .await?
        .contains(legal_archive::ID)
    {
        let (approved_at, _) = load_profile_approval(&mut tx, schema_id)
            .await?
            .ok_or_else(|| crate::error::internal("The profile approval is missing"))?;
        super::approval_archive::store_certificate_on(
            &mut tx,
            super::approval_archive::ApprovalCertificateInput {
                schema_id,
                profile_name: &request.profile_name,
                approved_by: approved_by_user_id,
                approved_at: approved_at.to_jiff(),
                approval_details: details,
            },
            approved_by_user_id,
        )
        .await?;
    }

    write_transaction::commit(tx, Some(approved_by_user_id)).await
}

async fn record_accounting_event(
    conn: &mut sqlx::PgConnection,
    schema_id: i64,
    event_kind: RowAuditEventKind,
    actor_id: Uuid,
    details: serde_json::Value,
) -> Result<(), Status> {
    record_row_audit_event(
        conn,
        RowAuditEventSpec {
            schema_id,
            table_definition_id: None,
            row_id: None,
            event_kind,
            actor_id: Some(actor_id),
            row_revision: None,
            version_number: None,
            reason: String::new(),
            details,
        },
    )
    .await?;
    Ok(())
}

/// Whether approval seals the table: its policy says so, and a table posting
/// into the books is always sealed, whatever its policy says.
pub(crate) async fn sealed_on_approval(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
) -> Result<bool, Status> {
    let policy = crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(
        &mut **tx,
        table_definition_id,
    )
    .await?;
    if policy.on_profile_approval
        == crate::table_definition::lifecycle_policy::ProfileApprovalPolicy::SealAllRows
    {
        return Ok(true);
    }
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_accounting_definitions WHERE schema_id = $1 AND table_definition_id = $2)",
    )
    .bind(schema_id)
    .bind(table_definition_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(period_row_error)
}

/// Approval makes the profile's records final: every table approval seals
/// has each live row sealed, table by table in id order.
async fn seal_profile_tables(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    approved_by_user_id: Uuid,
) -> Result<usize, Status> {
    // Locking table_definitions FOR UPDATE serializes approval against
    // concurrent POSTs (which hold table_definitions FOR SHARE).
    let tables: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE ORDER BY id FOR UPDATE",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(period_row_error)?;
    let mut sealed_tables_count = 0;
    for table_definition_id in tables {
        if !sealed_on_approval(tx, schema_id, table_definition_id).await? {
            continue;
        }
        crate::tables_data::row_locks::seal_all_live_rows_in_table(
            tx,
            schema_id,
            table_definition_id,
            "accounting",
            "profile_approval",
            Some(approved_by_user_id),
            &crate::i18n::text("server-profile-approved-sealed"),
        )
        .await?;
        sealed_tables_count += 1;
    }
    Ok(sealed_tables_count)
}

/// After approval a sealed table takes no new rows either.
pub(crate) async fn ensure_insert_allowed_after_approval(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_definition_id: i64,
) -> Result<(), Status> {
    if load_profile_approval(tx, schema_id).await?.is_some()
        && sealed_on_approval(tx, schema_id, table_definition_id).await?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-profile-approved-sealed-insert",
        ));
    }
    Ok(())
}

pub async fn get_profile_approval(
    db_pool: &PgPool,
    request: GetProfileApprovalRequest,
) -> Result<ProfileApproval, Status> {
    profile_approval(db_pool, &request.profile_name).await
}

async fn profile_approval(db_pool: &PgPool, profile_name: &str) -> Result<ProfileApproval, Status> {
    let relations = resolve_accounting_relations(db_pool, profile_name).await?;
    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to read profile approval: {error}"))
    })?;
    let approval = load_profile_approval(&mut tx, relations.schema_id()).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to read profile approval: {error}"))
    })?;
    Ok(match approval {
        None => ProfileApproval {
            profile_name: profile_name.to_string(),
            approved: false,
            approved_at: String::new(),
            approved_by_user_id: String::new(),
        },
        Some((approved_at, approved_by_user_id)) => ProfileApproval {
            profile_name: profile_name.to_string(),
            approved: true,
            approved_at: approved_at.to_jiff().to_string(),
            approved_by_user_id: approved_by_user_id.to_string(),
        },
    })
}

pub(super) async fn load_profile_approval(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Option<(jiff_sqlx::Timestamp, Uuid)>, Status> {
    sqlx::query!(
        r#"SELECT approved_at AS "approved_at: jiff_sqlx::Timestamp", approved_by_user_id
           FROM book_approvals
           WHERE schema_id = $1"#,
        schema_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map(|approval| approval.map(|approval| (approval.approved_at, approval.approved_by_user_id)))
    .map_err(|error| crate::error::internal(format!("Failed to load profile approval: {error}")))
}

/// Once the financial statement is approved the books behind it are final: an
/// error found later belongs to the period in which it was discovered.
pub(crate) async fn ensure_profile_unapproved(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    attempted_action: &str,
) -> Result<(), Status> {
    if load_profile_approval(tx, schema_id).await?.is_some() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-final-3448a8f8ba54",
            &[("label0", format!("{}", attempted_action))],
        ));
    }
    Ok(())
}

pub async fn get_accounting_period(
    db_pool: &PgPool,
    request: GetAccountingPeriodRequest,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    load_period(db_pool, request.period_id).await
}

pub async fn list_accounting_periods(
    db_pool: &PgPool,
    request: ListAccountingPeriodsRequest,
) -> Result<ListAccountingPeriodsResponse, Status> {
    let relations = resolve_accounting_relations(db_pool, &request.profile_name).await?;
    let rows = sqlx::query_as!(
        StoredPeriod,
        r#"SELECT period.id,
                  schema_meta.name AS profile_name,
                  period.period_start AS "period_start: jiff_sqlx::Date",
                  period.period_end AS "period_end: jiff_sqlx::Date",
                  period.status AS "status: PeriodStatus",
                  period.period_type,
                  COALESCE(period.previous_period_id, 0) AS "previous_period_id!",
                  period.closed_at AS "closed_at: jiff_sqlx::Timestamp",
                  period.closed_by AS closed_by_user_id
           FROM periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.schema_id = $1 AND period.financial_year_id IS NULL
           ORDER BY period.period_start, period.id"#,
        relations.schema_id(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to list accounting periods: {error}"))
    })?;

    let periods = rows
        .into_iter()
        .map(period_from_row)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ListAccountingPeriodsResponse { periods })
}

pub async fn list_period_balances(
    db_pool: &PgPool,
    request: ListPeriodBalancesRequest,
) -> Result<ListPeriodBalancesResponse, Status> {
    validate_period_id(request.period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let period_snapshot_state = sqlx::query!(
        r#"SELECT status AS "status: PeriodStatus", denomination_balances_frozen
           FROM periods
           WHERE id = $1"#,
        request.period_id,
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to inspect accounting period: {error}"))
    })?;
    let Some((status, denomination_balances_frozen)) = period_snapshot_state
        .map(|state| (state.status, state.denomination_balances_frozen))
    else {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c29b65925082",
            &[("v0", format!("{}", request.period_id))],
        ));
    };
    if status == PeriodStatus::Closed && !denomination_balances_frozen {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-072f0c21c706",
            &[("v0", format!("{}", request.period_id))],
        ));
    }

    let rows = sqlx::query!(
        r#"SELECT period_id, account_number AS "account_number: AccountNumber", currency,
                  opening_balance AS "opening_balance: StoredDecimal",
                  period_debit AS "period_debit: StoredDecimal",
                  period_credit AS "period_credit: StoredDecimal",
                  closing_balance AS "closing_balance: StoredDecimal"
           FROM period_balances
           WHERE period_id = $1
           ORDER BY account_number, currency"#,
        request.period_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to list period balances: {error}")))?;

    let mut balances = Vec::with_capacity(rows.len());
    for row in rows {
        let currency = row.currency;
        balances.push(PeriodBalance {
            period_id: row.period_id,
            account: row.account_number.to_string(),
            currency: currency.clone(),
            opening_balance: Some(money_to_proto(&read_money(row.opening_balance, &currency)?)),
            period_debit: Some(money_to_proto(&read_money(row.period_debit, &currency)?)),
            period_credit: Some(money_to_proto(&read_money(row.period_credit, &currency)?)),
            closing_balance: Some(money_to_proto(&read_money(row.closing_balance, &currency)?)),
        });
    }
    let denomination_rows = sqlx::query!(
        r#"SELECT period_id, account_number AS "account_number: AccountNumber", denomination_currency,
                  opening_quantity AS "opening_quantity: StoredDecimal",
                  period_debit_quantity AS "period_debit_quantity: StoredDecimal",
                  period_credit_quantity AS "period_credit_quantity: StoredDecimal",
                  closing_quantity AS "closing_quantity: StoredDecimal"
           FROM denomination_balances
           WHERE period_id = $1
           ORDER BY account_number, denomination_currency"#,
        request.period_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to list period denomination balances: {error}"
        ))
    })?;
    let mut denomination_balances = Vec::with_capacity(denomination_rows.len());
    for row in denomination_rows {
        let currency = row.denomination_currency;
        denomination_balances.push(PeriodDenominationBalance {
            period_id: row.period_id,
            account: row.account_number.to_string(),
            denomination_currency: currency.clone(),
            opening_quantity: Some(money_to_proto(&read_money(row.opening_quantity, &currency)?)),
            period_debit_quantity: Some(money_to_proto(&read_money(
                row.period_debit_quantity,
                &currency,
            )?)),
            period_credit_quantity: Some(money_to_proto(&read_money(
                row.period_credit_quantity,
                &currency,
            )?)),
            closing_quantity: Some(money_to_proto(&read_money(row.closing_quantity, &currency)?)),
        });
    }
    Ok(ListPeriodBalancesResponse {
        balances,
        denomination_balances,
        revaluation_preview: if request.preview_revaluation || status == PeriodStatus::Closed {
            super::revaluation::preview(db_pool, request.period_id).await?
        } else {
            String::new()
        },
    })
}

pub(crate) async fn ensure_accounting_date_mutable(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    accounting_date: Date,
) -> Result<(), Status> {
    ensure_profile_date_mutable(tx, schema_id, DateChange::Posting(accounting_date)).await
}

enum DateChange<'a> {
    Posting(Date),
    Table(&'a std::collections::BTreeSet<Option<Date>>),
}

pub(crate) async fn ensure_table_dates_mutable(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    dates: &std::collections::BTreeSet<Option<Date>>,
) -> Result<(), Status> {
    ensure_profile_date_mutable(tx, schema_id, DateChange::Table(dates)).await
}

fn validate_profile_date(
    date: Date,
    start: Date,
    end: Date,
    status: PeriodStatus,
) -> Result<(), Status> {
    if status != PeriodStatus::Open {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-9161f3b6c27b",
        ));
    }
    if date < start || date > end {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-fae2b55d1631",
            &[
                ("v0", format!("{}", date)),
                ("v1", format!("{}", start)),
                ("v2", format!("{}", end)),
            ],
        ));
    }
    Ok(())
}

async fn ensure_profile_date_mutable(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    change: DateChange<'_>,
) -> Result<(), Status> {
    lock_schema_periods_shared(tx, schema_id).await?;
    if matches!(change, DateChange::Posting(_)) {
        ensure_profile_unapproved(tx, schema_id, "changed").await?;
    }
    // The annual range comes first. Internal periods close consecutively.
    let periods = sqlx::query_as::<_, (i64, Option<i64>, jiff_sqlx::Date, jiff_sqlx::Date, PeriodStatus)>(
        "SELECT id, financial_year_id, period_start, period_end, status FROM periods
         WHERE schema_id = $1 AND (financial_year_id IS NULL OR status = 'closed')
         ORDER BY financial_year_id NULLS FIRST, period_end DESC",
    ).bind(schema_id).fetch_all(&mut **tx).await.map_err(period_row_error)?;
    match change {
        DateChange::Posting(date) => {
            let Some((_, None, start, end, status)) = periods.first() else {
                return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-0ee60c137bb4"));
            };
            if periods.get(1).is_some_and(|period| period.1.is_none()) {
                return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-f1a8507f7996"));
            }
            validate_profile_date(date, start.to_jiff(), end.to_jiff(), *status)?;
            if let Some((id, _, _, end, _)) = periods.get(1) && date <= end.to_jiff() {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-043da8d44a28",
                    &[("v0", date.to_string()), ("v1", id.to_string())],
                ));
            }
        }
        DateChange::Table(dates) => {
            for (_, financial_year_id, start, end, status) in periods {
                if status != PeriodStatus::Closed {
                    continue;
                }
                let (start, end) = (start.to_jiff(), end.to_jiff());
                let message = if financial_year_id.is_none() {
                    // Closing the profile's year protects even movements dated outside it.
                    "server-period-row-year-closed"
                } else if dates.range(..=Some(end)).next().is_some() {
                    // An empty date sorts first. A date before the closed periods would still change their balance.
                    "server-period-row-closed"
                } else {
                    continue;
                };
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    message,
                    &[("start", start.to_string()), ("end", end.to_string())],
                ));
            }
        }
    }
    Ok(())
}

pub(crate) async fn resolve_accounting_period(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    date: Date,
) -> Result<i64, Status> {
    ensure_accounting_date_mutable(tx, schema_id, date).await?;
    lookup_accounting_period(tx, schema_id, date).await
}

pub(crate) async fn year_closed(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<bool, Status> {
    if !crate::capabilities::for_schema_on(tx, schema).await?.contains("accounting") {
        return Ok(false);
    }
    let year = sqlx::query_scalar::<_, PeriodStatus>(
        "SELECT status FROM periods WHERE schema_id = $1 AND financial_year_id IS NULL",
    )
    .bind(schema)
    .fetch_optional(&mut **tx)
    .await
    .map_err(period_row_error)?;
    Ok(year == Some(PeriodStatus::Closed) || load_profile_approval(tx, schema).await?.is_some())
}

/// A date outside this profile's open year may belong to another profile.
/// Return its schema (if configured) and whether it is later. No advice is
/// possible without an annual period. Months only affect journal posting.
pub(crate) async fn other_financial_year(
    db: &mut sqlx::PgConnection,
    schema_id: i64,
    date: Date,
) -> Result<Option<(Option<i64>, bool)>, Status> {
    if !crate::capabilities::for_schema_on(db, schema_id).await?.contains("accounting") {
        return Ok(None);
    }
    let years = sqlx::query!(
        r#"WITH RECURSIVE years AS (
               SELECT id, previous_period_id, schema_id, period_start, period_end, status
               FROM periods WHERE schema_id = $1 AND financial_year_id IS NULL
               UNION
               SELECT p.id, p.previous_period_id, p.schema_id, p.period_start, p.period_end, p.status
               FROM years y JOIN periods p ON p.id = y.previous_period_id OR p.previous_period_id = y.id
               WHERE p.financial_year_id IS NULL
           )
           SELECT schema_id AS "schema_id!", period_start AS "start!: jiff_sqlx::Date",
                  period_end AS "end!: jiff_sqlx::Date", status AS "status!: PeriodStatus"
           FROM years ORDER BY period_start"#,
        schema_id,
    )
    .fetch_all(db).await.map_err(period_row_error)?;
    let Some(current) = years.iter().position(|year| year.schema_id == schema_id) else {
        return Ok(None);
    };
    let dated = years.iter()
        .position(|year| year.start.to_jiff() <= date && date <= year.end.to_jiff());
    let open = dated.and_then(|first| {
        years.iter().enumerate().skip(first)
            .find(|(_, year)| year.status == PeriodStatus::Open)
    });
    Ok(match open {
        Some((index, _)) if index == current => None,
        Some((index, year)) => Some((Some(year.schema_id), index > current)),
        None => Some((None, false)),
    })
}

pub(crate) async fn lookup_accounting_period(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    date: Date,
) -> Result<i64, Status> {
    sqlx::query_scalar!(
        "SELECT id FROM periods
         WHERE schema_id = $1 AND $2 BETWEEN period_start AND period_end
           AND (financial_year_id IS NOT NULL OR NOT EXISTS (SELECT 1 FROM periods child WHERE child.schema_id = $1 AND child.financial_year_id IS NOT NULL))
         ORDER BY (financial_year_id IS NOT NULL) DESC LIMIT 1",
        schema_id, date.to_sqlx() as _,
    )
    .fetch_optional(&mut **tx).await.map_err(period_row_error)?
    .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-52d788d0be94", &[("v0", format!("{}", date))]))
}

pub(crate) async fn ensure_journal_period_mutable(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<i64, Status> {
    crate::modules::carry_accounts::ensure_not_generated(tx, relations.schema_id(), journal_id).await?;
    super::revaluation::ensure_not_generated(tx, relations.schema_id(), journal_id).await?;
    super::profit_loss::ensure_not_generated(tx, relations.schema_id(), journal_id).await?;
    super::balance_carry_forward::ensure_not_generated(tx, relations.schema_id(), journal_id).await?;
    lock_schema_periods_shared(tx, relations.schema_id()).await?;
    ensure_profile_unapproved(tx, relations.schema_id(), "changed").await?;
    let period = sqlx::query!(
        r#"SELECT period.id, period.period_start AS "period_start: jiff_sqlx::Date",
                  period.period_end AS "period_end: jiff_sqlx::Date", period.status AS "status: PeriodStatus"
           FROM journal_books journal
           JOIN periods period ON period.id = journal.accounting_period_id AND period.schema_id = journal.schema_id
           WHERE journal.id = $1 AND journal.schema_id = $2"#,
        journal_id,
        relations.schema_id(),
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(period_row_error)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-afc9a7b5fb7e",
            &[("v0", format!("{}", journal_id))],
        )
    })?;
    if period.status != PeriodStatus::Open {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-bba6fefbd246",
        ));
    }
    ensure_accounting_date_mutable(tx, relations.schema_id(), period.period_start.to_jiff()).await?;
    ensure_accounting_date_mutable(tx, relations.schema_id(), period.period_end.to_jiff()).await?;
    Ok(period.id)
}

pub(super) fn resolve_period_type(period_type: i32) -> Result<AccountingPeriodType, Status> {
    match AccountingPeriodType::try_from(period_type) {
        Ok(AccountingPeriodType::Unspecified) | Err(_) => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d7452a4d17a0",
        )),
        Ok(known) => Ok(known),
    }
}

pub(super) fn period_type_code(period_type: AccountingPeriodType) -> &'static str {
    match period_type {
        AccountingPeriodType::Year => "year",
        AccountingPeriodType::Partial => "partial",
        _ => "month",
    }
}

/// MONTH and YEAR span whole months, so they are fully described by their first
/// day: stating the end as well would let two chained periods leave a stray day
/// between them or double-count one. PARTIAL exists for spans real life cut
/// short — formation or termination part-way through a month — and is the only
/// type whose end the caller supplies.
pub(super) fn period_span_end(
    period_start: Date,
    period_type: AccountingPeriodType,
    requested_end: &str,
) -> Result<Date, Status> {
    if period_type == AccountingPeriodType::Partial {
        let period_end = parse_accounting_date(requested_end, "period_end")?;
        if period_end < period_start {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-b58f0fc783d8",
            ));
        }
        return Ok(period_end);
    }

    if !requested_end.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-final-2c34a3b95e91",
        ));
    }
    if period_start.day() != 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6bcf5d7c655f",
        ));
    }
    let months: i64 = match period_type {
        AccountingPeriodType::Year => 12,
        _ => 1,
    };
    period_start
        .checked_add(months.months())
        .and_then(|next_start| next_start.checked_sub(1.day()))
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-e5c34750cbc3"))
}

pub(crate) fn parse_accounting_date(value: &str, field_name: &str) -> Result<Date, Status> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-7c872a4713ab",
            &[("v0", format!("{}", field_name))],
        ));
    }
    crate::column_types::temporal::parse_civil_date(trimmed, "Date").map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-0d1d6bd1cb99",
            &[("v0", format!("{}", field_name))],
        )
    })
}

pub(crate) fn resolve_create_accounting_date(value: &str) -> Result<Date, Status> {
    parse_accounting_date(value, "accounting_date")
}

fn validate_period_id(period_id: i64) -> Result<(), Status> {
    if period_id > 0 {
        Ok(())
    } else {
        Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ad97f158d62c",
        ))
    }
}

async fn period_schema_id(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<i64, Status> {
    sqlx::query_scalar!("SELECT schema_id FROM periods WHERE id = $1", period_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to locate accounting period: {error}"))
        })?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-c29b65925082",
                &[("v0", format!("{}", period_id))],
            )
        })
}

pub(crate) async fn lock_schema_periods_shared(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let lock_name = format!("accounting-period:{schema_id}");
    sqlx::query!("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to coordinate period posting: {error}"))
        })?;
    // The transaction may have read before it got the lock. A period closed or
    // reopened in between is then a conflict, and the save starts again.
    sqlx::query("SELECT id FROM periods WHERE schema_id = $1 ORDER BY id FOR SHARE")
        .bind(schema_id)
        .execute(&mut **tx)
        .await
        .map_err(period_row_error)?;
    Ok(())
}

pub(crate) async fn lock_schema_periods_exclusive(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let lock_name = format!("accounting-period:{schema_id}");
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to coordinate period state: {error}"))
        })?;
    Ok(())
}

pub(crate) async fn load_period<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    period_id: i64,
) -> Result<AccountingPeriod, Status> {
    let row = sqlx::query_as!(
        StoredPeriod,
        r#"SELECT period.id,
                  schema_meta.name AS profile_name,
                  period.period_start AS "period_start: jiff_sqlx::Date",
                  period.period_end AS "period_end: jiff_sqlx::Date",
                  period.status AS "status: PeriodStatus",
                  period.period_type,
                  COALESCE(period.previous_period_id, 0) AS "previous_period_id!",
                  period.closed_at AS "closed_at: jiff_sqlx::Timestamp",
                  period.closed_by AS closed_by_user_id
           FROM periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
        period_id,
    )
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c29b65925082",
            &[("v0", format!("{}", period_id))],
        )
    })?;
    period_from_row(row)
}

struct StoredPeriod {
    id: i64,
    profile_name: String,
    period_start: jiff_sqlx::Date,
    period_end: jiff_sqlx::Date,
    status: PeriodStatus,
    period_type: String,
    previous_period_id: i64,
    closed_at: Option<jiff_sqlx::Timestamp>,
    closed_by_user_id: Option<Uuid>,
}

fn period_from_row(row: StoredPeriod) -> Result<AccountingPeriod, Status> {
    let period_type = parse_stored_period_type(&row.period_type)?;
    let status = AccountingPeriodStatus::from(row.status);
    Ok(AccountingPeriod {
        id: row.id,
        profile_name: row.profile_name,
        period_start: row.period_start.to_jiff().to_string(),
        period_end: row.period_end.to_jiff().to_string(),
        status: status.into(),
        previous_period_id: row.previous_period_id,
        closed_at: row
            .closed_at
            .map(|timestamp| timestamp.to_jiff().to_string())
            .unwrap_or_default(),
        closed_by_user_id: row
            .closed_by_user_id
            .map(|user_id| user_id.to_string())
            .unwrap_or_default(),
        period_type: period_type.into(),
    })
}

pub(crate) fn parse_stored_period_type(value: &str) -> Result<AccountingPeriodType, Status> {
    match value {
        "month" => Ok(AccountingPeriodType::Month),
        "year" => Ok(AccountingPeriodType::Year),
        "partial" => Ok(AccountingPeriodType::Partial),
        _ => Err(crate::error::internal(format!(
            "Unknown accounting period type '{value}'"
        ))),
    }
}

async fn resolve_accounting_relations_for_schema(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<AccountingRelations, Status> {
    let profile_name = crate::catalog::repo::profiles::name_by_id(&mut **tx, schema_id)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to resolve period profile: {error}"))
        })?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-fdffe6820d23",
                &[("v0", format!("{}", schema_id))],
            )
        })?;
    resolve_accounting_relations_in_transaction(tx, &profile_name).await
}

fn configure_period_error(error: sqlx::Error) -> Status {
    if error
        .as_database_error()
        .and_then(|database_error| database_error.constraint())
        == Some("accounting_periods_no_overlap")
    {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-909e7aeb7d97")
    } else if matches!(
        error
            .as_database_error()
            .and_then(|database_error| database_error.constraint()),
        Some("accounting_periods_one_root_per_scope")
            | Some("accounting_periods_one_successor_per_scope")
    ) {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-b777237aba12")
    } else if error
        .as_database_error()
        .and_then(|database_error| database_error.constraint())
        == Some("accounting_periods_previous_period_id_fkey")
    {
        crate::i18n::status(tonic::Code::NotFound, "server-11b4ad829a72")
    } else {
        crate::error::internal(format!("Failed to configure accounting period: {error}"))
    }
}

fn period_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read accounting period: {error}"))
}

fn read_money(amount: StoredDecimal, currency: &str) -> Result<crate::column_types::money::IsoMoney, Status> {
    money_from_decimal(amount.0, currency).map_err(crate::error::internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_dates_accept_late_entry_but_never_an_out_of_range_posting() {
        let start = date(2001, 1, 1);
        let end = date(2001, 1, 31);
        for day in [start, date(2001, 1, 20), end] {
            assert!(validate_profile_date(day, start, end, PeriodStatus::Open).is_ok());
        }
        for day in [date(2000, 12, 31), date(2001, 2, 1), date(2001, 5, 20)] {
            assert_eq!(
                validate_profile_date(day, start, end, PeriodStatus::Open)
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        assert!(resolve_create_accounting_date("").is_err());
        assert!(resolve_create_accounting_date("   ").is_err());
    }

    #[test]
    fn closed_periods_reject_every_posting_date() {
        let start = date(2001, 1, 1);
        let end = date(2001, 1, 31);
        for day in [date(2000, 12, 31), start, date(2001, 5, 20)] {
            assert_eq!(
                validate_profile_date(day, start, end, PeriodStatus::Closed)
                    .unwrap_err()
                    .code(),
                tonic::Code::FailedPrecondition
            );
        }
    }

    #[sqlx::test(migrations = false)]
    async fn a_profile_has_one_annual_workspace_and_multiple_internal_periods(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let first: i64 = sqlx::query_scalar("INSERT INTO schemas (name, accounting_currency) VALUES ('january_books', 'EUR') RETURNING id")
            .fetch_one(&pool).await.unwrap();
        let second: i64 = sqlx::query_scalar("INSERT INTO schemas (name, accounting_currency) VALUES ('february_books', 'EUR') RETURNING id")
            .fetch_one(&pool).await.unwrap();
        let january: i64 = sqlx::query_scalar("INSERT INTO periods (schema_id, period_start, period_end, period_type) VALUES ($1, '2001-01-01', '2001-01-31', 'month') RETURNING id")
            .bind(first).fetch_one(&pool).await.unwrap();
        let error = sqlx::query("INSERT INTO periods (schema_id, period_start, period_end, period_type, previous_period_id) VALUES ($1, '2001-02-01', '2001-02-28', 'month', $2)")
            .bind(first).bind(january).execute(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().constraint(),
            Some("accounting_periods_one_financial_year_per_profile")
        );
        sqlx::query("INSERT INTO periods (schema_id, period_start, period_end, period_type, previous_period_id) VALUES ($1, '2001-02-01', '2001-02-28', 'month', $2)")
            .bind(second).bind(january).execute(&pool).await.unwrap();
        let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM periods WHERE schema_id IN ($1, $2) AND status = 'open'")
            .bind(first).bind(second).fetch_one(&pool).await.unwrap();
        assert_eq!(open, 2);
        let internal: i64 = sqlx::query_scalar("INSERT INTO periods (schema_id, financial_year_id, period_start, period_end, period_type) VALUES ($1, $2, '2001-01-01', '2001-01-15', 'partial') RETURNING id")
            .bind(first).bind(january).fetch_one(&pool).await.unwrap();
        sqlx::query("INSERT INTO periods (schema_id, financial_year_id, period_start, period_end, period_type, previous_period_id) VALUES ($1, $2, '2001-01-16', '2001-01-31', 'partial', $3)")
            .bind(first).bind(january).bind(internal).execute(&pool).await.unwrap();
    }

    #[test]
    fn accounting_dates_require_iso_format() {
        assert_eq!(
            parse_accounting_date("2027-01-31", "period_start").unwrap(),
            date(2027, 1, 31)
        );
        assert!(parse_accounting_date("", "period_start").is_err());
        assert!(parse_accounting_date("31-01-2027", "period_start").is_err());
    }

    fn date(year: i16, month: i8, day: i8) -> Date {
        jiff::civil::date(year, month, day)
    }

    #[test]
    fn a_monthly_period_ends_on_the_last_day_of_its_own_month() {
        assert_eq!(
            period_span_end(date(2027, 1, 1), AccountingPeriodType::Month, "").unwrap(),
            date(2027, 1, 31)
        );
        assert_eq!(
            period_span_end(date(2028, 2, 1), AccountingPeriodType::Month, "").unwrap(),
            date(2028, 2, 29)
        );
    }

    #[test]
    fn a_yearly_period_spans_twelve_months_from_any_start_month() {
        assert_eq!(
            period_span_end(date(2027, 1, 1), AccountingPeriodType::Year, "").unwrap(),
            date(2027, 12, 31)
        );
        // Business year (hospodársky rok) starting in April.
        assert_eq!(
            period_span_end(date(2027, 4, 1), AccountingPeriodType::Year, "").unwrap(),
            date(2028, 3, 31)
        );
    }

    #[test]
    fn whole_month_periods_cannot_start_mid_month() {
        assert!(period_span_end(date(2027, 1, 15), AccountingPeriodType::Month, "").is_err());
        assert!(period_span_end(date(2027, 1, 31), AccountingPeriodType::Year, "").is_err());
    }

    #[test]
    fn only_a_partial_period_carries_an_explicit_end() {
        assert!(
            period_span_end(date(2027, 1, 1), AccountingPeriodType::Month, "2027-01-20").is_err()
        );
        // A company formed on the 14th books its first stub period to month end.
        assert_eq!(
            period_span_end(
                date(2027, 3, 14),
                AccountingPeriodType::Partial,
                "2027-03-31"
            )
            .unwrap(),
            date(2027, 3, 31)
        );
        // Liquidation part-way through a month.
        assert_eq!(
            period_span_end(
                date(2029, 8, 1),
                AccountingPeriodType::Partial,
                "2029-08-12"
            )
            .unwrap(),
            date(2029, 8, 12)
        );
    }

    #[test]
    fn a_partial_period_needs_an_end_that_is_not_before_its_start() {
        assert!(period_span_end(date(2027, 3, 14), AccountingPeriodType::Partial, "").is_err());
        assert!(
            period_span_end(
                date(2027, 3, 14),
                AccountingPeriodType::Partial,
                "2027-03-13"
            )
            .is_err()
        );
    }

    #[test]
    fn the_period_type_has_to_be_stated() {
        assert!(resolve_period_type(AccountingPeriodType::Unspecified as i32).is_err());
        assert!(resolve_period_type(7).is_err());
        assert_eq!(
            resolve_period_type(AccountingPeriodType::Year as i32).unwrap(),
            AccountingPeriodType::Year
        );
    }
}
