//! Accounting-period lifecycle and snapshots.

use super::PeriodStatus;
use common::proto::komp_ac::accounting::{
    AccountingPeriod, AccountingPeriodStatus, AccountingPeriodType, ApproveProfileRequest,
    CloseAccountingPeriodRequest, ConfigureAccountingPeriodRequest, GetAccountingPeriodRequest,
    GetProfileApprovalRequest, ListAccountingPeriodsRequest, ListAccountingPeriodsResponse,
    ListPeriodBalancesRequest, ListPeriodBalancesResponse, PeriodBalance,
    PeriodDenominationBalance, ProfileApproval, ReopenAccountingPeriodRequest,
};
use jiff::{Timestamp, ToSpan, civil::Date, tz::TimeZone};
use jiff_sqlx::ToSqlx;
use crate::column_types::stored_money::read_money;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::AccountPath;
use crate::modules::accounting::relations::{
    AccountingRelations, accounting_currency, resolve_accounting_relations,
    resolve_accounting_relations_in_transaction,
};

pub async fn configure_accounting_period(
    db_pool: &PgPool,
    request: ConfigureAccountingPeriodRequest,
) -> Result<AccountingPeriod, Status> {
    let period_start = parse_accounting_date(&request.period_start, "period_start")?;
    let period_type = resolve_period_type(request.period_type)?;
    let period_end = period_span_end(period_start, period_type, &request.period_end)?;

    let relations = resolve_accounting_relations(db_pool, &request.profile_name).await?;
    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start period configuration: {error}"))
    })?;

    lock_schema_periods_exclusive(&mut tx, relations.schema_id()).await?;
    ensure_profile_unapproved(&mut tx, relations.schema_id(), "extended with a new period").await?;

    if let Some(previous_period_id) = request.previous_period_id {
        if previous_period_id <= 0 {
            return Err(Status::invalid_argument(
                "previous_period_id must be positive when supplied",
            ));
        }
        let previous = sqlx::query_as::<_, (i64, jiff_sqlx::Date, bool)>(
            r#"SELECT schema_id,
                      period_end,
                      EXISTS (
                          SELECT 1
                          FROM accounting_periods successor
                          WHERE successor.previous_period_id = accounting_periods.id
                      ) AS has_successor
               FROM accounting_periods
               WHERE id = $1
               FOR UPDATE"#,
        )
        .bind(previous_period_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load previous period: {error}")))?;
        let Some((previous_schema_id, previous_end, has_successor)) = previous else {
            return Err(Status::not_found(format!(
                "Previous period {previous_period_id} was not found"
            )));
        };
        if has_successor {
            return Err(Status::failed_precondition(format!(
                "Previous period {previous_period_id} already has a successor"
            )));
        }
        if previous_end.to_jiff().tomorrow().ok() != Some(period_start) {
            return Err(Status::failed_precondition(format!(
                "Period must start on the day after previous period {previous_period_id} ends"
            )));
        }
        if previous_schema_id != relations.schema_id() {
            let existing_period = sqlx::query_scalar::<_, i64>(
                r#"SELECT id
                   FROM accounting_periods
                   WHERE schema_id = $1
                   LIMIT 1"#,
            )
            .bind(relations.schema_id())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to inspect target period chain: {error}"))
            })?;
            if let Some(existing_period) = existing_period {
                return Err(Status::failed_precondition(format!(
                    "Profile already belongs to accounting period chain {existing_period}"
                )));
            }
        }
    } else {
        let existing_root = sqlx::query_scalar::<_, i64>(
            r#"SELECT id
               FROM accounting_periods
               WHERE schema_id = $1
               LIMIT 1"#,
        )
        .bind(relations.schema_id())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to inspect root period: {error}")))?;
        if let Some(existing_root) = existing_root {
            return Err(Status::failed_precondition(format!(
                "Profile already has root accounting period {existing_root}"
            )));
        }
    }

    let period_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO accounting_periods (
               schema_id, period_start, period_end, previous_period_id, period_type
           ) VALUES ($1, $2, $3, $4, $5)
           RETURNING id"#,
    )
    .bind(relations.schema_id())
    .bind(period_start.to_sqlx())
    .bind(period_end.to_sqlx())
    .bind(request.previous_period_id)
    .bind(period_type_code(period_type))
    .fetch_one(&mut *tx)
    .await
    .map_err(configure_period_error)?;

    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit period configuration: {error}"))
    })?;
    load_period(db_pool, period_id).await
}

pub async fn close_accounting_period(
    db_pool: &PgPool,
    request: CloseAccountingPeriodRequest,
    closed_by_user_id: Uuid,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;

    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start period close transaction: {error}"))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to make period close transaction serializable: {error}"
            ))
        })?;
    let schema_id = period_schema_id(&mut tx, request.period_id).await?;
    lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    super::balance_carry_forward::lock_opening_balance_mappings(&mut tx, request.period_id).await?;
    let period = sqlx::query(
        r#"SELECT id, schema_id, period_start, period_end, status, previous_period_id
           FROM accounting_periods
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(request.period_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {} was not found", request.period_id)))?;

    let status: PeriodStatus = period.try_get("status").map_err(period_row_error)?;
    if status == PeriodStatus::Closed {
        tx.commit()
            .await
            .map_err(|error| crate::error::internal(format!("Failed to commit period close: {error}")))?;
        return load_period(db_pool, request.period_id).await;
    }

    let schema_id: i64 = period.try_get("schema_id").map_err(period_row_error)?;
    let period_start: Date = period
        .try_get::<jiff_sqlx::Date, _>("period_start")
        .map_err(period_row_error)?
        .to_jiff();
    let period_end: Date = period
        .try_get::<jiff_sqlx::Date, _>("period_end")
        .map_err(period_row_error)?
        .to_jiff();
    let previous_period_id: Option<i64> = period
        .try_get("previous_period_id")
        .map_err(period_row_error)?;
    if let Some(previous_period_id) = previous_period_id {
        let previous = sqlx::query_as::<_, (jiff_sqlx::Date, PeriodStatus)>(
            r#"SELECT period_end, status
               FROM accounting_periods
               WHERE id = $1
               FOR SHARE"#,
        )
        .bind(previous_period_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load previous period: {error}")))?
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Previous period {previous_period_id} was not found"
            ))
        })?;
        if previous.1 == PeriodStatus::Open {
            return Err(Status::failed_precondition(format!(
                "Previous period {previous_period_id} must be closed first"
            )));
        }
        if previous.0.to_jiff().tomorrow().ok() != Some(period_start) {
            return Err(Status::failed_precondition(format!(
                "Period does not immediately follow previous period {previous_period_id}"
            )));
        }
    }
    let relations = resolve_accounting_relations_for_schema(&mut tx, schema_id).await?;
    let accounting_currency = accounting_currency(&mut tx, &relations).await?;

    let open_journals = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*)::BIGINT
           FROM {}
           WHERE accounting_date <= $1
             AND closed_at IS NULL"#,
        relations.general_ledger()
    )))
    .bind(period_end.to_sqlx())
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect open journals: {error}")))?;
    if open_journals > 0 {
        return Err(Status::failed_precondition(format!(
            "Period {} still has {open_journals} open journal(s) through its end date",
            request.period_id
        )));
    }

    sqlx::query(
        r#"DELETE FROM accounting_period_balances
           WHERE period_id = $1"#,
    )
    .bind(request.period_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to clear previous period balances: {error}"))
    })?;
    sqlx::query(
        r#"DELETE FROM accounting_period_denomination_balances
           WHERE period_id = $1"#,
    )
    .bind(request.period_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to clear previous period denomination balances: {error}"
        ))
    })?;

    let valuations = super::revaluation::calculate(
        &mut tx, &relations, request.period_id, period_start, period_end,
        previous_period_id, &accounting_currency, Some(closed_by_user_id),
    ).await?;
    let preview = serde_json::to_string(&valuations).map_err(|error| crate::error::internal(error.to_string()))?;
    if (!valuations.is_empty() || !request.revaluation_preview.is_empty()) && request.revaluation_preview != preview {
        return Err(Status::failed_precondition("Currency revaluation preview is missing or outdated; review the current period balances before closing"));
    }
    super::revaluation::post_close(
        &mut tx, &relations, request.period_id, period_end, &accounting_currency,
        closed_by_user_id, &valuations,
    ).await?;

    super::balances::create_period_balance_snapshot(
        &mut tx,
        &relations,
        request.period_id,
        schema_id,
        period_start,
        period_end,
        previous_period_id,
        &accounting_currency,
    )
    .await?;

    sqlx::query(
        r#"UPDATE accounting_periods
           SET status = 'closed',
               closed_at = CURRENT_TIMESTAMP,
               closed_by = $2,
               denomination_balances_frozen = TRUE,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(request.period_id)
    .bind(closed_by_user_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to close accounting period: {error}")))?;

    tx.commit()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to commit period close: {error}")))?;
    load_period(db_pool, request.period_id).await
}

pub async fn reopen_accounting_period(
    db_pool: &PgPool,
    request: ReopenAccountingPeriodRequest,
    reopened_by_user_id: Uuid,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
    crate::modules::accounting::require_enabled_anywhere(db_pool).await?;
    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start period reopen transaction: {error}"
        ))
    })?;
    let schema_id = period_schema_id(&mut tx, request.period_id).await?;
    lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    let period = sqlx::query_as::<_, (PeriodStatus,)>(
        r#"SELECT status
           FROM accounting_periods
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(request.period_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {} was not found", request.period_id)))?;

    if period.0 == PeriodStatus::Open {
        tx.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to commit period reopen: {error}"))
        })?;
        return load_period(db_pool, request.period_id).await;
    }
    ensure_profile_unapproved(&mut tx, schema_id, "reopened").await?;

    let later_non_open = sqlx::query_as::<_, (i64, PeriodStatus)>(
        r#"WITH RECURSIVE successors AS (
               SELECT id, status
               FROM accounting_periods
               WHERE previous_period_id = $1
               UNION ALL
               SELECT period.id, period.status
               FROM accounting_periods period
               JOIN successors previous ON period.previous_period_id = previous.id
           )
           SELECT id, status
           FROM successors
           WHERE status <> 'open'
           ORDER BY id
           LIMIT 1"#,
    )
    .bind(request.period_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect later periods: {error}")))?;
    if let Some((later_period_id, later_status)) = later_non_open {
        return Err(Status::failed_precondition(format!(
            "Later period {later_period_id} is {later_status} and must be reopened first"
        )));
    }

    sqlx::query(
        r#"DELETE FROM accounting_period_balances
           WHERE period_id = $1"#,
    )
    .bind(request.period_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to invalidate period balances: {error}")))?;
    sqlx::query(
        r#"DELETE FROM accounting_period_denomination_balances
           WHERE period_id = $1"#,
    )
    .bind(request.period_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to invalidate period denomination balances: {error}"
        ))
    })?;
    sqlx::query(
        r#"UPDATE accounting_periods
           SET status = 'open',
               closed_at = NULL,
               closed_by = NULL,
               denomination_balances_frozen = FALSE,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(request.period_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to reopen accounting period: {error}")))?;
    let relations = resolve_accounting_relations_for_schema(&mut tx, schema_id).await?;
    super::revaluation::reverse_on_reopen(&mut tx, &relations, request.period_id, reopened_by_user_id).await?;
    tx.commit()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to commit period reopen: {error}")))?;
    load_period(db_pool, request.period_id).await
}

/// Approves the profile's financial statement. A profile is one accounting
/// period, so this happens once for the whole profile rather than once per
/// period inside it, and it is what makes those periods final.
pub async fn approve_profile(
    db_pool: &PgPool,
    request: ApproveProfileRequest,
    approved_by_user_id: Uuid,
) -> Result<ProfileApproval, Status> {
    let relations = resolve_accounting_relations(db_pool, &request.profile_name).await?;
    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start profile approval transaction: {error}"
        ))
    })?;
    lock_schema_periods_exclusive(&mut tx, relations.schema_id()).await?;

    if load_profile_approval(&mut tx, relations.schema_id())
        .await?
        .is_some()
    {
        tx.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to commit profile approval: {error}"))
        })?;
        return profile_approval(db_pool, &request.profile_name).await;
    }

    let periods = sqlx::query_as::<_, (i64, PeriodStatus)>(
        r#"SELECT id, status
           FROM accounting_periods
           WHERE schema_id = $1
           ORDER BY period_start, id
           FOR UPDATE"#,
    )
    .bind(relations.schema_id())
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect profile periods: {error}")))?;
    if periods.is_empty() {
        return Err(Status::failed_precondition(format!(
            "Profile '{}' has no accounting periods to approve",
            request.profile_name
        )));
    }
    if let Some((open_period_id, _)) = periods.iter().find(|(_, status)| *status != PeriodStatus::Closed) {
        return Err(Status::failed_precondition(format!(
            "Period {open_period_id} is still open and must be closed before the profile is approved"
        )));
    }

    sqlx::query(
        r#"INSERT INTO accounting_profile_approvals (schema_id, approved_by_user_id)
           VALUES ($1, $2)"#,
    )
    .bind(relations.schema_id())
    .bind(approved_by_user_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to approve profile: {error}")))?;

    tx.commit()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to commit profile approval: {error}")))?;
    profile_approval(db_pool, &request.profile_name).await
}

pub async fn get_profile_approval(
    db_pool: &PgPool,
    request: GetProfileApprovalRequest,
) -> Result<ProfileApproval, Status> {
    profile_approval(db_pool, &request.profile_name).await
}

async fn profile_approval(db_pool: &PgPool, profile_name: &str) -> Result<ProfileApproval, Status> {
    let relations = resolve_accounting_relations(db_pool, profile_name).await?;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to read profile approval: {error}")))?;
    let approval = load_profile_approval(&mut tx, relations.schema_id()).await?;
    tx.commit()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to read profile approval: {error}")))?;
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

async fn load_profile_approval(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Option<(jiff_sqlx::Timestamp, Uuid)>, Status> {
    sqlx::query_as::<_, (jiff_sqlx::Timestamp, Uuid)>(
        r#"SELECT approved_at, approved_by_user_id
           FROM accounting_profile_approvals
           WHERE schema_id = $1"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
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
        return Err(Status::failed_precondition(format!(
            "The profile's financial statement is approved, so its books cannot be \
             {attempted_action}"
        )));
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
    let rows = sqlx::query(
        r#"SELECT period.id,
                  schema_meta.name AS profile_name,
                  period.period_start,
                  period.period_end,
                  period.status,
                  period.period_type,
                  COALESCE(period.previous_period_id, 0) AS previous_period_id,
                  period.closed_at,
                  period.closed_by AS closed_by_user_id
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.schema_id = $1
           ORDER BY period.period_start, period.id"#,
    )
    .bind(relations.schema_id())
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to list accounting periods: {error}")))?;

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
    let period_snapshot_state = sqlx::query_as::<_, (PeriodStatus, bool)>(
        r#"SELECT status, denomination_balances_frozen
           FROM accounting_periods
           WHERE id = $1"#,
    )
    .bind(request.period_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect accounting period: {error}")))?;
    let Some((status, denomination_balances_frozen)) = period_snapshot_state else {
        return Err(Status::not_found(format!(
            "Period {} was not found",
            request.period_id
        )));
    };
    if status == PeriodStatus::Closed && !denomination_balances_frozen {
        return Err(Status::failed_precondition(format!(
            "Accounting period {} was closed before denomination snapshots were enabled; reopen and close it again before listing its complete balances",
            request.period_id
        )));
    }

    let rows = sqlx::query(
        r#"SELECT period_id, account_segments, currency,
                  opening_balance, period_debit, period_credit, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1
           ORDER BY account_segments, currency"#,
    )
    .bind(request.period_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to list period balances: {error}")))?;

    let mut balances = Vec::with_capacity(rows.len());
    for row in rows {
        let currency: String = row.try_get("currency").map_err(period_row_error)?;
        balances.push(PeriodBalance {
            period_id: row.try_get("period_id").map_err(period_row_error)?,
            account: AccountPath::from_segments(
                row.try_get("account_segments").map_err(period_row_error)?,
            )
            .map_err(crate::error::internal)?
            .as_external(),
            currency: currency.clone(),
            opening_balance: money_text(&row, "opening_balance", &currency)?,
            period_debit: money_text(&row, "period_debit", &currency)?,
            period_credit: money_text(&row, "period_credit", &currency)?,
            closing_balance: money_text(&row, "closing_balance", &currency)?,
        });
    }
    let denomination_rows = sqlx::query(
        r#"SELECT period_id, account_segments, denomination_currency,
                  opening_quantity, period_debit_quantity,
                  period_credit_quantity, closing_quantity
           FROM accounting_period_denomination_balances
           WHERE period_id = $1
           ORDER BY account_segments, denomination_currency"#,
    )
    .bind(request.period_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to list period denomination balances: {error}"
        ))
    })?;
    let mut denomination_balances = Vec::with_capacity(denomination_rows.len());
    for row in denomination_rows {
        let currency: String = row.try_get("denomination_currency").map_err(period_row_error)?;
        denomination_balances.push(PeriodDenominationBalance {
            period_id: row.try_get("period_id").map_err(period_row_error)?,
            account: AccountPath::from_segments(
                row.try_get("account_segments").map_err(period_row_error)?,
            )
            .map_err(crate::error::internal)?
            .as_external(),
            denomination_currency: currency.clone(),
            opening_quantity: money_text(&row, "opening_quantity", &currency)?,
            period_debit_quantity: money_text(&row, "period_debit_quantity", &currency)?,
            period_credit_quantity: money_text(&row, "period_credit_quantity", &currency)?,
            closing_quantity: money_text(&row, "closing_quantity", &currency)?,
        });
    }
    Ok(ListPeriodBalancesResponse {
        balances,
        denomination_balances,
        revaluation_preview: if request.preview_revaluation || status == PeriodStatus::Closed {
            super::revaluation::preview(db_pool, request.period_id).await?
        } else { String::new() },
    })
}

pub(crate) async fn ensure_accounting_date_mutable(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    accounting_date: Date,
) -> Result<(), Status> {
    lock_schema_periods_shared(tx, schema_id).await?;
    let closed_period = sqlx::query_scalar::<_, i64>(
        r#"SELECT id
           FROM accounting_periods
           WHERE schema_id = $1
             AND status = 'closed'
             AND $2 <= period_end
           ORDER BY period_end DESC
           LIMIT 1"#,
    )
    .bind(schema_id)
    .bind(accounting_date.to_sqlx())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to inspect closed periods: {error}")))?;
    if let Some(period_id) = closed_period {
        return Err(Status::failed_precondition(format!(
            "Accounting date {accounting_date} is at or before closed period {period_id}"
        )));
    }
    Ok(())
}

pub(crate) async fn ensure_journal_period_mutable(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    journal_id: i64,
) -> Result<Date, Status> {
    super::revaluation::ensure_not_generated(tx, relations.schema_id(), journal_id).await?;
    let accounting_date = sqlx::query_scalar::<_, jiff_sqlx::Date>(sqlx::AssertSqlSafe(format!(
        r#"SELECT accounting_date
           FROM {}
           WHERE id = $1"#,
        relations.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load journal accounting date: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Journal {journal_id} was not found")))?
    .to_jiff();
    ensure_accounting_date_mutable(tx, relations.schema_id(), accounting_date).await?;
    Ok(accounting_date)
}

fn resolve_period_type(period_type: i32) -> Result<AccountingPeriodType, Status> {
    match AccountingPeriodType::try_from(period_type) {
        Ok(AccountingPeriodType::Unspecified) | Err(_) => Err(Status::invalid_argument(
            "period_type is required and must be MONTH, YEAR or PARTIAL",
        )),
        Ok(known) => Ok(known),
    }
}

fn period_type_code(period_type: AccountingPeriodType) -> &'static str {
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
fn period_span_end(
    period_start: Date,
    period_type: AccountingPeriodType,
    requested_end: &str,
) -> Result<Date, Status> {
    if period_type == AccountingPeriodType::Partial {
        let period_end = parse_accounting_date(requested_end, "period_end")?;
        if period_end < period_start {
            return Err(Status::invalid_argument(
                "period_end must be on or after period_start",
            ));
        }
        return Ok(period_end);
    }

    if !requested_end.trim().is_empty() {
        return Err(Status::invalid_argument(
            "period_end may only be supplied for a PARTIAL period; other types end when \
             their span does",
        ));
    }
    if period_start.day() != 1 {
        return Err(Status::invalid_argument(
            "period_start must be the first day of a month",
        ));
    }
    let months: i64 = match period_type {
        AccountingPeriodType::Year => 12,
        _ => 1,
    };
    period_start
        .checked_add(months.months())
        .and_then(|next_start| next_start.checked_sub(1.day()))
        .map_err(|_| Status::invalid_argument("period_start is too far in the future"))
}

pub(crate) fn parse_accounting_date(value: &str, field_name: &str) -> Result<Date, Status> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{field_name} is required"
        )));
    }
    Date::strptime("%Y-%m-%d", trimmed).map_err(|_| {
        Status::invalid_argument(format!(
            "{field_name} must be a valid calendar date in YYYY-MM-DD format"
        ))
    })
}

pub(crate) fn resolve_create_accounting_date(value: &str) -> Result<Date, Status> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(utc_accounting_date());
    }
    parse_accounting_date(trimmed, "accounting_date")
}

pub(crate) fn utc_accounting_date() -> Date {
    Timestamp::now().to_zoned(TimeZone::UTC).date()
}

fn validate_period_id(period_id: i64) -> Result<(), Status> {
    if period_id > 0 {
        Ok(())
    } else {
        Err(Status::invalid_argument("period_id must be positive"))
    }
}

async fn period_schema_id(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<i64, Status> {
    sqlx::query_scalar::<_, i64>("SELECT schema_id FROM accounting_periods WHERE id = $1")
        .bind(period_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to locate accounting period: {error}")))?
        .ok_or_else(|| Status::not_found(format!("Period {period_id} was not found")))
}

async fn lock_schema_periods_shared(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let lock_name = format!("accounting-period:{schema_id}");
    sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to coordinate period posting: {error}"))
        })?;
    Ok(())
}

pub(crate) async fn lock_schema_periods_exclusive(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let lock_name = format!("accounting-period:{schema_id}");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to coordinate period state: {error}")))?;
    Ok(())
}

pub(crate) async fn load_period<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    period_id: i64,
) -> Result<AccountingPeriod, Status> {
    let row = sqlx::query(
        r#"SELECT period.id,
                  schema_meta.name AS profile_name,
                  period.period_start,
                  period.period_end,
                  period.status,
                  period.period_type,
                  COALESCE(period.previous_period_id, 0) AS previous_period_id,
                  period.closed_at,
                  period.closed_by AS closed_by_user_id
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
    )
    .bind(period_id)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {period_id} was not found")))?;
    period_from_row(row)
}

fn period_from_row(row: sqlx::postgres::PgRow) -> Result<AccountingPeriod, Status> {
    let period_type: String = row.try_get("period_type").map_err(period_row_error)?;
    let period_type = parse_stored_period_type(&period_type)?;
    let status: PeriodStatus = row.try_get("status").map_err(period_row_error)?;
    let status = AccountingPeriodStatus::from(status);
    Ok(AccountingPeriod {
        id: row.try_get("id").map_err(period_row_error)?,
        profile_name: row.try_get("profile_name").map_err(period_row_error)?,
        period_start: row
            .try_get::<jiff_sqlx::Date, _>("period_start")
            .map_err(period_row_error)?
            .to_jiff()
            .to_string(),
        period_end: row
            .try_get::<jiff_sqlx::Date, _>("period_end")
            .map_err(period_row_error)?
            .to_jiff()
            .to_string(),
        status: status.into(),
        previous_period_id: row
            .try_get("previous_period_id")
            .map_err(period_row_error)?,
        closed_at: row
            .try_get::<Option<jiff_sqlx::Timestamp>, _>("closed_at")
            .map_err(period_row_error)?
            .map(|timestamp| timestamp.to_jiff().to_string())
            .unwrap_or_default(),
        closed_by_user_id: row
            .try_get::<Option<Uuid>, _>("closed_by_user_id")
            .map_err(period_row_error)?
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
        _ => Err(crate::error::internal(format!("Unknown accounting period type '{value}'"))),
    }
}

async fn resolve_accounting_relations_for_schema(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<AccountingRelations, Status> {
    let profile_name = sqlx::query_scalar::<_, String>(r#"SELECT name FROM schemas WHERE id = $1"#)
        .bind(schema_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve period profile: {error}")))?
        .ok_or_else(|| Status::not_found(format!("Schema {schema_id} was not found")))?;
    resolve_accounting_relations_in_transaction(tx, &profile_name).await
}

fn configure_period_error(error: sqlx::Error) -> Status {
    if error
        .as_database_error()
        .and_then(|database_error| database_error.constraint())
        == Some("accounting_periods_no_overlap")
    {
        Status::failed_precondition(
            "Accounting period overlaps an existing period for this profile",
        )
    } else if matches!(
        error
            .as_database_error()
            .and_then(|database_error| database_error.constraint()),
        Some("accounting_periods_one_root_per_schema") | Some("accounting_periods_one_successor")
    ) {
        Status::failed_precondition("Accounting period chain already has that root or successor")
    } else if error
        .as_database_error()
        .and_then(|database_error| database_error.constraint())
        == Some("accounting_periods_previous_period_id_fkey")
    {
        Status::not_found("previous_period_id was not found")
    } else {
        crate::error::internal(format!("Failed to configure accounting period: {error}"))
    }
}

fn money_text(row: &sqlx::postgres::PgRow, column: &str, currency: &str) -> Result<String, Status> {
    Ok(read_money(row, column, currency)?.amount().normalize().to_string())
}

fn period_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read accounting period: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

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
