use chrono::{Datelike, Days, Months, NaiveDate};
use common::proto::komp_ac::accounting::{
    AccountingPeriod, AccountingPeriodStatus, AccountingPeriodType, ApproveAccountingPeriodRequest,
    CloseAccountingPeriodRequest, ConfigureAccountingPeriodRequest, GetAccountingPeriodRequest,
    ListAccountingPeriodsRequest, ListAccountingPeriodsResponse, ListPeriodBalancesRequest,
    ListPeriodBalancesResponse, PeriodBalance, ReopenAccountingPeriodRequest,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::relations::{
    AccountingRelations, accounting_base_currency, fiscal_year_start_month,
    resolve_accounting_relations, resolve_accounting_relations_in_transaction,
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
        Status::internal(format!("Failed to start period configuration: {error}"))
    })?;

    let fiscal_year_start = fiscal_year_start_month(&mut tx, &relations).await?;
    ensure_within_one_fiscal_year(period_start, period_end, fiscal_year_start)?;

    lock_schema_periods_exclusive(&mut tx, relations.schema_id()).await?;

    if let Some(previous_period_id) = request.previous_period_id {
        if previous_period_id <= 0 {
            return Err(Status::invalid_argument(
                "previous_period_id must be positive when supplied",
            ));
        }
        let previous = sqlx::query_as::<_, (i64, NaiveDate, bool)>(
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
        .map_err(|error| Status::internal(format!("Failed to load previous period: {error}")))?;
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
        if previous_end.succ_opt() != Some(period_start) {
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
                Status::internal(format!("Failed to inspect target period chain: {error}"))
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
        .map_err(|error| Status::internal(format!("Failed to inspect root period: {error}")))?;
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
    .bind(period_start)
    .bind(period_end)
    .bind(request.previous_period_id)
    .bind(period_type_code(period_type))
    .fetch_one(&mut *tx)
    .await
    .map_err(configure_period_error)?;

    tx.commit().await.map_err(|error| {
        Status::internal(format!("Failed to commit period configuration: {error}"))
    })?;
    load_period(db_pool, period_id).await
}

pub async fn close_accounting_period(
    db_pool: &PgPool,
    request: CloseAccountingPeriodRequest,
    closed_by_user_id: Uuid,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;

    let mut tx = db_pool.begin().await.map_err(|error| {
        Status::internal(format!("Failed to start period close transaction: {error}"))
    })?;
    let schema_id = period_schema_id(&mut tx, request.period_id).await?;
    lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    let period = sqlx::query(
        r#"SELECT id, schema_id, period_start, period_end, status, previous_period_id
           FROM accounting_periods
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(request.period_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {} was not found", request.period_id)))?;

    let status: String = period.try_get("status").map_err(period_row_error)?;
    if status == "closed" {
        tx.commit().await.map_err(|error| {
            Status::internal(format!("Failed to commit period close: {error}"))
        })?;
        return load_period(db_pool, request.period_id).await;
    }
    if status == "approved" {
        return Err(Status::failed_precondition(format!(
            "Period {} is approved and cannot be closed again",
            request.period_id
        )));
    }

    let schema_id: i64 = period.try_get("schema_id").map_err(period_row_error)?;
    let period_start: NaiveDate = period.try_get("period_start").map_err(period_row_error)?;
    let period_end: NaiveDate = period.try_get("period_end").map_err(period_row_error)?;
    let previous_period_id: Option<i64> = period
        .try_get("previous_period_id")
        .map_err(period_row_error)?;
    if let Some(previous_period_id) = previous_period_id {
        let previous = sqlx::query_as::<_, (NaiveDate, String)>(
            r#"SELECT period_end, status
               FROM accounting_periods
               WHERE id = $1
               FOR SHARE"#,
        )
        .bind(previous_period_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to load previous period: {error}")))?
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Previous period {previous_period_id} was not found"
            ))
        })?;
        if previous.1 == "open" {
            return Err(Status::failed_precondition(format!(
                "Previous period {previous_period_id} must be closed first"
            )));
        }
        if previous.0.succ_opt() != Some(period_start) {
            return Err(Status::failed_precondition(format!(
                "Period does not immediately follow previous period {previous_period_id}"
            )));
        }
    }
    let relations = resolve_accounting_relations_for_schema(&mut tx, schema_id).await?;
    let base_currency = accounting_base_currency(&mut tx, &relations).await?;

    let open_journals = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*)::BIGINT
           FROM {}
           WHERE accounting_date <= $1
             AND closed_at IS NULL"#,
        relations.general_ledger()
    )))
    .bind(period_end)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to inspect open journals: {error}"))
    })?;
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
        Status::internal(format!("Failed to clear previous period balances: {error}"))
    })?;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"WITH activity AS (
               SELECT line.account_code,
                      '{base}' AS currency,
                      COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0) AS period_debit,
                      COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS period_credit
               FROM {lines} line
               JOIN {ledger} journal ON journal.id = line.journal_entry_id
               WHERE journal.accounting_date BETWEEN $2 AND $3
                 AND line.deleted = FALSE
               GROUP BY line.account_code
           ),
           opening AS (
               SELECT account_code, currency, closing_balance AS opening_balance
               FROM accounting_period_balances
               WHERE period_id = $4

               UNION ALL

               SELECT line.account_code,
                      '{base}' AS currency,
                      COALESCE(SUM(
                          CASE WHEN line.side = 'debit' THEN line.amount ELSE -line.amount END
                      ), 0) AS opening_balance
               FROM {lines} line
               JOIN {ledger} journal ON journal.id = line.journal_entry_id
               WHERE $4::BIGINT IS NULL
                 AND journal.accounting_date < $2
                 AND line.deleted = FALSE
               GROUP BY line.account_code
           ),
           accounts AS (
               SELECT account_code, currency FROM activity
               UNION
               SELECT account_code, currency FROM opening
           )
           INSERT INTO accounting_period_balances (
               period_id, account_code, currency,
               opening_balance, period_debit, period_credit, closing_balance
           )
           SELECT $1,
                  accounts.account_code,
                  accounts.currency,
                  COALESCE(opening.opening_balance, 0),
                  COALESCE(activity.period_debit, 0),
                  COALESCE(activity.period_credit, 0),
                  COALESCE(opening.opening_balance, 0)
                      + COALESCE(activity.period_debit, 0)
                      - COALESCE(activity.period_credit, 0)
           FROM accounts
           LEFT JOIN activity
             ON activity.account_code = accounts.account_code
            AND activity.currency = accounts.currency
           LEFT JOIN opening
             ON opening.account_code = accounts.account_code
            AND opening.currency = accounts.currency"#,
        lines = relations.journal_lines(),
        ledger = relations.general_ledger(),
        base = base_currency.replace('\'', "''")
    )))
    .bind(request.period_id)
    .bind(period_start)
    .bind(period_end)
    .bind(previous_period_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to snapshot period balances: {error}"))
    })?;

    sqlx::query(
        r#"UPDATE accounting_periods
           SET status = 'closed',
               closed_at = CURRENT_TIMESTAMP,
               closed_by_user_id = $2,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(request.period_id)
    .bind(closed_by_user_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to close accounting period: {error}")))?;

    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit period close: {error}")))?;
    load_period(db_pool, request.period_id).await
}

pub async fn reopen_accounting_period(
    db_pool: &PgPool,
    request: ReopenAccountingPeriodRequest,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
    let mut tx = db_pool.begin().await.map_err(|error| {
        Status::internal(format!("Failed to start period reopen transaction: {error}"))
    })?;
    let schema_id = period_schema_id(&mut tx, request.period_id).await?;
    lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    let period = sqlx::query_as::<_, (String,)>(
        r#"SELECT status
           FROM accounting_periods
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(request.period_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {} was not found", request.period_id)))?;

    if period.0 == "open" {
        tx.commit().await.map_err(|error| {
            Status::internal(format!("Failed to commit period reopen: {error}"))
        })?;
        return load_period(db_pool, request.period_id).await;
    }
    if period.0 == "approved" {
        return Err(Status::failed_precondition(format!(
            "Period {} is approved and cannot be reopened",
            request.period_id
        )));
    }

    let later_non_open = sqlx::query_as::<_, (i64, String)>(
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
    .map_err(|error| Status::internal(format!("Failed to inspect later periods: {error}")))?;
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
    .map_err(|error| Status::internal(format!("Failed to invalidate period balances: {error}")))?;
    sqlx::query(
        r#"UPDATE accounting_periods
           SET status = 'open',
               closed_at = NULL,
               closed_by_user_id = NULL,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(request.period_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to reopen accounting period: {error}")))?;
    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit period reopen: {error}")))?;
    load_period(db_pool, request.period_id).await
}

pub async fn approve_accounting_period(
    db_pool: &PgPool,
    request: ApproveAccountingPeriodRequest,
    approved_by_user_id: Uuid,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
    let mut tx = db_pool.begin().await.map_err(|error| {
        Status::internal(format!("Failed to start period approval transaction: {error}"))
    })?;
    let schema_id = period_schema_id(&mut tx, request.period_id).await?;
    lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    let period = sqlx::query_as::<_, (String, Option<i64>)>(
        r#"SELECT status, previous_period_id
           FROM accounting_periods
           WHERE id = $1
           FOR UPDATE"#,
    )
    .bind(request.period_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {} was not found", request.period_id)))?;

    if period.0 == "approved" {
        tx.commit().await.map_err(|error| {
            Status::internal(format!("Failed to commit period approval: {error}"))
        })?;
        return load_period(db_pool, request.period_id).await;
    }
    if period.0 != "closed" {
        return Err(Status::failed_precondition(format!(
            "Period {} must be closed before it can be approved",
            request.period_id
        )));
    }
    if let Some(previous_period_id) = period.1 {
        let previous_status = sqlx::query_scalar::<_, String>(
            r#"SELECT status
               FROM accounting_periods
               WHERE id = $1
               FOR SHARE"#,
        )
        .bind(previous_period_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to load previous period: {error}")))?
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Previous period {previous_period_id} was not found"
            ))
        })?;
        if previous_status != "approved" {
            return Err(Status::failed_precondition(format!(
                "Previous period {previous_period_id} must be approved first"
            )));
        }
    }

    sqlx::query(
        r#"UPDATE accounting_periods
           SET status = 'approved',
               approved_at = CURRENT_TIMESTAMP,
               approved_by_user_id = $2,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(request.period_id)
    .bind(approved_by_user_id)
    .execute(&mut *tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to approve accounting period: {error}")))?;
    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit period approval: {error}")))?;
    load_period(db_pool, request.period_id).await
}

pub async fn get_accounting_period(
    db_pool: &PgPool,
    request: GetAccountingPeriodRequest,
) -> Result<AccountingPeriod, Status> {
    validate_period_id(request.period_id)?;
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
                  period.period_start::TEXT AS period_start,
                  period.period_end::TEXT AS period_end,
                  period.status,
                  period.period_type,
                  COALESCE(period.previous_period_id, 0) AS previous_period_id,
                  COALESCE(period.closed_at::TEXT, '') AS closed_at,
                  COALESCE(period.closed_by_user_id::TEXT, '') AS closed_by_user_id,
                  COALESCE(period.approved_at::TEXT, '') AS approved_at,
                  COALESCE(period.approved_by_user_id::TEXT, '') AS approved_by_user_id
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.schema_id = $1
           ORDER BY period.period_start, period.id"#,
    )
    .bind(relations.schema_id())
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to list accounting periods: {error}")))?;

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
    let exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM accounting_periods WHERE id = $1
           )"#,
    )
    .bind(request.period_id)
    .fetch_one(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to inspect accounting period: {error}")))?;
    if !exists {
        return Err(Status::not_found(format!(
            "Period {} was not found",
            request.period_id
        )));
    }

    let rows = sqlx::query(
        r#"SELECT period_id, account_code, currency,
                  opening_balance, period_debit, period_credit, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1
           ORDER BY account_code, currency"#,
    )
    .bind(request.period_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to list period balances: {error}")))?;

    let mut balances = Vec::with_capacity(rows.len());
    for row in rows {
        let currency: String = row.try_get("currency").map_err(period_row_error)?;
        balances.push(PeriodBalance {
            period_id: row.try_get("period_id").map_err(period_row_error)?,
            account_code: row.try_get("account_code").map_err(period_row_error)?,
            currency: currency.clone(),
            opening_balance: decimal_text(&row, "opening_balance")?,
            period_debit: decimal_text(&row, "period_debit")?,
            period_credit: decimal_text(&row, "period_credit")?,
            closing_balance: decimal_text(&row, "closing_balance")?,
        });
    }
    Ok(ListPeriodBalancesResponse { balances })
}

pub(crate) async fn ensure_accounting_date_mutable(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    accounting_date: NaiveDate,
) -> Result<(), Status> {
    lock_schema_periods_shared(tx, schema_id).await?;
    let closed_period = sqlx::query_scalar::<_, i64>(
        r#"SELECT id
           FROM accounting_periods
           WHERE schema_id = $1
             AND status IN ('closed', 'approved')
             AND $2 <= period_end
           ORDER BY period_end DESC
           LIMIT 1"#,
    )
    .bind(schema_id)
    .bind(accounting_date)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to inspect closed periods: {error}")))?;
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
) -> Result<NaiveDate, Status> {
    let accounting_date = sqlx::query_scalar::<_, NaiveDate>(sqlx::AssertSqlSafe(format!(
        r#"SELECT accounting_date
           FROM {}
           WHERE id = $1"#,
        relations.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load journal accounting date: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Journal {journal_id} was not found")))?;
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
    period_start: NaiveDate,
    period_type: AccountingPeriodType,
    requested_end: &str,
) -> Result<NaiveDate, Status> {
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
    let months = match period_type {
        AccountingPeriodType::Year => 12,
        _ => 1,
    };
    period_start
        .checked_add_months(Months::new(months))
        .and_then(|next_start| next_start.checked_sub_days(Days::new(1)))
        .ok_or_else(|| Status::invalid_argument("period_start is too far in the future"))
}

/// First day of the fiscal year that contains `date`, given the month the
/// entity's fiscal year begins.
fn fiscal_year_start_for(date: NaiveDate, fiscal_year_start: u32) -> Result<NaiveDate, Status> {
    let year = if date.month() >= fiscal_year_start {
        date.year()
    } else {
        date.year() - 1
    };
    NaiveDate::from_ymd_opt(year, fiscal_year_start, 1)
        .ok_or_else(|| Status::internal("Profile fiscal year is not a valid month"))
}

/// A period may not straddle two fiscal years. This is what lets the yearly
/// figures be the sum of the periods inside the year: every period belongs to
/// exactly one of them, and none is counted twice or split.
fn ensure_within_one_fiscal_year(
    period_start: NaiveDate,
    period_end: NaiveDate,
    fiscal_year_start: u32,
) -> Result<(), Status> {
    let year_start = fiscal_year_start_for(period_start, fiscal_year_start)?;
    let year_end = year_start
        .checked_add_months(Months::new(12))
        .and_then(|next_year| next_year.checked_sub_days(Days::new(1)))
        .ok_or_else(|| Status::invalid_argument("period_start is too far in the future"))?;
    if period_end > year_end {
        return Err(Status::failed_precondition(format!(
            "Period {period_start}..{period_end} crosses the end of the fiscal year \
             {year_start}..{year_end}"
        )));
    }
    Ok(())
}

pub(crate) fn parse_accounting_date(value: &str, field_name: &str) -> Result<NaiveDate, Status> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{field_name} is required"
        )));
    }
    NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").map_err(|_| {
        Status::invalid_argument(format!(
            "{field_name} must be a valid calendar date in YYYY-MM-DD format"
        ))
    })
}

pub(crate) fn resolve_create_accounting_date(value: &str) -> Result<NaiveDate, Status> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(utc_accounting_date());
    }
    parse_accounting_date(trimmed, "accounting_date")
}

pub(crate) fn utc_accounting_date() -> NaiveDate {
    chrono::Utc::now().date_naive()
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
        .map_err(|error| Status::internal(format!("Failed to locate accounting period: {error}")))?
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
        .map_err(|error| Status::internal(format!("Failed to coordinate period posting: {error}")))?;
    Ok(())
}

async fn lock_schema_periods_exclusive(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let lock_name = format!("accounting-period:{schema_id}");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to coordinate period state: {error}")))?;
    Ok(())
}

async fn load_period(db_pool: &PgPool, period_id: i64) -> Result<AccountingPeriod, Status> {
    let row = sqlx::query(
        r#"SELECT period.id,
                  schema_meta.name AS profile_name,
                  period.period_start::TEXT AS period_start,
                  period.period_end::TEXT AS period_end,
                  period.status,
                  period.period_type,
                  COALESCE(period.previous_period_id, 0) AS previous_period_id,
                  COALESCE(period.closed_at::TEXT, '') AS closed_at,
                  COALESCE(period.closed_by_user_id::TEXT, '') AS closed_by_user_id,
                  COALESCE(period.approved_at::TEXT, '') AS approved_at,
                  COALESCE(period.approved_by_user_id::TEXT, '') AS approved_by_user_id
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
    )
    .bind(period_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to load accounting period: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Period {period_id} was not found")))?;
    period_from_row(row)
}

fn period_from_row(row: sqlx::postgres::PgRow) -> Result<AccountingPeriod, Status> {
    let period_type: String = row.try_get("period_type").map_err(period_row_error)?;
    let period_type = match period_type.as_str() {
        "month" => AccountingPeriodType::Month,
        "year" => AccountingPeriodType::Year,
        "partial" => AccountingPeriodType::Partial,
        _ => {
            return Err(Status::internal(format!(
                "Unknown accounting period type '{period_type}'"
            )));
        }
    };
    let status: String = row.try_get("status").map_err(period_row_error)?;
    let status = match status.as_str() {
        "open" => AccountingPeriodStatus::Open,
        "closed" => AccountingPeriodStatus::Closed,
        "approved" => AccountingPeriodStatus::Approved,
        _ => {
            return Err(Status::internal(format!(
                "Unknown accounting period status '{status}'"
            )));
        }
    };
    Ok(AccountingPeriod {
        id: row.try_get("id").map_err(period_row_error)?,
        profile_name: row.try_get("profile_name").map_err(period_row_error)?,
        period_start: row.try_get("period_start").map_err(period_row_error)?,
        period_end: row.try_get("period_end").map_err(period_row_error)?,
        status: status.into(),
        previous_period_id: row.try_get("previous_period_id").map_err(period_row_error)?,
        closed_at: row.try_get("closed_at").map_err(period_row_error)?,
        closed_by_user_id: row.try_get("closed_by_user_id").map_err(period_row_error)?,
        approved_at: row.try_get("approved_at").map_err(period_row_error)?,
        approved_by_user_id: row
            .try_get("approved_by_user_id")
            .map_err(period_row_error)?,
        period_type: period_type.into(),
    })
}

async fn resolve_accounting_relations_for_schema(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<AccountingRelations, Status> {
    let profile_name = sqlx::query_scalar::<_, String>(
        r#"SELECT name FROM schemas WHERE id = $1"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to resolve period profile: {error}")))?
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
        Some("accounting_periods_one_root_per_schema")
            | Some("accounting_periods_one_successor")
    ) {
        Status::failed_precondition("Accounting period chain already has that root or successor")
    } else if error
        .as_database_error()
        .and_then(|database_error| database_error.constraint())
        == Some("accounting_periods_previous_period_id_fkey")
    {
        Status::not_found("previous_period_id was not found")
    } else {
        Status::internal(format!("Failed to configure accounting period: {error}"))
    }
}

fn decimal_text(row: &sqlx::postgres::PgRow, column: &str) -> Result<String, Status> {
    let amount: Decimal = row.try_get(column).map_err(period_row_error)?;
    Ok(amount.normalize().to_string())
}

fn period_row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read accounting period: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounting_dates_require_iso_format() {
        assert_eq!(
            parse_accounting_date("2027-01-31", "period_start").unwrap(),
            NaiveDate::from_ymd_opt(2027, 1, 31).unwrap()
        );
        assert!(parse_accounting_date("", "period_start").is_err());
        assert!(parse_accounting_date("31-01-2027", "period_start").is_err());
    }

    fn date(year: i32, month: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(year, month, day).unwrap()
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
        assert!(period_span_end(date(2027, 1, 1), AccountingPeriodType::Month, "2027-01-20").is_err());
        // A company formed on the 14th books its first stub period to month end.
        assert_eq!(
            period_span_end(date(2027, 3, 14), AccountingPeriodType::Partial, "2027-03-31").unwrap(),
            date(2027, 3, 31)
        );
        // Liquidation part-way through a month.
        assert_eq!(
            period_span_end(date(2029, 8, 1), AccountingPeriodType::Partial, "2029-08-12").unwrap(),
            date(2029, 8, 12)
        );
    }

    #[test]
    fn a_partial_period_needs_an_end_that_is_not_before_its_start() {
        assert!(period_span_end(date(2027, 3, 14), AccountingPeriodType::Partial, "").is_err());
        assert!(
            period_span_end(date(2027, 3, 14), AccountingPeriodType::Partial, "2027-03-13")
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

    #[test]
    fn a_calendar_year_profile_places_dates_in_the_year_they_fall_in() {
        assert_eq!(fiscal_year_start_for(date(2027, 3, 14), 1).unwrap(), date(2027, 1, 1));
        assert_eq!(fiscal_year_start_for(date(2027, 12, 31), 1).unwrap(), date(2027, 1, 1));
    }

    #[test]
    fn a_business_year_profile_places_early_months_in_the_previous_year() {
        // Fiscal year runs April..March.
        assert_eq!(fiscal_year_start_for(date(2027, 4, 1), 4).unwrap(), date(2027, 4, 1));
        assert_eq!(fiscal_year_start_for(date(2027, 3, 31), 4).unwrap(), date(2026, 4, 1));
    }

    #[test]
    fn periods_may_not_straddle_two_fiscal_years() {
        // December belongs to the calendar year that is about to end.
        assert!(ensure_within_one_fiscal_year(date(2027, 12, 1), date(2027, 12, 31), 1).is_ok());
        // A twelve-month span starting in June crosses a January year-end.
        assert!(ensure_within_one_fiscal_year(date(2027, 6, 1), date(2028, 5, 31), 1).is_err());
        // The same span is fine for a profile whose year opens in June.
        assert!(ensure_within_one_fiscal_year(date(2027, 6, 1), date(2028, 5, 31), 6).is_ok());
        // A formation stub sits inside its year.
        assert!(ensure_within_one_fiscal_year(date(2027, 3, 14), date(2027, 3, 31), 1).is_ok());
    }
}
