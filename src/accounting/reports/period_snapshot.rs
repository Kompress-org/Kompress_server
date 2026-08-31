//! Consistent access to the frozen balances shared by financial reports.

use common::proto::komp_ac::accounting::{AccountingPeriod, AccountingPeriodStatus};
use rust_decimal::Decimal;
use sqlx::PgPool;
use tonic::Status;

use crate::accounting::periods::lifecycle::load_period;

#[derive(sqlx::FromRow)]
pub(super) struct FrozenAccountBalance {
    pub(super) account_segments: Vec<String>,
    pub(super) currency: String,
    pub(super) opening_balance: Decimal,
    pub(super) period_debit: Decimal,
    pub(super) period_credit: Decimal,
    pub(super) closing_balance: Decimal,
}

pub(super) struct ClosedPeriodSnapshot {
    pub(super) period: AccountingPeriod,
    pub(super) currency: String,
    pub(super) balances: Vec<FrozenAccountBalance>,
}

pub(super) async fn load_closed_period_snapshot(
    db_pool: &PgPool,
    period_id: i64,
) -> Result<ClosedPeriodSnapshot, Status> {
    if period_id <= 0 {
        return Err(Status::invalid_argument("period_id must be positive"));
    }

    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start accounting report read: {error}"))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to isolate accounting report read: {error}"))
        })?;

    let period = load_period(&mut *tx, period_id).await?;
    require_closed_period(&period)?;
    let currency = sqlx::query_scalar::<_, Option<String>>(
        r#"SELECT schema_meta.accounting_currency
           FROM accounting_periods period
           JOIN schemas schema_meta ON schema_meta.id = period.schema_id
           WHERE period.id = $1"#,
    )
    .bind(period_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load accounting report currency: {error}"))
    })?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Accounting period {period_id} belongs to a profile without an accounting currency"
        ))
    })?;
    let balances = sqlx::query_as::<_, FrozenAccountBalance>(
        r#"SELECT account_segments, currency, opening_balance,
                  period_debit, period_credit, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1
           ORDER BY account_segments, currency"#,
    )
    .bind(period_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load frozen account balances: {error}"))
    })?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish accounting report read: {error}"))
    })?;

    Ok(ClosedPeriodSnapshot {
        period,
        currency,
        balances,
    })
}

pub(super) fn require_closed_period(period: &AccountingPeriod) -> Result<(), Status> {
    match AccountingPeriodStatus::try_from(period.status) {
        Ok(AccountingPeriodStatus::Closed) => Ok(()),
        Ok(AccountingPeriodStatus::Open) => Err(Status::failed_precondition(format!(
            "Accounting period {} must be closed before a financial report can be generated",
            period.id
        ))),
        Ok(AccountingPeriodStatus::Unspecified) | Err(_) => Err(crate::error::internal(format!(
            "Accounting period {} has an invalid status",
            period.id
        ))),
    }
}
