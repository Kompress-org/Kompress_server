//! Consistent access to live and frozen balances shared by financial reports.

use common::proto::komp_ac::accounting::{AccountingPeriod, AccountingPeriodStatus};
use crate::column_types::money::IsoMoney;
use crate::column_types::stored_money::read_money;
use sqlx::{PgPool, Row};
use tonic::Status;

use crate::modules::accounting::periods::lifecycle::{load_period, parse_accounting_date};
use crate::modules::accounting::periods::{CalculatedAccountBalance, calculate_period_balances};
use crate::modules::accounting::relations::resolve_accounting_relations_in_transaction;

pub(crate) struct AccountBalance {
    pub(crate) account_segments: Vec<String>,
    pub(crate) currency: String,
    pub(crate) opening_balance: IsoMoney,
    pub(crate) period_debit: IsoMoney,
    pub(crate) period_credit: IsoMoney,
    pub(crate) closing_balance: IsoMoney,
}

impl From<CalculatedAccountBalance> for AccountBalance {
    fn from(balance: CalculatedAccountBalance) -> Self {
        Self {
            account_segments: balance.account_segments,
            currency: balance.opening.currency().iso_alpha_code.to_string(),
            opening_balance: balance.opening,
            period_debit: balance.debit,
            period_credit: balance.credit,
            closing_balance: balance.closing,
        }
    }
}

pub(crate) struct PeriodSnapshot {
    pub(crate) period: AccountingPeriod,
    pub(crate) currency: String,
    pub(crate) balances: Vec<AccountBalance>,
}

/// Closed periods read their immutable snapshot. Open periods calculate a
/// repeatable-read preview from closed journals without persisting it.
pub(crate) async fn load_period_snapshot(
    db_pool: &PgPool,
    requester: crate::capabilities::runtime::Module,
    period_id: i64,
) -> Result<PeriodSnapshot, Status> {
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
    crate::capabilities::runtime::data_access::require_on(
        &mut tx, requester, &period.profile_name,
        crate::capabilities::contracts::DataPermission::AccountingPeriodBalances,
    ).await?;
    let status = AccountingPeriodStatus::try_from(period.status).map_err(|_| {
        crate::error::internal(format!("Accounting period {period_id} has an invalid status"))
    })?;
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

    let balances = match status {
        AccountingPeriodStatus::Closed => load_frozen_balances(&mut tx, period_id).await?,
        AccountingPeriodStatus::Open => {
            let relations = resolve_accounting_relations_in_transaction(
                &mut tx,
                &period.profile_name,
            )
            .await?;
            let period_start = parse_accounting_date(&period.period_start, "period_start")?;
            let period_end = parse_accounting_date(&period.period_end, "period_end")?;
            let calculated = calculate_period_balances(
                &mut tx,
                &relations,
                period.id,
                relations.schema_id(),
                period_start,
                period_end,
                (period.previous_period_id > 0).then_some(period.previous_period_id),
                &currency,
            )
            .await?;
            calculated.balances.into_iter().map(Into::into).collect()
        }
        AccountingPeriodStatus::Unspecified => {
            return Err(crate::error::internal(format!(
                "Accounting period {period_id} has an invalid status"
            )));
        }
    };

    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish accounting report read: {error}"))
    })?;

    Ok(PeriodSnapshot {
        period,
        currency,
        balances,
    })
}

async fn load_frozen_balances(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    period_id: i64,
) -> Result<Vec<AccountBalance>, Status> {
    let rows = sqlx::query(
        r#"SELECT account_segments, currency, opening_balance,
                  period_debit, period_credit, closing_balance
           FROM accounting_period_balances
           WHERE period_id = $1
           ORDER BY account_segments, currency"#,
    )
    .bind(period_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load frozen account balances: {error}"))
    })?;
    rows.into_iter().map(|row| {
        let currency: String = row.try_get("currency").map_err(|error| crate::error::internal(format!("Failed to read frozen balance currency: {error}")))?;
        Ok(AccountBalance {
            account_segments: row.try_get("account_segments").map_err(|error| crate::error::internal(format!("Failed to read frozen balance account: {error}")))?,
            opening_balance: read_money(&row, "opening_balance", &currency)?,
            period_debit: read_money(&row, "period_debit", &currency)?,
            period_credit: read_money(&row, "period_credit", &currency)?,
            closing_balance: read_money(&row, "closing_balance", &currency)?,
            currency,
        })
    }).collect()
}
