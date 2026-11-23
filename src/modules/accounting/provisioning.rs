//! Accounting storage provisioning.

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::column_types::money::normalize_currency_code;

fn require_accounting_currency(
    accounting_currency: Option<&str>,
    profile_name: &str,
) -> Result<String, Status> {
    let accounting_currency = accounting_currency.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-final-5bcbea016b23",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    let accounting_currency = normalize_currency_code(accounting_currency)?;
    Ok(accounting_currency)
}

pub async fn provision_journal_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    accounting_currency: Option<&str>,
) -> Result<(), Status> {
    let stored = sqlx::query!(
        "SELECT name, accounting_currency FROM schemas WHERE id = $1 FOR UPDATE",
        schema_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-3f399f97392c"))?;
    if stored.name != profile_name {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b83fc67b8b24",
        ));
    }
    let currency =
        require_accounting_currency(accounting_currency.or(stored.accounting_currency.as_deref()), profile_name)?;
    if stored.accounting_currency.as_ref().is_some_and(|stored| stored != &currency) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-d7b24c6abe33",
        ));
    }
    if stored.accounting_currency.is_none() {
        sqlx::query!("UPDATE schemas SET accounting_currency = $2 WHERE id = $1", schema_id, &currency)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    }
    super::tables::register(tx, schema_id, profile_name).await
}
