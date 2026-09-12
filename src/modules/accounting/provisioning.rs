//! Accounting storage provisioning.

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::column_types::money::normalize_currency_code;

fn require_accounting_currency(
    accounting_currency: Option<&str>,
    profile_name: &str,
) -> Result<String, Status> {
    let accounting_currency = accounting_currency.ok_or_else(|| {
        Status::invalid_argument(format!(
            "Profile '{profile_name}' must state the currency its books are kept in before \
             accounting can be provisioned"
        ))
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
    let stored = sqlx::query_as::<_, (String, Option<String>)>(
        "SELECT name, accounting_currency FROM schemas WHERE id = $1 FOR UPDATE",
    ).bind(schema_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Accounting profile not found"))?;
    if stored.0 != profile_name {
        return Err(Status::invalid_argument("Accounting profile does not match its schema"));
    }
    let currency = require_accounting_currency(accounting_currency.or(stored.1.as_deref()), profile_name)?;
    if stored.1.as_ref().is_some_and(|stored| stored != &currency) {
        return Err(Status::failed_precondition("Profile accounting currency cannot change"));
    }
    if stored.1.is_none() {
        sqlx::query("UPDATE schemas SET accounting_currency = $2 WHERE id = $1")
            .bind(schema_id).bind(&currency).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    super::tables::register(tx, schema_id, profile_name).await
}
