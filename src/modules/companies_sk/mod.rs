//! Slovak companies, served from a local copy of RPO and the Finančná správa tax lists.
//!
//! Nothing here calls the internet during lookup: `sync` keeps the tables current.

pub(crate) mod sync;

use common::proto::komp_ac::companies::{
    CompanyDetails, CompanyKey, CompanySource, CompanyStatus, CompanySuggestion,
};
use sqlx::Row;
use tonic::Status;

pub(crate) const CAPABILITY: super::companies::CompaniesCapability =
    super::companies::CompaniesCapability(super::companies::RegistryProvider::Sk);

pub(crate) const MODULE: &str = "companies_sk";

const SELECT: &str = "SELECT r.rpo_id, r.ico, r.name, r.address, r.street, r.postal_code, r.city, r.legal_form,
        r.established_on, r.terminated_on, r.registration_authority,
        COALESCE(v.vat_id, '') AS vat_id, COALESCE(t.tax_id, '') AS tax_id
    FROM sk_registry r
    LEFT JOIN sk_vat v ON v.ico = r.ico
    LEFT JOIN sk_tax t ON t.ico = r.ico";

/// `pattern` is the escaped `%query%` used for names; `ico_prefix` the escaped `query%`.
pub(crate) async fn search(
    pool: &sqlx::PgPool,
    pattern: &str,
    ico_prefix: &str,
) -> Result<Vec<CompanySuggestion>, Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{SELECT}
         WHERE r.removed_on IS NULL AND r.terminated_on IS NULL AND (r.ico LIKE $2 OR r.name ILIKE $1)
         ORDER BY r.name, r.rpo_id LIMIT 20"
    )))
    .bind(pattern)
    .bind(ico_prefix)
    .fetch_all(pool)
    .await
    .map_err(crate::error::internal)?;
    rows.iter().map(suggestion).collect()
}

/// Whether the first full RPO export has been loaded; before that an empty search means
/// "not synchronized yet", not "no such company".
pub(crate) async fn ready(pool: &sqlx::PgPool) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sk_sync WHERE feed = 'rpo' AND full_export_on IS NOT NULL)",
    )
    .fetch_one(pool)
    .await
    .map_err(crate::error::internal)
}

/// The company as lookup shows it, including terminated and removed ones; `None` when there is
/// no such record or it has no current name or IČO.
pub(crate) async fn detail(
    executor: impl sqlx::PgExecutor<'_>,
    rpo_id: i64,
) -> Result<Option<CompanySuggestion>, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("{SELECT} WHERE r.rpo_id = $1 AND r.name IS NOT NULL AND r.ico IS NOT NULL")))
        .bind(rpo_id)
        .fetch_optional(executor)
        .await
        .map_err(crate::error::internal)?;
    row.as_ref().map(suggestion).transpose()
}

fn suggestion(row: &sqlx::postgres::PgRow) -> Result<CompanySuggestion, Status> {
    let text = |name: &str| row.try_get::<String, _>(name).map_err(crate::error::internal);
    let date = |name: &str| {
        row.try_get::<Option<jiff_sqlx::Date>, _>(name)
            .map(|date| date.map(|date| date.to_jiff()))
            .map_err(crate::error::internal)
    };
    let rpo_id: i64 = row.try_get("rpo_id").map_err(crate::error::internal)?;
    let terminated_on = date("terminated_on")?;
    let status = if terminated_on.is_some() {
        CompanyStatus::Terminated
    } else {
        CompanyStatus::Active
    };
    Ok(CompanySuggestion {
        key: Some(CompanyKey {
            source: CompanySource::SlovakRpo.into(),
            id: rpo_id.to_string(),
        }),
        details: Some(CompanyDetails {
            name: text("name")?,
            registration_number: text("ico")?,
            country_code: "SK".into(),
            address: text("address")?,
            street: text("street")?,
            postal_code: text("postal_code")?,
            city: text("city")?,
            vat_id: text("vat_id")?,
            tax_id: text("tax_id")?,
            legal_form: text("legal_form")?,
            status: status.into(),
            established_on: date("established_on")?
                .map(|date| date.to_string())
                .unwrap_or_default(),
            terminated_on: terminated_on.map(|date| date.to_string()).unwrap_or_default(),
            headquarters_address: String::new(),
            registration_authority: text("registration_authority")?,
        }),
    })
}
