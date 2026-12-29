//! Slovak companies, served from a local copy of RPO and the Finančná správa tax lists.
//!
//! Nothing here calls the internet during lookup: `sync` keeps the tables current.

pub(crate) mod sync;

use common::proto::kompress::companies::{
    CompanyDetails, CompanyKey, CompanySource, CompanyStatus, CompanySuggestion,
};
use sqlx::Row;
use super::companies::sync_state::{FeedHealth, state};
use tonic::Status;

pub(crate) const CAPABILITY: super::companies::CompaniesCapability =
    super::companies::CompaniesCapability(super::companies::RegistryProvider::Sk);

pub(crate) const MODULE: &str = "companies_sk";

const SELECT: &str = "SELECT r.rpo_id, r.ico, r.name, r.address, r.street, r.postal_code, r.city, r.legal_form,
        r.established_on, r.terminated_on, r.registration_authority, r.parse_error IS NULL AS parsed,
        COALESCE(v.vat_id, '') AS vat_id, COALESCE(t.tax_id, '') AS tax_id
    FROM sk_registry r
    LEFT JOIN sk_vat v ON v.ico = r.ico
    LEFT JOIN sk_tax t ON t.ico = r.ico";

pub(crate) async fn search(
    pool: &sqlx::PgPool,
    search: &crate::modules::companies::search::CompanySearch,
) -> Result<Vec<CompanySuggestion>, Status> {
    let mut query = sqlx::QueryBuilder::new(SELECT);
    query.push(" WHERE r.removed_on IS NULL AND r.terminated_on IS NULL AND ");
    search.push_filter(&mut query, "r.name_search", &["r.ico"]);
    query.push(" ORDER BY ");
    search.push_rank(&mut query, "r.name_search", &["r.ico"]);
    query.push(", r.name, r.rpo_id LIMIT 20");
    let rows = query.build().fetch_all(pool).await.map_err(unavailable)?;
    rows.iter().map(suggestion).collect()
}

/// Reviewed supplier intake requires exactly one current, readable RPO
/// record. Never pick the first search result or use a partial export.
pub(crate) async fn supplier(pool: &sqlx::PgPool, ico: &str) -> Result<Option<CompanySuggestion>, Status> {
    if ico.len() != 8 || !ico.bytes().all(|c| c.is_ascii_digit()) {
        return Ok(None);
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{SELECT} WHERE r.ico = $1 AND r.removed_on IS NULL AND r.terminated_on IS NULL
          AND EXISTS (SELECT 1 FROM sk_sync WHERE feed = 'rpo' AND full_export_on IS NOT NULL)
          LIMIT 2"
    )))
    .bind(ico)
    .fetch_all(pool)
    .await
    .map_err(unavailable)?;
    let [row] = rows.as_slice() else { return Ok(None) };
    if !row.try_get::<bool, _>("parsed").map_err(crate::error::internal)?
        || row.try_get::<Option<&str>, _>("name").map_err(crate::error::internal)?
            .is_none_or(|name| name.trim().is_empty())
    {
        return Ok(None);
    }
    suggestion(row).map(Some)
}

/// Whether the first full RPO export has been loaded; before that an empty search means
/// "not synchronized yet", not "no such company".
pub(crate) async fn ready(pool: &sqlx::PgPool) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sk_sync WHERE feed = 'rpo' AND full_export_on IS NOT NULL)",
    )
    .fetch_one(pool)
    .await
    .map_err(unavailable)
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
        .map_err(unavailable)?;
    row.as_ref().map(suggestion).transpose()
}

/// A missing tax list must not look like a revoked identifier.
pub(crate) async fn tax_feeds_ready(pool: &sqlx::PgPool) -> Result<(bool, bool), Status> {
    sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM sk_sync WHERE feed = 'tax' AND succeeded_at IS NOT NULL),
                EXISTS (SELECT 1 FROM sk_sync WHERE feed = 'vat' AND succeeded_at IS NOT NULL)",
    )
    .fetch_one(pool)
    .await
    .map_err(unavailable)
}

/// Omit removed records. A present but unreadable entry keeps its key so
/// synchronization can leave the last confirmed directory state alone.
pub(crate) async fn refresh_details(pool: &sqlx::PgPool, ids: &[i64]) -> Result<Vec<CompanySuggestion>, Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{SELECT} WHERE r.rpo_id = ANY($1) AND r.removed_on IS NULL"
    )))
    .bind(ids)
    .fetch_all(pool)
    .await
    .map_err(unavailable)?;
    rows.iter().map(|row| {
        if row.try_get::<bool, _>("parsed").map_err(crate::error::internal)?
            && row.try_get::<Option<&str>, _>("name").map_err(crate::error::internal)?.is_some()
            && row.try_get::<Option<&str>, _>("ico").map_err(crate::error::internal)?.is_some()
        {
            return suggestion(row);
        }
        let id: i64 = row.try_get("rpo_id").map_err(crate::error::internal)?;
        Ok(CompanySuggestion {
            key: Some(CompanyKey { source: CompanySource::SlovakRpo.into(), id: id.to_string() }),
            details: None,
        })
    }).collect()
}

/// The data database could not be read; the company field shows it as unavailable.
fn unavailable(error: sqlx::Error) -> Status {
    tracing::error!(%error, "Slovak company register cannot be read");
    crate::i18n::status(tonic::Code::Unavailable, "server-company-register-unavailable")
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

/// `None` while no profile enables the module. An unreachable data database is reported as
/// a state, not an error, so the admin sees it.
pub(crate) async fn status(
    accounting: &sqlx::PgPool,
    data: &sqlx::PgPool,
    show_errors: bool,
) -> Result<Option<common::proto::kompress::backup::CompanySyncStatus>, sqlx::Error> {
    use common::proto::kompress::backup::{CompanySyncState, CompanySyncStatus};
    if !crate::catalog::repo::profile_modules::any_profile_selects(accounting, MODULE)
        .await?
    {
        return Ok(None);
    }
    Ok(Some(feeds_status(data, show_errors).await.unwrap_or_else(|error| {
        tracing::error!(%error, "Failed to read Slovak company sync status");
        CompanySyncStatus {
            state: CompanySyncState::Unavailable.into(),
            error: if show_errors { error.to_string() } else { String::new() },
            ..Default::default()
        }
    })))
}

async fn feeds_status(
    pool: &sqlx::PgPool,
    show_errors: bool,
) -> Result<common::proto::kompress::backup::CompanySyncStatus, sqlx::Error> {
    use common::proto::kompress::backup::{CompanyFeed, CompanyFeedProgress, CompanyFeedStatus, CompanySyncStatus, CompanySyncStep, CompanyUnreadableRecord};
    let rows = sqlx::query("SELECT feed, applied_through, full_export_on, succeeded_at, failed_at, error,
            records, lookup_rows, removed, unnamed, unreadable, invalid, ambiguous,
            started_at, progress_at, progress_step, progress_done, progress_total
        FROM sk_sync")
        .fetch_all(pool).await?;
    let mut feeds = Vec::new();
    let mut health = Vec::new();
    let mut through = None;
    let mut unreadable = 0;
    for (name, feed) in [("rpo", CompanyFeed::Rpo), ("vat", CompanyFeed::Vat), ("tax", CompanyFeed::Tax)] {
        let mut status = CompanyFeedStatus { feed: feed.into(), ..Default::default() };
        let mut succeeded = None;
        let mut failed = None;
        let mut activity = None;
        if let Some(row) = rows.iter().find(|row| row.get::<String, _>("feed") == name) {
            let date = |column: &str| -> Result<Option<jiff::civil::Date>, sqlx::Error> {
                Ok(row.try_get::<Option<jiff_sqlx::Date>, _>(column)?.map(|date| date.to_jiff()))
            };
            let timestamp = |column: &str| -> Result<Option<jiff::Timestamp>, sqlx::Error> {
                Ok(row.try_get::<Option<jiff_sqlx::Timestamp>, _>(column)?.map(|at| at.to_jiff()))
            };
            let data_date = date("applied_through")?;
            if feed == CompanyFeed::Rpo { through = data_date; }
            status.data_date = data_date.map(|date| date.to_string()).unwrap_or_default();
            status.full_export_on = date("full_export_on")?.map(|date| date.to_string()).unwrap_or_default();
            succeeded = timestamp("succeeded_at")?;
            failed = timestamp("failed_at")?;
            // `started_at` is set for the whole attempt; progress may not have been reported yet.
            activity = timestamp("progress_at")?.or(timestamp("started_at")?);
            status.succeeded_at = succeeded.map(|at| at.to_string());
            status.failed_at = failed.map(|at| at.to_string());
            if show_errors { status.error = row.try_get("error")?; }
            status.records = row.try_get("records")?;
            status.lookup_rows = row.try_get("lookup_rows")?;
            status.removed = row.try_get("removed")?;
            status.unnamed = row.try_get("unnamed")?;
            status.unreadable = row.try_get("unreadable")?;
            if feed == CompanyFeed::Rpo && show_errors && status.unreadable > 0 {
                let rows = sqlx::query(
                    "SELECT rpo_id, exported_on, parse_error FROM sk_registry WHERE parse_error IS NOT NULL ORDER BY rpo_id LIMIT 50",
                )
                .fetch_all(pool)
                .await?;
                status.unreadable_records = rows
                    .iter()
                    .map(|row| -> Result<_, sqlx::Error> {
                        Ok(CompanyUnreadableRecord {
                            rpo_id: row.try_get("rpo_id")?,
                            exported_on: row.try_get::<jiff_sqlx::Date, _>("exported_on")?.to_jiff().to_string(),
                            error: row.try_get("parse_error")?,
                        })
                    })
                    .collect::<Result<_, _>>()?;
            }
            status.invalid = row.try_get("invalid")?;
            status.ambiguous = row.try_get("ambiguous")?;
            if let Some(step) = row.try_get::<Option<String>, _>("progress_step")? {
                let step = step.parse::<sync::SyncStep>().map_err(|error| sqlx::Error::Decode(error.into()))?;
                let step = match step {
                    sync::SyncStep::FullExport => CompanySyncStep::FullExport,
                    sync::SyncStep::DailyFiles => CompanySyncStep::DailyFiles,
                    sync::SyncStep::TaxList => CompanySyncStep::TaxList,
                };
                status.progress = Some(CompanyFeedProgress {
                    step: step.into(),
                    done: u32::try_from(row.try_get::<i32, _>("progress_done")?).map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
                    total: u32::try_from(row.try_get::<i32, _>("progress_total")?).map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
                    started_at: timestamp("started_at")?.map(|at| at.to_string()).unwrap_or_default(),
                });
            }
        }
        unreadable += status.unreadable;
        health.push(FeedHealth { succeeded, failed, activity });
        feeds.push(status);
    }
    let now = jiff::Zoned::now();
    let error = health
        .iter()
        .zip(&feeds)
        .find(|(feed, _)| feed.has_failed())
        .map(|(_, status)| status.error.clone())
        .unwrap_or_default();
    Ok(CompanySyncStatus {
        state: state(&health, through, unreadable, now.timestamp(), now.date(), jiff::Span::new().days(2)).into(),
        feeds,
        last_activity_at: health.iter().filter_map(|feed| feed.activity).max().map(|at| at.to_string()),
        error,
    })
}

