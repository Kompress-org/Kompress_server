//! Czech companies served from the local ČSÚ RES mirror and ARES changes.
pub(crate) mod sync;
use common::proto::kompress::companies::{CompanyDetails, CompanyKey, CompanySource, CompanyStatus, CompanySuggestion};
use sqlx::Row;
use tonic::Status;
use super::companies::sync_state::{FeedHealth, state};

pub(crate) const CAPABILITY: super::companies::CompaniesCapability =
    super::companies::CompaniesCapability(super::companies::RegistryProvider::Cz);
pub(crate) const MODULE: &str = "companies_cz";

/// Sync and interactive lookups share the same ARES company request budget.
pub(crate) async fn wait_for_ares() {
    use tokio::time::{Duration, Instant, sleep_until};

    static NEXT: tokio::sync::Mutex<Option<Instant>> = tokio::sync::Mutex::const_new(None);
    let mut next = NEXT.lock().await;
    if let Some(deadline) = *next {
        sleep_until(deadline).await;
    }
    *next = Some(Instant::now() + Duration::from_millis(250));
}

const SELECT: &str = "SELECT r.ico, r.name, r.address, r.street, r.postal_code, r.city,
        COALESCE(f.name, r.legal_form) AS legal_form, r.established_on, r.terminated_on
        FROM cz_registry r LEFT JOIN cz_legal_forms f ON f.code = r.legal_form";

pub(crate) async fn search(pool: &sqlx::PgPool, search: &super::companies::search::CompanySearch) -> Result<Vec<CompanySuggestion>, Status> {
    let mut query = sqlx::QueryBuilder::new(SELECT);
    query.push(" WHERE r.removed_on IS NULL AND r.terminated_on IS NULL AND ");
    search.push_filter(&mut query, "r.name_search", &["r.ico"]);
    query.push(" ORDER BY ");
    search.push_rank(&mut query, "r.name_search", &["r.ico"]);
    query.push(", r.name, r.ico LIMIT 20");
    let rows = query.build().fetch_all(pool).await.map_err(unavailable)?;
    rows.iter().map(suggestion).collect()
}
/// The details a suggestion showed, so picking it confirms what the user saw.
pub(crate) async fn detail(pool: &sqlx::PgPool, ico: &str) -> Result<Option<CompanyDetails>, Status> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("{SELECT} WHERE r.ico = $1 AND r.removed_on IS NULL")))
        .bind(ico).fetch_optional(pool).await.map_err(unavailable)?;
    Ok(row.as_ref().map(suggestion).transpose()?.and_then(|suggestion| suggestion.details))
}
/// ARES change records carry DIČ. The ČSÚ full export has no such field.
pub(crate) async fn refresh_details(pool: &sqlx::PgPool, ids: &[String]) -> Result<Vec<(CompanyDetails, Option<String>)>, Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT local.*, CASE WHEN raw.payload ? 'ico' THEN raw.payload END AS ares
         FROM ({SELECT}) local JOIN cz_registry raw ON raw.ico = local.ico
         WHERE raw.ico = ANY($1) AND raw.removed_on IS NULL"
    )))
    .bind(ids)
    .fetch_all(pool)
    .await
    .map_err(unavailable)?;
    rows.iter().map(|row| {
        let mut company = suggestion(row)?.details.ok_or_else(|| crate::error::internal("Missing Czech details"))?;
        let payload: Option<serde_json::Value> = row.try_get("ares").map_err(crate::error::internal)?;
        let Some(payload) = payload else { return Ok((company, None)) };
        // Termination dates alone do not distinguish inactive companies from active ones.
        let record = common::company_registry::parse_ares(payload).map_err(crate::error::internal)?;
        if record.details.status() != CompanyStatus::Unspecified {
            company.status = record.details.status;
        }
        Ok((company, Some(record.details.vat_id)))
    }).collect()
}

pub(crate) async fn ready(pool: &sqlx::PgPool) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM cz_sync WHERE feed = 'file' AND applied_through IS NOT NULL)")
        .fetch_one(pool).await.map_err(unavailable)
}
pub(crate) async fn legal_form_name(pool: &sqlx::PgPool, code: &str) -> Result<Option<String>, Status> {
    sqlx::query_scalar("SELECT name FROM cz_legal_forms WHERE code = $1")
        .bind(code).fetch_optional(pool).await.map_err(unavailable)
}
fn unavailable(error: sqlx::Error) -> Status {
    tracing::error!(%error, "Czech company register cannot be read");
    crate::i18n::status(tonic::Code::Unavailable, "server-cz-register-unavailable")
}
fn suggestion(row: &sqlx::postgres::PgRow) -> Result<CompanySuggestion, Status> {
    let text = |name: &str| row.try_get::<String, _>(name).map_err(crate::error::internal);
    let date = |name: &str| row.try_get::<Option<jiff_sqlx::Date>, _>(name)
        .map(|date| date.map(|date| date.to_jiff().to_string()).unwrap_or_default()).map_err(crate::error::internal);
    let ico = text("ico")?;
    let terminated_on = date("terminated_on")?;
    let status = if terminated_on.is_empty() { CompanyStatus::Active } else { CompanyStatus::Terminated };
    Ok(CompanySuggestion {
        key: Some(CompanyKey { source: CompanySource::CzechAres.into(), id: ico.clone() }),
        details: Some(CompanyDetails {
            name: text("name")?, registration_number: ico, country_code: "CZ".into(),
            address: text("address")?, street: text("street")?, postal_code: text("postal_code")?, city: text("city")?,
            legal_form: text("legal_form")?, established_on: date("established_on")?, terminated_on,
            status: status.into(), ..Default::default()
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
        tracing::error!(%error, "Failed to read Czech company sync status");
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
    use common::proto::kompress::backup::{CompanyFeed, CompanyFeedProgress, CompanyFeedStatus, CompanySyncStatus, CompanySyncStep};
    let rows = sqlx::query("SELECT feed, applied_through, last_batch, succeeded_at, failed_at, error,
            records, lookup_rows, removed, started_at, progress_at, progress_step, progress_done, progress_total
        FROM cz_sync").fetch_all(pool).await?;
    let mut feeds = Vec::new();
    let mut health = Vec::new();
    let mut through = None;
    let mut file_date = None;
    for (name, feed) in [("file", CompanyFeed::CzFile), ("changes", CompanyFeed::CzChanges), ("legal_forms", CompanyFeed::CzLegalForms)] {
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
            if feed == CompanyFeed::CzChanges { through = data_date; }
            if feed == CompanyFeed::CzFile { file_date = data_date; }
            status.data_date = data_date.map(|date| date.to_string()).unwrap_or_default();
            status.last_batch = row.try_get("last_batch")?;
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
            if let Some(step) = row.try_get::<Option<String>, _>("progress_step")? {
                let step = step.parse::<sync::SyncStep>().map_err(|error| sqlx::Error::Decode(error.into()))?;
                let step = match step {
                    sync::SyncStep::CzFile => CompanySyncStep::CzFile,
                    sync::SyncStep::CzChanges => CompanySyncStep::CzChanges,
                };
                status.progress = Some(CompanyFeedProgress {
                    step: step.into(),
                    done: u32::try_from(row.try_get::<i32, _>("progress_done")?).map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
                    total: u32::try_from(row.try_get::<i32, _>("progress_total")?).map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
                    started_at: timestamp("started_at")?.map(|at| at.to_string()).unwrap_or_default(),
                });
            }
        }
        health.push(FeedHealth { succeeded, failed, activity });
        feeds.push(status);
    }
    let now = jiff::ZonedDateTime::now();
    let error = health
        .iter()
        .zip(&feeds)
        .find(|(feed, _)| feed.has_failed())
        .map(|(_, status)| status.error.clone())
        .unwrap_or_default();
    Ok(CompanySyncStatus {
        state: state(&health, through.or(file_date), 0, now.timestamp(), now.date(), jiff::Span::new().days(7)).into(),
        feeds,
        last_activity_at: health.iter().filter_map(|feed| feed.activity).max().map(|at| at.to_string()),
        error,
    })
}

