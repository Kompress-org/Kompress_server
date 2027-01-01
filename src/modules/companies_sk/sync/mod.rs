mod rpo;
mod tax;

use anyhow::{Context, Result};
use quick_xml::{escape::resolve_xml_entity, events::BytesRef};
use reqwest::Client;
use sqlx::{PgConnection, PgPool};
use std::{
    fs::File,
    io::{Seek, Write},
    time::{Duration, Instant},
};

const CHECK_EVERY: Duration = Duration::from_secs(300);
const SYNC_EVERY: Duration = Duration::from_secs(3600);

#[derive(Clone, Copy, Debug, strum::IntoStaticStr)]
enum Feed {
    #[strum(serialize = "rpo")]
    Rpo,
    #[strum(serialize = "vat")]
    Vat,
    #[strum(serialize = "tax")]
    Tax,
}
impl Feed {
    fn as_str(self) -> &'static str {
        self.into()
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::IntoStaticStr)]
#[strum(parse_err_ty = anyhow::Error, parse_err_fn = unknown_step)]
pub(super) enum SyncStep {
    #[strum(serialize = "full_export")]
    FullExport,
    #[strum(serialize = "daily_files")]
    DailyFiles,
    #[strum(serialize = "tax_list")]
    TaxList,
}
impl SyncStep {
    pub(super) fn as_str(self) -> &'static str {
        self.into()
    }
}
fn unknown_step(text: &str) -> anyhow::Error {
    anyhow::anyhow!("Unknown company sync step: {text}")
}
async fn progress(pool: &PgPool, feed: Feed, step: SyncStep, done: i32, total: i32) {
    if let Err(error) = sqlx::query("INSERT INTO sk_sync (feed, progress_step, progress_done, progress_total) VALUES ($1, $2, $3, $4) ON CONFLICT (feed) DO UPDATE SET progress_step = EXCLUDED.progress_step, progress_done = EXCLUDED.progress_done, progress_total = EXCLUDED.progress_total, progress_at = now()")
        .bind(feed.as_str()).bind(step.as_str()).bind(done).bind(total).execute(pool).await
    {
        tracing::error!(feed = feed.as_str(), %error, "Failed to store company sync progress");
    }
}
async fn idle(pool: &PgPool, feed: Feed) {
    if let Err(error) = sqlx::query("UPDATE sk_sync SET progress_step = NULL, progress_done = 0, progress_total = 0, started_at = NULL, progress_at = NULL WHERE feed = $1")
        .bind(feed.as_str()).execute(pool).await
    {
        tracing::error!(feed = feed.as_str(), %error, "Failed to clear company sync progress");
    }
}
/// `accounting` says whether any profile enables the module; everything else is in `data`.
pub(crate) fn spawn(accounting: PgPool, data: PgPool, updates: std::sync::Arc<tokio::sync::Notify>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client = match common::http_client::builder()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(120))
            .user_agent("kompress company sync")
            .build()
        {
            Ok(client) => client,
            Err(error) => {
                tracing::error!(%error, "Failed to create company sync client");
                return;
            }
        };
        // Checking often notices a newly enabled module soon; downloads still happen hourly.
        let mut last_run: Option<Instant> = None;
        loop {
            if last_run.is_none_or(|at| at.elapsed() >= SYNC_EVERY) {
                match run(&accounting, &data, &client).await {
                    Ok(true) => {
                        updates.notify_one();
                        last_run = Some(Instant::now());
                    }
                    Ok(false) => {}
                    Err(error) => tracing::error!(%error, "Company synchronization failed"),
                }
            }
            tokio::time::sleep(CHECK_EVERY).await;
        }
    })
}

/// Returns whether a synchronization ran: false while no profile enables the module or
/// another server holds the lock.
async fn run(accounting: &PgPool, pool: &PgPool, client: &Client) -> Result<bool> {
    if !crate::catalog::repo::profile_modules::any_profile_selects(accounting, "companies_sk")
        .await?
    {
        return Ok(false);
    }
    let prepared = crate::data_db::prepare(accounting, pool).await;
    let mut connection = match pool.acquire().await {
        Ok(connection) => connection,
        Err(error) => return Err(prepared.err().unwrap_or_else(|| error.into())),
    };
    // In the data database, so servers sharing it never sync at the same time.
    const LOCK: i64 = 0x6b6f6d705f736b;
    // Close even if cancellation happens while acquiring the session lock.
    connection.close_on_drop();
    if !sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
        .bind(LOCK)
        .fetch_one(&mut *connection)
        .await?
    {
        return Ok(false);
    }
    for feed in [Feed::Rpo, Feed::Vat, Feed::Tax] {
        idle(pool, feed).await;
    }
    // Holding the lock, so no other server is syncing: show the reason on every feed instead
    // of leaving an interrupted attempt that looks stuck.
    if let Err(error) = prepared {
        for feed in [Feed::Rpo, Feed::Vat, Feed::Tax] {
            if let Err(status) = failure(&mut connection, feed, &error).await {
                tracing::error!(feed = feed.as_str(), %status, "Failed to store company feed status");
            }
        }
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(LOCK)
            .execute(&mut *connection)
            .await?;
        return Err(error);
    }
    for feed in [Feed::Rpo, Feed::Vat, Feed::Tax] {
        if let Err(error) = sqlx::query("INSERT INTO sk_sync (feed, started_at) VALUES ($1, now()) ON CONFLICT (feed) DO UPDATE SET started_at = now()")
            .bind(feed.as_str()).execute(pool).await
        {
            tracing::error!(feed = feed.as_str(), %error, "Failed to store company sync start");
        }
        let result = match feed {
            Feed::Rpo => rpo::sync(pool, &mut connection, client).await,
            _ => tax::sync(pool, &mut connection, client, feed).await,
        };
        let status = match result {
            Ok(()) => success(&mut connection, feed).await,
            Err(error) => {
                tracing::error!(feed = feed.as_str(), %error, "Company feed synchronization failed");
                failure(&mut connection, feed, &error).await
            }
        };
        idle(pool, feed).await;
        if let Err(error) = status {
            tracing::error!(feed = feed.as_str(), %error, "Failed to store company feed status");
        }
    }
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(LOCK)
        .execute(&mut *connection)
        .await?;
    Ok(true)
}
async fn failure(connection: &mut PgConnection, feed: Feed, error: &anyhow::Error) -> Result<()> {
    sqlx::query("INSERT INTO sk_sync (feed, failed_at, error) VALUES ($1, now(), $2) ON CONFLICT (feed) DO UPDATE SET failed_at = now(), error = EXCLUDED.error")
        .bind(feed.as_str()).bind(format!("{error:#}").chars().take(2000).collect::<String>()).execute(connection).await?;
    Ok(())
}
async fn success(connection: &mut PgConnection, feed: Feed) -> Result<()> {
    sqlx::query("INSERT INTO sk_sync (feed, succeeded_at, error) VALUES ($1, now(), '') ON CONFLICT (feed) DO UPDATE SET succeeded_at = now(), error = ''").bind(feed.as_str()).execute(connection).await?;
    Ok(())
}
/// Appends the character that `&amp;` or `&#381;` stands for.
fn push_reference(text: &mut String, reference: &BytesRef<'_>) -> Result<()> {
    match reference.resolve_char_ref()? {
        Some(character) => text.push(character),
        None => text.push_str(
            resolve_xml_entity(reference)
                .with_context(|| format!("Unknown XML entity {}", &**reference))?,
        ),
    }
    Ok(())
}
async fn download(client: &Client, url: &str) -> Result<File> {
    response_file(client.get(url).send().await?).await
}
pub(crate) async fn response_file(response: reqwest::Response) -> Result<File> {
    let mut response = response.error_for_status()?;
    let mut file = tempfile::tempfile()?;
    while let Some(chunk) = response.chunk().await? {
        file.write_all(&chunk)?;
    }
    file.rewind()?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sync_step_text_round_trip() {
        for step in [SyncStep::FullExport, SyncStep::DailyFiles, SyncStep::TaxList] {
            assert_eq!(step.as_str().parse::<SyncStep>().unwrap(), step);
        }
        let error = "unknown".parse::<SyncStep>().unwrap_err();
        assert_eq!(error.to_string(), "Unknown company sync step: unknown");
        assert!("".parse::<SyncStep>().is_err());
    }
}
