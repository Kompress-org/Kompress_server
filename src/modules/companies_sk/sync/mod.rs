mod rpo;
mod tax;

use anyhow::Result;
use reqwest::Client;
use sqlx::{PgConnection, PgPool};
use std::{
    fs::File,
    io::{Seek, Write},
    time::Duration,
};

#[derive(Clone, Copy, Debug)]
enum Feed {
    Rpo,
    Vat,
    Tax,
}
impl Feed {
    fn as_str(self) -> &'static str {
        match self {
            Self::Rpo => "rpo",
            Self::Vat => "vat",
            Self::Tax => "tax",
        }
    }
}
pub(crate) fn spawn(pool: PgPool) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client = match Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(120))
            .user_agent("komp-ac company sync")
            .build()
        {
            Ok(client) => client,
            Err(error) => {
                tracing::error!(%error, "Failed to create company sync client");
                return;
            }
        };
        loop {
            if let Err(error) = run(&pool, &client).await {
                tracing::error!(%error, "Company synchronization failed");
            }
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
    })
}

async fn run(pool: &PgPool, client: &Client) -> Result<()> {
    let mut connection = pool.acquire().await?;
    if !sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_modules WHERE module_id = 'companies_sk')",
    )
    .fetch_one(&mut *connection)
    .await?
    {
        return Ok(());
    }
    const LOCK: i64 = 0x6b6f6d705f736b;
    // Close even if cancellation happens while acquiring the session lock.
    connection.close_on_drop();
    if !sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
        .bind(LOCK)
        .fetch_one(&mut *connection)
        .await?
    {
        return Ok(());
    }
    for feed in [Feed::Rpo, Feed::Vat, Feed::Tax] {
        let result = match feed {
            Feed::Rpo => rpo::sync(&mut connection, client).await,
            _ => tax::sync(&mut connection, client, feed).await,
        };
        let status = match result {
            Ok(()) => success(&mut connection, feed).await,
            Err(error) => {
                tracing::error!(feed = feed.as_str(), %error, "Company feed synchronization failed");
                sqlx::query("INSERT INTO sk_sync (feed, failed_at, error) VALUES ($1, now(), $2) ON CONFLICT (feed) DO UPDATE SET failed_at = now(), error = EXCLUDED.error")
                    .bind(feed.as_str()).bind(format!("{error:#}").chars().take(2000).collect::<String>()).execute(&mut *connection).await.map(|_| ()).map_err(Into::into)
            }
        };
        if let Err(error) = status {
            tracing::error!(feed = feed.as_str(), %error, "Failed to store company feed status");
        }
    }
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(LOCK)
        .execute(&mut *connection)
        .await?;
    Ok(())
}
async fn success(connection: &mut PgConnection, feed: Feed) -> Result<()> {
    sqlx::query("INSERT INTO sk_sync (feed, succeeded_at, error) VALUES ($1, now(), '') ON CONFLICT (feed) DO UPDATE SET succeeded_at = now(), error = ''").bind(feed.as_str()).execute(connection).await?;
    Ok(())
}
async fn download(client: &Client, url: &str) -> Result<File> {
    response_file(client.get(url).send().await?).await
}
async fn response_file(response: reqwest::Response) -> Result<File> {
    let mut response = response.error_for_status()?;
    let mut file = tempfile::tempfile()?;
    while let Some(chunk) = response.chunk().await? {
        file.write_all(&chunk)?;
    }
    file.rewind()?;
    Ok(file)
}
