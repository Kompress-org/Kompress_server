//! Notices that PostgreSQL sends on commit. It delivers one only to those who
//! listen at that moment, so a reader catches up by itself after every
//! [`Notices::reconnect`].

use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgListener, PgNotification, PgPoolOptions};
use tokio::time::sleep;

/// Before another attempt when the database does not answer.
pub(crate) const PAUSE: Duration = Duration::from_secs(5);

pub(crate) struct Notices {
    connections: PgPool,
    channels: &'static [&'static str],
    listener: Option<PgListener>,
}

impl Notices {
    /// Does not connect yet. LISTEN holds a connection for its lifetime, so
    /// this one stays out of `pool` and leaves it to the application.
    pub(crate) fn new(pool: &PgPool, channels: &'static [&'static str]) -> Self {
        let connections = PgPoolOptions::new()
            .max_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .connect_lazy_with((*pool.connect_options()).clone());
        Self {
            connections,
            channels,
            listener: None,
        }
    }

    /// One attempt to connect and listen.
    pub(crate) async fn connect(&mut self) -> Result<(), sqlx::Error> {
        let mut listener = PgListener::connect_with(&self.connections).await?;
        // sqlx would reconnect by itself and repeat an I/O error, such as a
        // name that does not resolve, without a pause.
        listener.eager_reconnect(false);
        listener.listen_all(self.channels.iter().copied()).await?;
        self.listener = Some(listener);
        Ok(())
    }

    /// Tries until it listens. Any notice sent before it returns may be lost.
    pub(crate) async fn reconnect(&mut self) {
        while let Err(error) = self.connect().await {
            tracing::warn!(channels = ?self.channels, %error, "Cannot listen to the database notices; trying again");
            sleep(PAUSE).await;
        }
        tracing::info!(channels = ?self.channels, "Listening to the database notices");
    }

    /// The next notice, or `None` when nobody listens any more.
    pub(crate) async fn next(&mut self) -> Option<PgNotification> {
        match self.listener.as_mut()?.try_recv().await {
            Ok(Some(notice)) => return Some(notice),
            Ok(None) => tracing::warn!(channels = ?self.channels, "Lost the database notices"),
            Err(error) => tracing::warn!(channels = ?self.channels, %error, "Lost the database notices"),
        }
        self.listener = None;
        None
    }
}

/// Breaks every listening connection to the database of `pool`, as a restart of
/// PostgreSQL does.
#[cfg(test)]
pub(crate) async fn break_listeners(pool: &PgPool) {
    let broken: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE datname = current_database() AND pid <> pg_backend_pid() AND query LIKE 'LISTEN %'",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(!broken.is_empty(), "nobody was listening");
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    const SOON: Duration = Duration::from_secs(10);

    #[sqlx::test(migrations = false)]
    async fn a_lost_connection_is_reported_and_listens_again(pool: PgPool) {
        let notify = async |payload: &str| {
            sqlx::query("SELECT pg_notify('test_notices', $1)")
                .bind(payload)
                .execute(&pool)
                .await
                .unwrap();
        };
        let mut notices = Notices::new(&pool, &["test_notices"]);
        assert!(notices.next().await.is_none(), "nobody listens yet");

        notices.reconnect().await;
        notify("before").await;
        let before = timeout(SOON, notices.next()).await.unwrap().unwrap();
        assert_eq!(before.payload(), "before");

        break_listeners(&pool).await;
        assert!(timeout(SOON, notices.next()).await.unwrap().is_none());
        notify("while nobody listened").await;

        timeout(SOON, notices.reconnect()).await.unwrap();
        notify("after").await;
        let after = timeout(SOON, notices.next()).await.unwrap().unwrap();
        assert_eq!(after.payload(), "after");
    }
}
