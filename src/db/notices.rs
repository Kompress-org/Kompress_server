//! Notices that PostgreSQL sends on commit. It delivers one only to those who
//! listen at that moment, so a reader catches up by itself after every
//! [`Notices::reconnect`].

use std::fmt::Display;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgListener, PgNotification, PgPoolOptions};
use tokio::time::{Instant, sleep};

const FIRST_PAUSE: Duration = Duration::from_millis(500);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

pub(crate) struct Notices {
    connections: PgPool,
    channels: &'static [&'static str],
    listener: Option<(PgListener, Instant)>,
    /// Before the next attempt to connect.
    pause: Duration,
}

impl Notices {
    /// Does not connect yet. LISTEN holds a connection for its lifetime, so
    /// this one stays out of `pool` and leaves it to the application.
    pub(crate) fn new(pool: &PgPool, channels: &'static [&'static str]) -> Self {
        let connections = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy_with((*pool.connect_options()).clone());
        Self {
            connections,
            channels,
            listener: None,
            pause: Duration::ZERO,
        }
    }

    /// One attempt to connect and listen.
    pub(crate) async fn connect(&mut self) -> Result<(), sqlx::Error> {
        let mut listener = PgListener::connect_with(&self.connections).await?;
        // sqlx would reconnect inside `try_recv` and repeat an I/O error, such
        // as a name that does not resolve or a missing socket, without a pause.
        listener.eager_reconnect(false);
        listener.listen_all(self.channels.iter().copied()).await?;
        self.listener = Some((listener, Instant::now()));
        Ok(())
    }

    /// Tries until it listens. Any notice sent before it returns may be lost.
    /// Dropping it ends the attempts, also in the middle of a pause.
    pub(crate) async fn reconnect(&mut self) {
        loop {
            sleep(self.pause).await;
            match self.connect().await {
                Ok(()) => return,
                Err(error) => self.lost(&error),
            }
        }
    }

    /// The next notice, or `None` when nobody listens any more.
    pub(crate) async fn next(&mut self) -> Option<PgNotification> {
        let (listener, _) = self.listener.as_mut()?;
        match listener.try_recv().await {
            Ok(Some(notice)) => return Some(notice),
            Ok(None) => self.lost(&"the connection was closed"),
            Err(error) => self.lost(&error),
        }
        None
    }

    /// Gives up the connection. A reader that could not catch up calls this as
    /// well, to start over. The pauses double until a connection lasts, so one
    /// that breaks right after it opens is not reopened in a tight loop.
    pub(crate) fn lost(&mut self, reason: &dyn Display) {
        let lasted = self
            .listener
            .take()
            .is_some_and(|(_, since)| since.elapsed() >= LONGEST_PAUSE);
        self.pause = if lasted {
            FIRST_PAUSE
        } else {
            (self.pause * 2).clamp(FIRST_PAUSE, LONGEST_PAUSE)
        };
        tracing::warn!(
            channels = ?self.channels,
            %reason,
            pause = ?self.pause,
            "Lost the database notices; reconnecting"
        );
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
    use sqlx::postgres::PgConnectOptions;
    use tokio::time::timeout;

    const SOON: Duration = Duration::from_secs(10);

    /// A missing socket fails at once with an I/O error, like a name that does
    /// not resolve.
    fn unreachable() -> Notices {
        let pool = PgPoolOptions::new().connect_lazy_with(
            PgConnectOptions::new_without_pgpass().socket("/nonexistent/kompress-notices"),
        );
        Notices::new(&pool, &["test_notices"])
    }

    #[tokio::test]
    async fn pauses_double_up_to_the_longest_one() {
        let mut notices = unreachable();
        let pauses = (0..8)
            .map(|_| {
                notices.lost(&"test");
                notices.pause.as_millis()
            })
            .collect::<Vec<_>>();
        assert_eq!(pauses, [500, 1000, 2000, 4000, 8000, 16000, 30000, 30000]);
    }

    /// The paused clock moves only while the task sleeps, so a loop without
    /// pauses would never get here.
    #[tokio::test(start_paused = true)]
    async fn an_unreachable_database_is_tried_again_only_after_a_pause() {
        let mut notices = unreachable();
        assert!(matches!(notices.connect().await, Err(sqlx::Error::Io(_))));
        let started = Instant::now();
        // 0.5 + 1 + 2 + 4 + 8 seconds of pauses, then the time is up in the next one.
        assert!(
            timeout(Duration::from_secs(20), notices.reconnect())
                .await
                .is_err()
        );
        assert_eq!(started.elapsed().as_secs(), 20);
        assert_eq!(notices.pause, Duration::from_secs(16));
    }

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
