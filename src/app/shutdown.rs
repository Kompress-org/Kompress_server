//! Stops the server in a bounded time.
//!
//! tonic frees the port as soon as it is told to stop and then waits for every
//! open call, for as long as it takes. Another server may run on that port by
//! then, so this one must not stay behind it.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

/// How long the open calls may take to end, and then the search indexer.
const LIMIT: Duration = Duration::from_secs(30);

/// Whether the server is stopping, shared by everything that runs in it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Shutdown(Arc<watch::Sender<bool>>);

impl Shutdown {
    pub(crate) fn begin(&self) {
        self.0.send_replace(true);
    }

    /// Returns once the server is stopping, at once when it already is.
    pub(crate) async fn begun(&self) {
        // Fails only without a sender, and `self` holds it.
        let _ = self.0.subscribe().wait_for(|stopping| *stopping).await;
    }

    /// For work that has no end of its own, such as following changes for as
    /// long as a client watches them. It is dropped when the server stops, and
    /// the stream that it feeds ends with it.
    pub(crate) fn spawn(&self, work: impl Future<Output = ()> + Send + 'static) -> JoinHandle<()> {
        let shutdown = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = shutdown.begun() => {}
                () = work => {}
            }
        })
    }

    /// Waits for `work`, but no longer than [`LIMIT`] once the server is
    /// stopping. `None` when the time ran out.
    pub(crate) async fn finish<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            result = work => Some(result),
            () = async {
                self.begun().await;
                tokio::time::sleep(LIMIT).await;
            } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Instant, sleep};

    #[tokio::test(start_paused = true)]
    async fn endless_work_ends_when_the_server_stops() {
        let shutdown = Shutdown::default();
        let (sender, mut stream) = tokio::sync::mpsc::channel::<()>(1);
        let work = shutdown.spawn(async move {
            sender.closed().await;
        });
        sleep(Duration::from_secs(3600)).await;
        assert!(!work.is_finished());

        let stopped = Instant::now();
        shutdown.begin();
        assert_eq!(stream.recv().await, None);
        work.await.unwrap();
        assert!(stopped.elapsed() < Duration::from_secs(1));

        // Work that starts too late ends as well.
        shutdown.spawn(std::future::pending()).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_open_call_holds_the_server_only_up_to_the_limit() {
        let shutdown = Shutdown::default();
        let stopped = async {
            sleep(Duration::from_secs(3600)).await;
            shutdown.begin();
            Instant::now()
        };
        let (finished, stopped) = tokio::join!(
            async {
                (
                    shutdown.finish(std::future::pending::<()>()).await,
                    Instant::now(),
                )
            },
            stopped
        );
        assert_eq!(finished.0, None);
        assert_eq!((finished.1 - stopped).as_secs(), LIMIT.as_secs());

        let short = async {
            sleep(LIMIT / 2).await;
            "done"
        };
        assert_eq!(shutdown.finish(short).await, Some("done"));
    }
}
