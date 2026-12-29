//! Drain requests before background work. A request can still need the indexer.
//! Never take either read lock twice. A queued writer would block the second read.

mod layer;
#[cfg(test)]
mod tests;

pub(crate) use layer::PauseLayer;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedRwLockWriteGuard, RwLock, RwLockReadGuard, watch};
use tonic::Status;
use uuid::Uuid;

const START_WAIT: Duration = Duration::from_secs(120);

#[derive(Default)]
pub(crate) struct SetupPause {
    setups: Arc<Mutex<()>>,
    requests: Arc<RwLock<()>>,
    steps: Arc<RwLock<()>>,
    current: watch::Sender<Option<Announcement>>,
}

#[derive(Clone, Default)]
pub(crate) struct StartedBy {
    pub(crate) administrator: Option<String>,
    pub(crate) session: Option<Uuid>,
}

#[derive(Clone)]
pub(crate) struct Announcement {
    pub(crate) by: StartedBy,
    pub(crate) since: jiff::Timestamp,
}

struct Announced(watch::Sender<Option<Announcement>>);

impl Drop for Announced {
    fn drop(&mut self) {
        self.0.send_replace(None);
    }
}

// Drop in this order even if the caller leaves while we wait for a lock.
struct Guards {
    _announcement: Announced,
    steps: Option<OwnedRwLockWriteGuard<()>>,
    requests: Option<OwnedRwLockWriteGuard<()>>,
    _setup: OwnedMutexGuard<()>,
}

#[derive(Clone)]
pub(crate) struct Working {
    _guards: Arc<Guards>,
}

impl Working {
    // A database problem must not keep the whole server paused. Keep trying
    // to cancel the transaction even after everyone else has resumed.
    pub(crate) fn cancel_in_background(&self, cancel: impl Future<Output = ()> + Send + 'static) {
        let working = self.clone();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        tokio::spawn(async move {
            tokio::pin!(cancel);
            if tokio::time::timeout_at(deadline, &mut cancel)
                .await
                .is_err()
            {
                drop(working);
                cancel.await;
            }
        });
    }
}

impl SetupPause {
    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<Announcement>> {
        self.current.subscribe()
    }

    pub(crate) async fn step(&self) -> RwLockReadGuard<'_, ()> {
        self.steps.read().await
    }

    pub(crate) async fn begin(&self, by: StartedBy) -> Result<Working, Status> {
        let setup = self.setups.clone().lock_owned().await;
        let mut guards = Guards {
            _announcement: Announced(self.current.clone()),
            steps: None,
            requests: None,
            _setup: setup,
        };
        self.current.send_replace(Some(Announcement {
            by,
            since: jiff::Timestamp::now(),
        }));
        tokio::time::timeout(START_WAIT, async {
            guards.requests = Some(self.requests.clone().write_owned().await);
            guards.steps = Some(self.steps.clone().write_owned().await);
        })
        .await
        .map_err(|_| crate::error::setup_not_started())?;
        Ok(Working {
            _guards: Arc::new(guards),
        })
    }
}
