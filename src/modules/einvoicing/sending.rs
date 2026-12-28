//! An invoice or an answer is reserved durably before calling the provider.
//! While that call is alive nobody else may take it up. A reservation nobody
//! works on any more, for example after a restart, has lost its answer.
use std::{
    collections::BTreeSet,
    sync::{Mutex, PoisonError},
};
use uuid::Uuid;

static ACTIVE: Mutex<BTreeSet<Uuid>> = Mutex::new(BTreeSet::new());

pub(crate) struct Guard(Uuid);

impl Guard {
    pub fn start(id: Uuid) -> Self {
        ACTIVE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id);
        Self(id)
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        ACTIVE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}

pub(super) fn active(id: Uuid) -> bool {
    ACTIVE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&id)
}
