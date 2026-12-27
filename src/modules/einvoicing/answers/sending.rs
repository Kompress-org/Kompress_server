//! An answer is reserved durably before calling the provider. While that
//! call is alive a second window must not be able to resolve it manually.
use std::{
    collections::BTreeSet,
    sync::{Mutex, PoisonError},
};
use uuid::Uuid;

static ACTIVE: Mutex<BTreeSet<Uuid>> = Mutex::new(BTreeSet::new());

pub(super) struct Guard(Uuid);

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
