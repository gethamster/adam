//! Process-local ownership and interruption guards for the one inbox reader.
use super::InboxState;
use parking_lot::Mutex;
use std::sync::Arc;
use tokio::sync::{MutexGuard, Notify};

const INTERRUPTED: &str = "Session inbox source classification was interrupted.";

pub(super) struct Driver<'a> {
    _permit: MutexGuard<'a, ()>,
    state: Arc<Mutex<InboxState>>,
    wake: Arc<Notify>,
}
impl<'a> Driver<'a> {
    pub(super) fn new(
        permit: MutexGuard<'a, ()>,
        state: Arc<Mutex<InboxState>>,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            _permit: permit,
            state,
            wake,
        }
    }
}
impl Drop for Driver<'_> {
    fn drop(&mut self) {
        {
            let mut state = self.state.lock();
            if state.classifying {
                state.failure.get_or_insert_with(|| INTERRUPTED.into());
                state.classifying = false;
            }
        }
        self.wake.notify_waiters();
    }
}

pub(super) struct Classification {
    state: Arc<Mutex<InboxState>>,
    wake: Arc<Notify>,
    finished: bool,
}
impl Classification {
    pub(super) fn new(state: Arc<Mutex<InboxState>>, wake: Arc<Notify>) -> Self {
        Self {
            state,
            wake,
            finished: false,
        }
    }
    pub(super) fn finish(&mut self) {
        self.finished = true;
    }
}
impl Drop for Classification {
    fn drop(&mut self) {
        {
            let mut state = self.state.lock();
            if !self.finished {
                state.failure.get_or_insert_with(|| INTERRUPTED.into());
            }
            state.classifying = false;
        }
        self.wake.notify_waiters();
    }
}

pub(super) struct Release {
    state: Arc<Mutex<InboxState>>,
    wake: Arc<Notify>,
}
impl Release {
    pub(super) fn new(state: Arc<Mutex<InboxState>>, wake: Arc<Notify>) -> Self {
        Self { state, wake }
    }
}
impl Drop for Release {
    fn drop(&mut self) {
        self.state.lock().releasing = false;
        self.wake.notify_waiters();
    }
}
