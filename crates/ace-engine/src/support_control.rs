//! Desired support state, with no media or worker ownership.
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SupportIntent {
    pub epoch: u64,
    pub running: bool,
}

pub struct SupportControl {
    pub(crate) key: (String, String),
    desired: watch::Sender<SupportIntent>,
    /// Its declaration was removed or changed: it no longer counts as declared, although its
    /// worker can still be cleaning up.
    retired: AtomicBool,
}
impl fmt::Debug for SupportControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupportControl")
            .field("intent", &self.intent())
            .finish()
    }
}
impl SupportControl {
    /// `epoch` is 1 for a new declaration; one that replaces another continues its epochs.
    pub(crate) fn new(key: (String, String), epoch: u64) -> Self {
        let (desired, _) = watch::channel(SupportIntent {
            epoch,
            running: true,
        });
        Self {
            key,
            desired,
            retired: AtomicBool::new(false),
        }
    }
    /// Continue the epochs of `previous`, which this declaration replaces: readers tell a restart
    /// from the epoch, so it never goes back. Before anyone subscribes.
    pub(crate) fn continue_from(&self, previous: &SupportControl) {
        let epoch = previous
            .intent()
            .epoch
            .checked_add(1)
            .expect("support intent epoch overflow");
        self.desired.send_modify(|intent| intent.epoch = epoch);
    }
    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }
    pub(crate) fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
    pub fn intent(&self) -> SupportIntent {
        *self.desired.borrow()
    }
    pub fn subscribe(&self) -> watch::Receiver<SupportIntent> {
        self.desired.subscribe()
    }
    pub(crate) fn restart_if_epoch(&self, expected: u64) -> SupportIntent {
        self.desired.send_if_modified(|intent| {
            if intent.epoch != expected || !intent.running {
                return false;
            }
            intent.epoch = intent
                .epoch
                .checked_add(1)
                .expect("support intent epoch overflow");
            true
        });
        self.intent()
    }
    pub(crate) fn set_running(&self, running: bool) -> SupportIntent {
        self.desired.send_if_modified(|intent| {
            if intent.running == running {
                return false;
            }
            intent.epoch = intent
                .epoch
                .checked_add(1)
                .expect("support intent epoch overflow");
            intent.running = running;
            true
        });
        self.intent()
    }
}

pub(crate) struct SupportAttempt {
    pub control: std::sync::Arc<SupportControl>,
    pub epoch: u64,
}
impl SupportAttempt {
    /// The intent this attempt may still start for: none once its declaration was retired or
    /// its epoch has passed. Only starts check it; releasing a pin does not.
    pub fn current(&self) -> Option<watch::Ref<'_, SupportIntent>> {
        if self.control.is_retired() {
            return None;
        }
        let intent = self.control.desired.borrow();
        (intent.running && intent.epoch == self.epoch).then_some(intent)
    }
}
