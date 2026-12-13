//! `SIGHUP` (maintainer decision D5): run `POST /engine/reload` with `reread_file: true`.
//!
//! A terminal that closes sends `SIGHUP` too, and there the engine must end at once as it always
//! did, not linger without one. The two are told apart by the terminal itself: when the engine
//! was started on one and it is gone, the signal means that it closed, and takes its default
//! action. Draining first would not do: every log line would fail on the dead terminal. An engine
//! whose three standard streams are all redirected needs no terminal and reloads instead: from a
//! terminal that closes, that signal looks the same as an operator's `kill -HUP`.

use crate::props::store::reload::ReloadError;
use crate::props::store::PropertyStore;
use std::sync::{Arc, Weak};
use tokio::sync::Notify;

/// The process's hang-up signals. Never any on Windows, and none where nothing installed them.
///
/// A task of its own receives them from [`Self::install`] on, so that losing the terminal ends
/// the process during startup too; requests for a reload wait until [`Reloads`] serves them.
pub(super) struct Hangup {
    /// Holds one request at most: those before it is taken are one reload.
    requested: Arc<Notify>,
    receiver: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Hangup {
    fn drop(&mut self) {
        if let Some(receiver) = &self.receiver {
            receiver.abort();
        }
    }
}

impl Hangup {
    #[cfg(any(test, not(unix)))]
    pub(super) fn none() -> Self {
        Self {
            requested: Arc::default(),
            receiver: None,
        }
    }

    /// Receive `SIGHUP` from now on instead of ending the process.
    #[cfg(unix)]
    pub(super) fn install() -> Self {
        use tokio::signal::unix::{signal, SignalKind};
        let requested = Arc::<Notify>::default();
        let receiver = match signal(SignalKind::hangup()) {
            Ok(mut signal) => {
                let terminal = (0..=2).find(|&fd| is_terminal(fd));
                let requested = requested.clone();
                Some(tokio::spawn(async move {
                    while signal.recv().await.is_some() {
                        if terminal.is_some_and(|fd| !is_terminal(fd)) {
                            // SAFETY: both calls only take integers; the default action ends
                            // the process.
                            unsafe {
                                libc::signal(libc::SIGHUP, libc::SIG_DFL);
                                libc::raise(libc::SIGHUP);
                            }
                        }
                        requested.notify_one();
                    }
                }))
            }
            Err(error) => {
                crate::alog!("[props] cannot handle SIGHUP: {error}");
                None
            }
        };
        Self {
            requested,
            receiver,
        }
    }

    #[cfg(not(unix))]
    pub(super) fn install() -> Self {
        Self::none()
    }

    /// Wait for the next signal that asks for a reload.
    async fn recv(&self) {
        self.requested.notified().await;
    }
}

/// Whether standard stream `fd` is a terminal that still exists.
#[cfg(unix)]
fn is_terminal(fd: std::os::fd::RawFd) -> bool {
    // SAFETY: isatty only inspects the descriptor, and a closed one is simply not a terminal.
    (unsafe { libc::isatty(fd) }) == 1
}

/// Runs a reload for each `SIGHUP`, one at a time.
pub(super) struct Reloads {
    /// Weak: waiting for a signal keeps nothing of the engine alive.
    properties: Weak<PropertyStore>,
    hangup: Hangup,
}

impl Reloads {
    pub(super) fn new(properties: Weak<PropertyStore>, hangup: Hangup) -> Self {
        Self { properties, hangup }
    }

    /// Serve signals forever. Those that arrive while a reload runs are one more reload after
    /// it, since it may have read the file before the edit they announce. Dropping this leaves a
    /// started reload to finish.
    pub(super) async fn run(self) {
        let mut running = None::<tokio::task::JoinHandle<()>>;
        let mut wanted = false;
        loop {
            if wanted && running.is_none() {
                wanted = false;
                running = Some(tokio::spawn(reload(self.properties.clone())));
            }
            let finished = async {
                match &mut running {
                    Some(task) => {
                        let _ = task.await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = finished => running = None,
                () = self.hangup.recv() => wanted = true,
            }
        }
    }
}

/// Reload with the config file read again, after any reload that already runs.
async fn reload(properties: Weak<PropertyStore>) {
    let Some(properties) = properties.upgrade() else {
        return;
    };
    crate::alog!("[props] SIGHUP: reloading");
    loop {
        match properties.reload(true).await {
            // The outcome, and why a file was refused, are logged by the store.
            Ok(_) | Err(ReloadError::FileInvalid(_)) => return,
            Err(ReloadError::Validation(errors)) => {
                for error in errors {
                    crate::alog!(
                        "[props] SIGHUP: the config file is not valid: {}: {}",
                        error["path"].as_str().unwrap_or("configuration"),
                        error["message"].as_str().unwrap_or("invalid value")
                    );
                }
                return;
            }
            Err(ReloadError::Internal) => {
                crate::alog!("[props] SIGHUP: the reload failed");
                return;
            }
            Err(ReloadError::InProgress) => properties.reload_finished().await,
        }
    }
}
