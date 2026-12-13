//! `SIGHUP` (maintainer decision D5): run `POST /engine/reload` with `reread_file: true`.
//!
//! A terminal that closes sends `SIGHUP` too, and there the engine must end at once as it always
//! did, not linger without one. The two are told apart by the terminal itself: when the engine
//! was started on one and it is gone, the signal means that it closed, and takes its default
//! action. Draining first would not do: every log line would fail on the dead terminal.

use crate::props::store::reload::ReloadError;
use crate::props::store::PropertyStore;
use std::sync::Weak;

/// The process's hang-up signals. Never any on Windows, and none where nothing installed them.
pub(super) struct Hangup {
    #[cfg(unix)]
    installed: Option<Installed>,
}

#[cfg(unix)]
struct Installed {
    signal: tokio::signal::unix::Signal,
    terminal: Option<std::os::fd::RawFd>,
}

impl Hangup {
    #[cfg(any(test, not(unix)))]
    pub(super) fn none() -> Self {
        Self {
            #[cfg(unix)]
            installed: None,
        }
    }

    /// Receive `SIGHUP` from now on instead of ending the process.
    #[cfg(unix)]
    pub(super) fn install() -> Self {
        use tokio::signal::unix::{signal, SignalKind};
        let installed = match signal(SignalKind::hangup()) {
            Ok(signal) => Some(Installed {
                signal,
                terminal: (0..=2).find(|&fd| is_terminal(fd)),
            }),
            Err(error) => {
                crate::alog!("[props] cannot handle SIGHUP: {error}");
                None
            }
        };
        Self { installed }
    }

    #[cfg(not(unix))]
    pub(super) fn install() -> Self {
        Self::none()
    }

    /// Wait for the next signal that asks for a reload.
    async fn recv(&mut self) {
        #[cfg(unix)]
        if let Some(installed) = &mut self.installed {
            if installed.signal.recv().await.is_some() {
                if installed.terminal.is_some_and(|fd| !is_terminal(fd)) {
                    // SAFETY: both calls only take integers; the default action ends the process.
                    unsafe {
                        libc::signal(libc::SIGHUP, libc::SIG_DFL);
                        libc::raise(libc::SIGHUP);
                    }
                }
                return;
            }
        }
        std::future::pending().await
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
    pub(super) async fn run(mut self) {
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
