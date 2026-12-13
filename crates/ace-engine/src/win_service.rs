//! Run outpace as a Windows service (`outpace service run|install|uninstall`).
//!
//! The Service Control Manager starts `outpace.exe service run`. A Stop or Shutdown request
//! drives the same graceful shutdown as Ctrl+C on a console: the HTTP server drains and the
//! runtime cleans up before the service reports Stopped.
//!
//! Services have no console, so `run` points the process's stderr (where every log line goes)
//! at `<data dir>\outpace.log`. Without `OUTPACE_DATA_DIR` the data directory is
//! `%ProgramData%\outpace`, because the service account's own profile is not a useful home.
//! Settings come from the service's `Environment` registry value; see the wiki. A failure is
//! also written to the Application event log (source `outpace`), and one that happens before
//! the log file is known goes to `%ProgramData%\outpace\outpace.log` when that directory is
//! private ([`report_failure`]).
//!
//! The service runs as its own virtual account, `NT SERVICE\outpace`. Its data directory
//! (identity seed, broadcast signing keys) must be private; `crate::win_acl` creates it with a
//! protected DACL and refuses to use one that is not.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use windows_service::service::{
    ServiceAccess, ServiceAction, ServiceActionType, ServiceControl, ServiceControlAccept,
    ServiceErrorControl, ServiceExitCode, ServiceFailureActions, ServiceFailureResetPeriod,
    ServiceInfo, ServiceStartType, ServiceState, ServiceStatus, ServiceType,
};
use windows_service::service_control_handler::{self, ServiceControlHandlerResult};
use windows_service::service_manager::{ServiceManager, ServiceManagerAccess};
use windows_service::{define_windows_service, service_dispatcher};

pub const SERVICE_NAME: &str = "outpace";
const DISPLAY_NAME: &str = "Outpace streaming engine";
const DESCRIPTION: &str = "Streams and broadcasts public Acestream content (outpace serve).";
/// Per-service virtual account: unprivileged, and unlike `LocalService` not shared with
/// other services, so the data directory ACL can name it alone.
pub(crate) const SERVICE_ACCOUNT: &str = r"NT SERVICE\outpace";
/// Longest graceful shutdown the SCM is told to wait for (mirrors `TimeoutStopSec=30`).
const STOP_WAIT_HINT: Duration = Duration::from_secs(30);

type BoxError = Box<dyn std::error::Error>;

define_windows_service!(ffi_service_main, service_main);

/// `outpace service run`: hand the process to the Service Control Manager.
pub fn run() -> Result<(), BoxError> {
    service_dispatcher::start(SERVICE_NAME, ffi_service_main).map_err(|error| {
        format!(
            "{error}: `outpace service run` is started by the Service Control Manager; \
             use `outpace service install`, then `sc.exe start {SERVICE_NAME}`"
        )
        .into()
    })
}

/// `outpace service install`: register this executable as an automatic-start service.
pub fn install() -> Result<(), BoxError> {
    let manager = ServiceManager::local_computer(
        None::<&str>,
        ServiceManagerAccess::CONNECT | ServiceManagerAccess::CREATE_SERVICE,
    )?;
    let info = ServiceInfo {
        name: OsString::from(SERVICE_NAME),
        display_name: OsString::from(DISPLAY_NAME),
        service_type: ServiceType::OWN_PROCESS,
        start_type: ServiceStartType::AutoStart,
        error_control: ServiceErrorControl::Normal,
        executable_path: std::env::current_exe()?,
        launch_arguments: vec![OsString::from("service"), OsString::from("run")],
        dependencies: vec![],
        account_name: Some(OsString::from(SERVICE_ACCOUNT)),
        account_password: None,
    };
    let service = manager.create_service(
        &info,
        ServiceAccess::CHANGE_CONFIG
            | ServiceAccess::START
            | ServiceAccess::QUERY_STATUS
            | ServiceAccess::DELETE,
    )?;
    service.set_description(DESCRIPTION)?;
    // The virtual account exists once the service does. Create (or verify) the private data
    // directory now; if it is unsafe, roll the registration back so nothing half-installed
    // is left behind.
    if let Some(dir) = default_data_dir(std::env::var_os("ProgramData").as_deref()) {
        if let Err(error) = crate::win_acl::ensure_private_dir(&dir, SERVICE_ACCOUNT, true) {
            let _ = service.delete();
            return Err(error.into());
        }
    }
    // Restart after a failure, like systemd's Restart=on-failure.
    service.update_failure_actions(ServiceFailureActions {
        reset_period: ServiceFailureResetPeriod::After(Duration::from_secs(24 * 60 * 60)),
        reboot_msg: None,
        command: None,
        actions: Some(vec![
            ServiceAction {
                action_type: ServiceActionType::Restart,
                delay: Duration::from_secs(5),
            };
            3
        ]),
    })?;
    // Also restart when the service stops with an error exit code (a serving failure), not
    // only when the process crashes. Windows leaves this off by default.
    service.set_failure_actions_on_non_crash_failures(true)?;
    eprintln!(
        "outpace service: installed '{SERVICE_NAME}' as {SERVICE_ACCOUNT}; start it with `sc.exe start {SERVICE_NAME}`"
    );
    Ok(())
}

/// `outpace service uninstall`: stop the service if it runs, then delete it.
pub fn uninstall() -> Result<(), BoxError> {
    let manager = ServiceManager::local_computer(None::<&str>, ServiceManagerAccess::CONNECT)?;
    let service = manager.open_service(
        SERVICE_NAME,
        ServiceAccess::QUERY_STATUS | ServiceAccess::STOP | ServiceAccess::DELETE,
    )?;
    if service.query_status()?.current_state != ServiceState::Stopped {
        let _ = service.stop();
        let deadline = std::time::Instant::now() + STOP_WAIT_HINT + Duration::from_secs(5);
        while service.query_status()?.current_state != ServiceState::Stopped {
            if std::time::Instant::now() > deadline {
                return Err("service did not stop in time; not deleting it".into());
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }
    service.delete()?;
    eprintln!("outpace service: removed '{SERVICE_NAME}'");
    Ok(())
}

fn service_main(_arguments: Vec<OsString>) {
    run_service();
}

/// Set once stderr points at the log file, so a later failure is already logged there.
static STDERR_REDIRECTED: AtomicBool = AtomicBool::new(false);

/// Set once this process runs as the service, before it reads its settings.
static RUNNING: AtomicBool = AtomicBool::new(false);

/// Whether this process is the service: files it writes then get the private access list.
pub(crate) fn is_running() -> bool {
    RUNNING.load(Ordering::Acquire)
}

/// Record why the service failed where an operator can read it: always in the Application
/// event log (source `outpace`), and in the log file. A failure before stderr points at the
/// data directory's log (unusable settings files, an unsafe data directory) goes to
/// `%ProgramData%\outpace\outpace.log`, but only when that directory passes the same
/// private-directory check as the data directory.
fn report_failure(message: &str) {
    report_event(&format!("outpace service failed: {message}"));
    if !STDERR_REDIRECTED.load(Ordering::Acquire) {
        let Some(dir) = default_data_dir(std::env::var_os("ProgramData").as_deref()) else {
            return;
        };
        let Ok(_pinned) = crate::win_acl::ensure_private_dir(&dir, SERVICE_ACCOUNT, false) else {
            return;
        };
        if redirect_stderr(&dir.join("outpace.log")).is_err() {
            return;
        }
    }
    crate::alog!("[service] failed: {message}");
}

/// Write one error entry to the Application event log. The `outpace` source is not
/// registered, so Event Viewer prefixes the message with a note that the event's description
/// is missing; the text itself follows it.
fn report_event(message: &str) {
    use windows_sys::Win32::System::EventLog::{
        DeregisterEventSource, RegisterEventSourceW, ReportEventW, EVENTLOG_ERROR_TYPE,
    };
    let source: Vec<u16> = SERVICE_NAME.encode_utf16().chain([0]).collect();
    let text: Vec<u16> = message.encode_utf16().chain([0]).collect();
    // SAFETY: `source` is NUL-terminated; a null server name means this computer.
    let log = unsafe { RegisterEventSourceW(std::ptr::null(), source.as_ptr()) };
    if log.is_null() {
        return;
    }
    let strings = [text.as_ptr()];
    // SAFETY: `log` is open; `strings` holds one NUL-terminated string; no SID or raw data.
    unsafe {
        ReportEventW(
            log,
            EVENTLOG_ERROR_TYPE,
            0,
            1,
            std::ptr::null_mut(),
            1,
            0,
            strings.as_ptr(),
            std::ptr::null(),
        );
        DeregisterEventSource(log);
    }
}

fn running_status(state: ServiceState, exit_code: ServiceExitCode) -> ServiceStatus {
    let accepted = if state == ServiceState::Running {
        ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN
    } else {
        ServiceControlAccept::empty()
    };
    ServiceStatus {
        service_type: ServiceType::OWN_PROCESS,
        current_state: state,
        controls_accepted: accepted,
        exit_code,
        checkpoint: 0,
        wait_hint: if state == ServiceState::StopPending {
            STOP_WAIT_HINT
        } else {
            Duration::ZERO
        },
        process_id: None,
    }
}

fn run_service() {
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let stop_tx = Mutex::new(Some(stop_tx));
    let registered =
        service_control_handler::register(SERVICE_NAME, move |control| match control {
            ServiceControl::Stop | ServiceControl::Shutdown => {
                if let Some(tx) = stop_tx.lock().ok().and_then(|mut tx| tx.take()) {
                    let _ = tx.send(());
                }
                ServiceControlHandlerResult::NoError
            }
            ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
            _ => ServiceControlHandlerResult::NotImplemented,
        });
    let status = match registered {
        Ok(status) => status,
        Err(error) => return report_failure(&error.to_string()),
    };

    // Report before Stopped: the process may exit as soon as the SCM sees it stop.
    let exit_code = match serve(status, stop_rx) {
        Ok(()) => ServiceExitCode::Win32(0),
        Err(error) => {
            report_failure(&error.to_string());
            ServiceExitCode::ServiceSpecific(1)
        }
    };
    if let Err(error) = status.set_service_status(running_status(ServiceState::Stopped, exit_code))
    {
        report_failure(&format!("could not report stopped: {error}"));
    }
}

fn serve(
    status: service_control_handler::ServiceStatusHandle,
    stop: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), BoxError> {
    RUNNING.store(true, Ordering::Release);
    // Held until the service stops, like the data directory below: the private directory
    // the fallback config file is read from cannot be swapped out.
    let (layers, _config_dir) = service_layers(std::env::var_os("ProgramData").as_deref())?;
    layers.install();
    let config = crate::runtime::config_from_env()?;
    // Fail closed: the identity seed and broadcast keys are never written into a directory
    // that is not provably private (see win_acl).
    // Held until the service stops, so the verified directory cannot be swapped out.
    let _pinned = crate::win_acl::ensure_private_dir(&config.data_dir, SERVICE_ACCOUNT, false)?;
    redirect_stderr(&config.data_dir.join("outpace.log"))?;
    STDERR_REDIRECTED.store(true, Ordering::Release);
    crate::alog!(
        "[service] starting (data dir {})",
        config.data_dir.display()
    );
    crate::props::layers::log_installed();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let peers = crate::runtime::bootstrap_peers_from_env();
        let engine = crate::runtime::build_runtime(config, peers).await?;
        crate::runtime::serve_http_with_shutdown(
            engine,
            async move {
                let _ = stop.await;
                crate::alog!("[service] stop requested; draining HTTP connections");
                let _ = status.set_service_status(running_status(
                    ServiceState::StopPending,
                    ServiceExitCode::Win32(0),
                ));
            },
            // Report Running only once the listeners are bound: a port conflict must surface
            // as a failed start, not as a running service.
            move || {
                if let Err(error) = status.set_service_status(running_status(
                    ServiceState::Running,
                    ServiceExitCode::Win32(0),
                )) {
                    crate::alog!("[service] could not report running: {error}");
                }
            },
        )
        .await
    })
}

/// The label errors give the service's own data directory default.
const SERVICE_DEFAULT: &str = "the service default";

/// The files the service reads settings from, decided from its environment alone.
#[derive(Debug, PartialEq, Eq)]
struct ServiceSources {
    /// `OUTPACE_DEFAULTS_FILE`: read only through [`crate::win_acl::open_trusted_file`].
    defaults: Option<PathBuf>,
    config: ServiceConfig,
}

#[derive(Debug, PartialEq, Eq)]
enum ServiceConfig {
    /// `OUTPACE_CONFIG`: a file anywhere, so it must be owned and changeable only by trusted
    /// accounts. It must exist: otherwise whoever can rename its folder could put the service
    /// on defaults.
    Named(PathBuf),
    /// `%ProgramData%\outpace\outpace.toml`: read only once its directory is proven private,
    /// since any local user may create `%ProgramData%\outpace` while it does not exist, and
    /// only when the file's own access list lets no other account change it. It may be missing.
    Fallback { dir: PathBuf, file: PathBuf },
    /// No `OUTPACE_CONFIG` and no `%ProgramData%`.
    None,
}

/// `env` returns a variable's value; an empty value counts as unset, as in the loader.
fn service_sources(
    env: impl Fn(&str) -> Option<OsString>,
    program_data: Option<&OsStr>,
) -> ServiceSources {
    use crate::props::layers::{CONFIG_ENV, DEFAULTS_FILE_ENV};
    let set = |name| {
        env(name)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    };
    let config = match (set(CONFIG_ENV), default_data_dir(program_data)) {
        (Some(path), _) => ServiceConfig::Named(path),
        (None, Some(dir)) => ServiceConfig::Fallback {
            file: dir.join("outpace.toml"),
            dir,
        },
        (None, None) => ServiceConfig::None,
    };
    ServiceSources {
        defaults: set(DEFAULTS_FILE_ENV),
        config,
    }
}

fn process_var(name: &str) -> Option<OsString> {
    std::env::var_os(name)
}

/// Read `path` once its owner and access list show that only trusted accounts can change it.
fn read_trusted(
    path: &Path,
    what: &str,
    required: bool,
    owner: crate::win_acl::OwnerRule,
) -> Result<crate::props::layers::FileLayer, BoxError> {
    use crate::props::layers::{absent_layer, layer_from_file};
    match crate::win_acl::open_trusted_file(path, SERVICE_ACCOUNT, owner)? {
        Some(file) => Ok(layer_from_file(path, what, file)?),
        None if required => Err(format!("cannot read {what} {}: not found", path.display()).into()),
        None => Ok(absent_layer(path)),
    }
}

/// Read the service's config file again for a reload, with the checks [`service_layers`] makes.
/// The fallback's directory is still pinned by [`serve`].
pub(crate) fn reread_config_file() -> Result<crate::props::layers::FileLayer, BoxError> {
    use crate::win_acl::OwnerRule;
    let sources = service_sources(process_var, std::env::var_os("ProgramData").as_deref());
    match &sources.config {
        ServiceConfig::Named(path) => read_trusted(path, "config file", true, OwnerRule::Trusted),
        ServiceConfig::Fallback { file, .. } => {
            read_trusted(file, "config file", false, OwnerRule::Any)
        }
        ServiceConfig::None => Err("the service has no config file".into()),
    }
}

/// The service's startup layers, and the pinned private directory of its fallback config file.
///
/// Its config file is `OUTPACE_CONFIG` when set, else `%ProgramData%\outpace\outpace.toml`.
/// Neither is trusted by path: no account but SYSTEM, Administrators, TrustedInstaller or the
/// service may change either file (or `OUTPACE_DEFAULTS_FILE`). A named file must exist and be
/// owned by one of them; the fallback is read only after its directory passes the same check
/// as the data directory (created private when missing). Anything else refuses to start. The data directory defaults to
/// `%ProgramData%\outpace` as an image-layer value: the defaults file, the config file and
/// `OUTPACE_DATA_DIR` all outrank it, and the disk cache follows the data directory unless
/// `OUTPACE_CACHE_DIR` says otherwise.
fn service_layers(
    program_data: Option<&OsStr>,
) -> Result<
    (
        crate::props::layers::Layers,
        Option<crate::win_acl::PrivateDir>,
    ),
    BoxError,
> {
    use crate::props::layers::Layers;
    let sources = service_sources(process_var, program_data);
    use crate::win_acl::OwnerRule;
    let mut layers = Layers::default();
    if let Some(path) = &sources.defaults {
        layers.image = Some(read_trusted(
            path,
            "defaults file",
            true,
            OwnerRule::Trusted,
        )?);
    }
    let mut pinned = None;
    layers.file = match &sources.config {
        ServiceConfig::Named(path) => {
            Some(read_trusted(path, "config file", true, OwnerRule::Trusted)?)
        }
        ServiceConfig::Fallback { dir, file } => {
            pinned = Some(crate::win_acl::ensure_private_dir(
                dir,
                SERVICE_ACCOUNT,
                false,
            )?);
            // Only trusted accounts can create files in the pinned directory or move them in,
            // so the owner may be any account (an administrator's file may be owned by their
            // user account). The file's own access list is still checked: one moved in from
            // elsewhere keeps its permissions, and an administrator may have widened them.
            Some(read_trusted(file, "config file", false, OwnerRule::Any)?)
        }
        ServiceConfig::None => None,
    };
    if let Some(dir) = default_data_dir(program_data) {
        layers.set_image_default(
            &crate::props::ENGINE_DATA_DIR,
            dir.into_os_string(),
            SERVICE_DEFAULT,
        );
    }
    Ok((layers, pinned))
}

fn default_data_dir(program_data: Option<&OsStr>) -> Option<PathBuf> {
    program_data.map(|dir| PathBuf::from(dir).join("outpace"))
}

/// Point this process's standard error at `path` (appending), so `alog!` and `eprintln!`
/// output from a console-less service lands in a file. Rust's stderr looks the handle up on
/// every write, so replacing the process handle takes effect immediately.
fn redirect_stderr(path: &Path) -> Result<(), BoxError> {
    use std::os::windows::io::IntoRawHandle;
    use windows_sys::Win32::System::Console::{SetStdHandle, STD_ERROR_HANDLE};

    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    let handle = file.into_raw_handle();
    // SAFETY: `handle` is a valid, owned file handle that is intentionally leaked for the
    // lifetime of the process; SetStdHandle only stores it.
    if unsafe { SetStdHandle(STD_ERROR_HANDLE, handle as _) } == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<OsString> + 'a {
        move |name| {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| OsString::from(value))
        }
    }

    #[test]
    fn win_service_sources_follow_the_environment() {
        let program_data = Some(OsStr::new(r"C:\ProgramData"));
        assert_eq!(
            service_sources(env(&[]), program_data),
            ServiceSources {
                defaults: None,
                config: ServiceConfig::Fallback {
                    dir: PathBuf::from(r"C:\ProgramData\outpace"),
                    file: PathBuf::from(r"C:\ProgramData\outpace\outpace.toml"),
                },
            }
        );
        // OUTPACE_CONFIG replaces the fallback, so its directory is not checked.
        let named = [
            ("OUTPACE_CONFIG", r"D:\conf\outpace.toml"),
            ("OUTPACE_DEFAULTS_FILE", r"D:\conf\defaults.toml"),
        ];
        assert_eq!(
            service_sources(env(&named), program_data),
            ServiceSources {
                defaults: Some(PathBuf::from(r"D:\conf\defaults.toml")),
                config: ServiceConfig::Named(PathBuf::from(r"D:\conf\outpace.toml")),
            }
        );
        // An empty value is unset, as in the loader.
        assert_eq!(
            service_sources(env(&[("OUTPACE_CONFIG", "")]), None).config,
            ServiceConfig::None
        );
    }

    fn ace(allow: bool, mask: u32, trusted: bool) -> crate::win_acl::AceFacts {
        crate::win_acl::AceFacts {
            allow,
            inherit_only: false,
            mask,
            trusted,
        }
    }

    #[test]
    fn win_service_config_files_must_be_changeable_only_by_trusted_accounts() {
        use crate::win_acl::{file_acl_verdict, OwnerRule::Trusted, FILE_TAMPER_RIGHTS};
        const READ: u32 = 0x0012_0089; // FILE_GENERIC_READ
        const MODIFY: u32 = 0x0013_01bf;
        // Administrators full control, Users read: accepted.
        let typical = [ace(true, 0x001f_01ff, true), ace(true, READ, false)];
        assert!(file_acl_verdict(Trusted, true, Some(&typical)).is_ok());
        // An untrusted owner could rewrite the access list.
        assert!(file_acl_verdict(Trusted, false, Some(&typical)).is_err());
        // A null access list grants everyone everything.
        assert!(file_acl_verdict(Trusted, true, None).is_err());
        // Any untrusted allow entry with a tampering right is refused.
        for mask in [
            MODIFY,
            0x2,
            0x4,
            0x1_0000,
            0x4_0000,
            0x8_0000,
            0x4000_0000,
            0x1000_0000,
        ] {
            assert_ne!(mask & FILE_TAMPER_RIGHTS, 0);
            let aces = [ace(true, 0x001f_01ff, true), ace(true, mask, false)];
            assert!(
                file_acl_verdict(Trusted, true, Some(&aces)).is_err(),
                "{mask:#x}"
            );
        }
        // Deny entries and inherit-only entries do not grant access to the file itself.
        let mut inherit_only = ace(true, MODIFY, false);
        inherit_only.inherit_only = true;
        let aces = [
            ace(false, MODIFY, false),
            inherit_only,
            ace(true, MODIFY, true),
        ];
        assert!(file_acl_verdict(Trusted, true, Some(&aces)).is_ok());
    }

    #[test]
    fn win_service_fallback_config_may_have_any_owner_but_not_open_permissions() {
        use crate::win_acl::{file_acl_verdict, OwnerRule::Any};
        const MODIFY: u32 = 0x0013_01bf;
        // An administrator's own account may own the file in the pinned directory.
        let private = [ace(true, 0x001f_01ff, true), ace(true, MODIFY, true)];
        assert!(file_acl_verdict(Any, false, Some(&private)).is_ok());
        // Moved in with `Authenticated Users: Modify`, or after `icacls /grant Users:M`.
        let widened = [ace(true, 0x001f_01ff, true), ace(true, MODIFY, false)];
        assert!(file_acl_verdict(Any, false, Some(&widened)).is_err());
        assert!(file_acl_verdict(Any, true, Some(&widened)).is_err());
        assert!(file_acl_verdict(Any, true, None).is_err());
    }

    #[test]
    fn win_service_data_dir_default_is_named_in_errors() {
        if std::env::var_os("OUTPACE_DATA_DIR").is_some() {
            return;
        }
        let mut layers = crate::props::layers::Layers::default();
        layers.set_image_default(
            &crate::props::ENGINE_DATA_DIR,
            r"C:\ProgramData\outpace".into(),
            SERVICE_DEFAULT,
        );
        let error = layers.explain("engine.data_dir (OUTPACE_DATA_DIR) is unusable".into());
        assert!(
            error
                .to_string()
                .ends_with("; engine.data_dir comes from the service default"),
            "{error}"
        );
    }

    #[test]
    fn stop_pending_tells_the_scm_how_long_to_wait() {
        let status = running_status(ServiceState::StopPending, ServiceExitCode::Win32(0));
        assert_eq!(status.wait_hint, STOP_WAIT_HINT);
        assert!(status.controls_accepted.is_empty());
        let running = running_status(ServiceState::Running, ServiceExitCode::Win32(0));
        assert!(running
            .controls_accepted
            .contains(ServiceControlAccept::STOP));
    }
}
