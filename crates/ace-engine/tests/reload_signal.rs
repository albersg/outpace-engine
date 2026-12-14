//! `SIGHUP` and `outpace healthcheck` against the real binary, which is the only place the
//! signal, the config file and the process layers come together. Private peer mode keeps the
//! daemon off every network.
#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(20);

struct Daemon {
    child: Child,
    log: Receiver<String>,
    dir: PathBuf,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// `outpace` with its settings from `dir` only.
fn outpace(dir: &Path, arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_outpace"));
    command
        .args(arguments)
        .env_clear()
        .env("OUTPACE_CONFIG", dir.join("outpace.toml"))
        .env("OUTPACE_DATA_DIR", dir.join("data"))
        .stdin(Stdio::null());
    // Where a build with the `srt` feature finds its libsrt.
    for name in ["LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command
}

fn write_config(dir: &Path, http: SocketAddr, extra: &str) {
    let text = format!(
        "[http]\nbind = \"{http}\"\n[broadcast.ingest.rtmp]\nbind = \"127.0.0.1:0\"\n\
         [private]\npeers = [\"127.0.0.1:9\"]\n{extra}"
    );
    std::fs::write(dir.join("outpace.toml"), text).unwrap();
}

/// Two different free addresses: both are taken before either is given back.
fn free() -> (SocketAddr, SocketAddr) {
    let probe = || TcpListener::bind("127.0.0.1:0").unwrap();
    let (first, second) = (probe(), probe());
    (first.local_addr().unwrap(), second.local_addr().unwrap())
}

impl Daemon {
    fn start(http: SocketAddr) -> Self {
        let dir = std::env::temp_dir().join(format!("outpace-sighup-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        write_config(&dir, http, "");
        let mut child = outpace(&dir, &["serve"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let (lines, log) = channel();
        std::thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                let _ = lines.send(line);
            }
        });
        Self { child, log, dir }
    }

    /// Read the log up to a line containing `text`.
    fn wait_for(&self, text: &str) {
        let mut seen = Vec::new();
        loop {
            match self.log.recv_timeout(LIMIT) {
                Ok(line) if line.contains(text) => return,
                Ok(line) => seen.push(line),
                Err(_) => panic!("no {text:?} in the log:\n{}", seen.join("\n")),
            }
        }
    }

    fn signal(&self, signal: i32) {
        // SAFETY: the child is this test's own and not yet reaped.
        assert_eq!(unsafe { libc::kill(self.child.id() as i32, signal) }, 0);
    }

    fn healthy(&self) -> bool {
        outpace(&self.dir, &["healthcheck"])
            .output()
            .unwrap()
            .status
            .success()
    }

    fn recorded(&self) -> String {
        let text = std::fs::read_to_string(self.dir.join("data/http-addr")).unwrap();
        text.trim().to_owned()
    }
}

#[test]
fn sighup_reloads_the_config_file_and_the_healthcheck_follows() {
    let (first, second) = free();
    let mut daemon = Daemon::start(first);
    daemon.wait_for("cast:");
    // The address is recorded just after the banner.
    let deadline = std::time::Instant::now() + LIMIT;
    while !daemon.dir.join("data/http-addr").exists() {
        assert!(std::time::Instant::now() < deadline, "no http-addr");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(daemon.recorded(), first.to_string());
    assert!(daemon.healthy());

    write_config(&daemon.dir, second, "[engine]\nmax_sessions = 3\n");
    daemon.signal(libc::SIGHUP);
    daemon.wait_for("[props] SIGHUP: reloading");
    daemon.wait_for("reloaded http (config file re-read)");
    assert_eq!(daemon.recorded(), second.to_string());
    assert!(daemon.healthy());
    assert!(std::net::TcpStream::connect(first).is_err());
    assert!(std::net::TcpStream::connect(second).is_ok());

    // A broken file is refused; the daemon goes on as it was.
    write_config(&daemon.dir, first, "[engine]\nmax_sessions = \"many\"\n");
    daemon.signal(libc::SIGHUP);
    daemon.wait_for("the config file was refused; nothing changed");
    assert_eq!(daemon.recorded(), second.to_string());
    assert!(std::net::TcpStream::connect(second).is_ok());
    assert!(daemon.child.try_wait().unwrap().is_none());

    // Without the recorded address the check falls back to the configured one.
    write_config(&daemon.dir, second, "");
    std::fs::remove_file(daemon.dir.join("data/http-addr")).unwrap();
    assert!(daemon.healthy());

    daemon.signal(libc::SIGTERM);
    assert!(daemon.child.wait().unwrap().success());
    assert!(!daemon.healthy());
}
