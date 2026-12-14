//! `outpace healthcheck`: probe a running daemon's `/healthz` without external tools.
//!
//! Container images (in particular the `scratch`-based minimal image) have no `curl`, so the
//! binary checks itself. The probe is a single blocking HTTP/1.1 request over std TCP: no
//! runtime, no TLS, and no configuration parsing beyond the data directory and `http.bind`, so
//! a misconfigured environment cannot make the check itself fail differently from the daemon.
//!
//! A reload can move the HTTP listener without any startup layer knowing, so the daemon records
//! the address it listens on in `<data_dir>/http-addr` ([`record_address`]) and the check reads
//! it ([`recorded_address`]). A file left by an earlier run is harmless: the daemon replaces it
//! before it serves, and a probe of a dead daemon fails either way.
//!
//! It talks only to the local daemon, never to the network, and always sends Outpace's own
//! User-Agent (`outpace/<version>`), even when engine camouflage is configured: the probe
//! runs in its own process, where no identity is installed.

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::path::Path;
use std::time::Duration;

/// The file in the data directory that holds the daemon's bound HTTP address.
pub const ADDRESS_FILE: &str = "http-addr";
/// Longest address file read: an IPv6 address with a scope id and port fits several times.
const MAX_ADDRESS_FILE: u64 = 128;

/// Record that the daemon serves HTTP on `bound`, replacing the file in one step so a reader
/// never sees a part of it. A failure leaves the old file as it was.
pub fn record_address(data_dir: &Path, bound: SocketAddr) -> std::io::Result<()> {
    let path = data_dir.join(ADDRESS_FILE);
    let temporary = data_dir.join(format!(".{ADDRESS_FILE}.tmp"));
    let written = std::fs::write(&temporary, format!("{bound}\n"))
        .and_then(|()| std::fs::rename(&temporary, &path));
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written
}

/// [`record_address`] at startup, which a failure does not stop: it is logged and a file of an
/// earlier run removed, since that names a wrong address. The healthcheck then falls back to the
/// configured bind, which is the one in use.
pub fn record_startup_address(data_dir: &Path, bound: SocketAddr) {
    if let Err(error) = record_address(data_dir, bound) {
        let path = data_dir.join(ADDRESS_FILE);
        let _ = std::fs::remove_file(&path);
        crate::alog!(
            "[http] cannot record the listen address in {}: {error}; outpace healthcheck uses http.bind",
            path.display()
        );
    }
}

/// The address the daemon of `data_dir` recorded, `None` when there is no valid file.
pub fn recorded_address(data_dir: &Path) -> Option<SocketAddr> {
    let file = std::fs::File::open(data_dir.join(ADDRESS_FILE)).ok()?;
    let mut text = String::new();
    file.take(MAX_ADDRESS_FILE).read_to_string(&mut text).ok()?;
    let recorded: SocketAddr = text.trim().parse().ok()?;
    (recorded.port() != 0).then_some(recorded)
}

/// The address to probe: an explicit `--addr`, else the address the daemon recorded, else
/// `OUTPACE_BIND`, else the default bind. A wildcard bind (`0.0.0.0` / `::`) is probed on the loopback address of the same family.
pub fn target(
    explicit: Option<SocketAddr>,
    recorded: Option<SocketAddr>,
    bind_env: Option<&str>,
    default_bind: SocketAddr,
) -> Result<SocketAddr, String> {
    let addr = match (explicit.or(recorded), bind_env) {
        (Some(addr), _) => addr,
        (None, Some(raw)) => raw
            .parse()
            .map_err(|_| format!("invalid OUTPACE_BIND: {raw}"))?,
        (None, None) => default_bind,
    };
    Ok(match addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => {
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), addr.port())
        }
        IpAddr::V6(ip) if ip.is_unspecified() => {
            SocketAddr::new(Ipv6Addr::LOCALHOST.into(), addr.port())
        }
        _ => addr,
    })
}

/// GET `/healthz` on `addr`; succeed only on an HTTP 200 status line.
pub fn probe(addr: SocketAddr, timeout: Duration) -> Result<(), String> {
    let mut stream =
        TcpStream::connect_timeout(&addr, timeout).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .and_then(|()| stream.set_write_timeout(Some(timeout)))
        .map_err(|e| format!("socket {addr}: {e}"))?;
    let request = format!(
        "GET /healthz HTTP/1.1\r\nHost: {addr}\r\nUser-Agent: {}\r\nConnection: close\r\n\r\n",
        ace_swarm::user_agent::OUTPACE
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("send {addr}: {e}"))?;
    // The status line is all that matters; a short bounded read is enough for it.
    let mut head = [0u8; 64];
    let mut len = 0;
    while len < head.len() && !head[..len].contains(&b'\n') {
        match stream.read(&mut head[len..]) {
            Ok(0) => break,
            Ok(n) => len += n,
            Err(e) => return Err(format!("read {addr}: {e}")),
        }
    }
    let line = String::from_utf8_lossy(&head[..len]);
    let status = line.lines().next().unwrap_or_default();
    match status.split_whitespace().nth(1) {
        Some("200") if status.starts_with("HTTP/1.") => Ok(()),
        _ => Err(format!("unhealthy response from {addr}: {status:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    const DEFAULT: &str = "127.0.0.1:6878";

    fn default_bind() -> SocketAddr {
        DEFAULT.parse().unwrap()
    }

    #[test]
    fn target_prefers_explicit_then_recorded_then_env_then_default() {
        let explicit: SocketAddr = "127.0.0.2:1".parse().unwrap();
        let recorded: SocketAddr = "127.0.0.4:4".parse().unwrap();
        assert_eq!(
            target(
                Some(explicit),
                Some(recorded),
                Some("127.0.0.3:2"),
                default_bind()
            ),
            Ok(explicit)
        );
        assert_eq!(
            target(None, Some(recorded), Some("127.0.0.3:2"), default_bind()),
            Ok(recorded)
        );
        assert_eq!(
            target(None, None, Some("127.0.0.3:2"), default_bind()),
            Ok("127.0.0.3:2".parse().unwrap())
        );
        assert_eq!(target(None, None, None, default_bind()), Ok(default_bind()));
    }

    #[test]
    fn wildcard_bind_probes_loopback_of_same_family() {
        assert_eq!(
            target(None, None, Some("0.0.0.0:6878"), default_bind()),
            Ok("127.0.0.1:6878".parse().unwrap())
        );
        assert_eq!(
            target(None, None, Some("[::]:6878"), default_bind()),
            Ok("[::1]:6878".parse().unwrap())
        );
    }

    #[test]
    fn the_recorded_address_replaces_and_falls_back() {
        let dir = crate::test_dir::TestDir::new("http-addr");
        assert_eq!(recorded_address(&dir), None, "no file");
        for address in ["127.0.0.1:1234", "[::]:6878", "0.0.0.0:80"] {
            let address: SocketAddr = address.parse().unwrap();
            record_address(&dir, address).unwrap();
            assert_eq!(recorded_address(&dir), Some(address));
        }
        assert_eq!(
            std::fs::read_dir(&*dir).unwrap().count(),
            1,
            "no temporary file is left"
        );
        for broken in ["", "nonsense", "127.0.0.1:0", "127.0.0.1"] {
            std::fs::write(dir.join(ADDRESS_FILE), broken).unwrap();
            assert_eq!(recorded_address(&dir), None, "{broken:?}");
        }
        std::fs::write(dir.join(ADDRESS_FILE), "1".repeat(1 << 20)).unwrap();
        assert_eq!(recorded_address(&dir), None, "an oversized file");
        // A directory in the way of the file: the write fails and must not panic.
        std::fs::remove_file(dir.join(ADDRESS_FILE)).unwrap();
        std::fs::create_dir(dir.join(ADDRESS_FILE)).unwrap();
        assert!(record_address(&dir, default_bind()).is_err());
        record_startup_address(&dir, default_bind());
        assert_eq!(recorded_address(&dir), None);
    }

    #[test]
    fn invalid_env_bind_is_an_error() {
        assert!(target(None, None, Some("not-an-address"), default_bind()).is_err());
    }

    fn serve_once(response: &'static [u8]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 256];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(response);
        });
        addr
    }

    #[test]
    fn probe_accepts_200() {
        let addr = serve_once(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok");
        assert_eq!(probe(addr, Duration::from_secs(2)), Ok(()));
    }

    #[test]
    fn probe_rejects_non_200() {
        let addr = serve_once(b"HTTP/1.1 503 Service Unavailable\r\n\r\n");
        assert!(probe(addr, Duration::from_secs(2)).is_err());
    }

    #[test]
    fn probe_rejects_closed_port() {
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        assert!(probe(addr, Duration::from_secs(2)).is_err());
    }
}
