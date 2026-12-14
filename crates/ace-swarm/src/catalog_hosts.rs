//! The ordered endpoints the signed `/gettorrent` catalog client tries (`OUTPACE_CATALOG_HOSTS`).
//!
//! Unconfigured, every lookup uses the built-in public catalog hosts in their observed order.
//! A daemon or CLI [`install`]s a parsed list at startup, before any lookup, and may replace
//! it later (`discovery.catalog_hosts` is live): each lookup reads the list once as it starts.
//! The library default stays the built-in list. Search and catalog registration use different
//! services and never read this list.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, RwLock};

/// The port an entry without one uses, which is the built-in hosts' port.
pub const DEFAULT_PORT: u16 = 8081;
/// Most entries an override may list, so a lookup stays within its overall deadline.
pub const MAX_HOSTS: usize = 8;
/// Longest accepted host name: `name:65535` must fit the bounded resolver's 256-byte limit.
const MAX_HOST_NAME: usize = 250;

/// Official catalog hosts observed from the Linux engine's first `content_id` resolution.
const BUILT_IN: &[CatalogEndpoint] = &[
    built_in([5, 252, 161, 191]),
    built_in([77, 120, 105, 88]),
    built_in([64, 227, 119, 64]),
    built_in([163, 172, 187, 185]),
];

const fn built_in([a, b, c, d]: [u8; 4]) -> CatalogEndpoint {
    CatalogEndpoint::Ip(SocketAddr::V4(SocketAddrV4::new(
        Ipv4Addr::new(a, b, c, d),
        DEFAULT_PORT,
    )))
}

/// One catalog endpoint. A literal address is dialed as is; a name is resolved by the
/// bounded resolver when dialed directly, or by the proxy when one is active.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogEndpoint {
    Ip(SocketAddr),
    Name { host: Box<str>, port: u16 },
}

impl fmt::Display for CatalogEndpoint {
    /// The HTTP authority: `192.0.2.10:8081`, `[2001:db8::10]:8081`, `catalog.example.net:80`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ip(address) => write!(f, "{address}"),
            Self::Name { host, port } => write!(f, "{host}:{port}"),
        }
    }
}

/// The catalog endpoint list: the built-in hosts, or a validated override.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogHosts {
    /// Shared, so taking the current list for a lookup is a reference-count increment.
    custom: Option<Arc<[CatalogEndpoint]>>,
}

/// A rejected `OUTPACE_CATALOG_HOSTS` value. The message names the 1-based entry and the
/// rule it broke, never the value itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidCatalogHosts {
    entry: Option<usize>,
    reason: &'static str,
}

impl fmt::Display for InvalidCatalogHosts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.entry {
            Some(entry) => write!(f, "entry {entry}: {}", self.reason)?,
            None => f.write_str(self.reason)?,
        }
        f.write_str(SYNTAX_HINT)
    }
}

const SYNTAX_HINT: &str = "; expected comma-separated host[:port] entries such as \
    catalog.example.net, 192.0.2.10:8081 or [2001:db8::10]:8081";

impl std::error::Error for InvalidCatalogHosts {}

impl CatalogHosts {
    /// Parse an ordered, comma-separated `host[:port]` list. Entries are trimmed; the port
    /// defaults to [`DEFAULT_PORT`]; an IPv6 literal takes a port only inside brackets.
    /// Duplicates are kept: they only repeat an attempt within the same deadline.
    pub fn parse(raw: &str) -> Result<Self, InvalidCatalogHosts> {
        let whole = |reason| InvalidCatalogHosts {
            entry: None,
            reason,
        };
        if raw.trim().is_empty() {
            return Err(whole(
                "is empty; unset it to use the built-in catalog hosts",
            ));
        }
        let mut endpoints = Vec::new();
        for (index, entry) in raw.split(',').enumerate() {
            if index == MAX_HOSTS {
                return Err(whole("lists more than 8 catalog hosts"));
            }
            let endpoint = parse_entry(entry.trim()).map_err(|reason| InvalidCatalogHosts {
                entry: Some(index + 1),
                reason,
            })?;
            endpoints.push(endpoint);
        }
        Ok(Self {
            custom: Some(endpoints.into()),
        })
    }

    /// The endpoints in the order a lookup tries them.
    pub fn endpoints(&self) -> &[CatalogEndpoint] {
        self.custom.as_deref().unwrap_or(BUILT_IN)
    }

    /// Whether this is the built-in list.
    pub fn is_built_in(&self) -> bool {
        self.custom.is_none()
    }
}

fn parse_entry(entry: &str) -> Result<CatalogEndpoint, &'static str> {
    if entry.is_empty() {
        return Err("is empty");
    }
    if let Some(rest) = entry.strip_prefix('[') {
        let (inside, after) = rest
            .split_once(']')
            .ok_or("an opening '[' needs a closing ']'")?;
        let ip = inside
            .parse::<Ipv6Addr>()
            .map_err(|_| "brackets must hold an IPv6 address")?;
        let port = match after {
            "" => DEFAULT_PORT,
            _ => parse_port(
                after
                    .strip_prefix(':')
                    .ok_or("only ':port' may follow ']'")?,
            )?,
        };
        return ip_endpoint(IpAddr::V6(ip), port);
    }
    if entry.bytes().filter(|&b| b == b':').count() > 1 {
        // A bare IPv6 literal takes the default port; a port needs brackets.
        let ip = entry
            .parse::<Ipv6Addr>()
            .map_err(|_| "not an IPv6 address; write [address]:port to give it a port")?;
        return ip_endpoint(IpAddr::V6(ip), DEFAULT_PORT);
    }
    let (host, port) = match entry.split_once(':') {
        Some((host, port)) => (host, parse_port(port)?),
        None => (entry, DEFAULT_PORT),
    };
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        return ip_endpoint(IpAddr::V4(ip), port);
    }
    validate_host_name(host)?;
    Ok(CatalogEndpoint::Name {
        host: host.into(),
        port,
    })
}

fn parse_port(port: &str) -> Result<u16, &'static str> {
    const INVALID: &str = "the port must be a number from 1 to 65535";
    if port.is_empty() || port.len() > 5 || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(INVALID);
    }
    match port.parse::<u16>() {
        Ok(0) | Err(_) => Err(INVALID),
        Ok(port) => Ok(port),
    }
}

fn ip_endpoint(ip: IpAddr, port: u16) -> Result<CatalogEndpoint, &'static str> {
    let unusable = match ip {
        IpAddr::V4(ip) => ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast(),
        IpAddr::V6(ip) => ip.is_unspecified() || ip.is_multicast(),
    };
    if unusable {
        return Err("the address must be a unicast host address");
    }
    Ok(CatalogEndpoint::Ip(SocketAddr::new(ip, port)))
}

/// An ASCII host name with an optional trailing dot. The final label cannot
/// be all digits, which excludes abbreviated dotted decimal addresses such as `1.2.3`.
fn validate_host_name(host: &str) -> Result<(), &'static str> {
    const INVALID: &str = "not a valid host name or IP address";
    if host.is_empty() {
        return Err("the host is empty");
    }
    if host.len() > MAX_HOST_NAME {
        return Err("the host name is longer than 250 characters");
    }
    let name = host.strip_suffix('.').unwrap_or(host);
    let mut last = "";
    for label in name.split('.') {
        let bytes = label.as_bytes();
        let valid = !bytes.is_empty()
            && bytes.len() <= 63
            && bytes
                .iter()
                .all(|&b| b.is_ascii_alphanumeric() || b == b'-')
            && bytes[0] != b'-'
            && bytes[bytes.len() - 1] != b'-';
        if !valid {
            return Err(INVALID);
        }
        last = label;
    }
    if last.bytes().all(|b| b.is_ascii_digit()) {
        return Err(INVALID);
    }
    Ok(())
}

/// The installed list; `None` (the built-in list) until a non-default list is installed.
static INSTALLED: RwLock<Option<CatalogHosts>> = RwLock::new(None);

/// Install the process-wide catalog endpoint list, replacing any installed before. Lookups that
/// already started keep the list they took; every later one uses this one. Installing the
/// list already in use changes nothing and logs nothing.
pub fn install(hosts: &CatalogHosts) {
    let mut installed = INSTALLED
        .write()
        .unwrap_or_else(|poison| poison.into_inner());
    let next = (!hosts.is_built_in()).then(|| hosts.clone());
    if *installed == next {
        return;
    }
    *installed = next;
    drop(installed);
    if hosts.is_built_in() {
        crate::alog!("[catalog] using the built-in catalog hosts");
    } else {
        let count = hosts.endpoints().len();
        crate::alog!("[catalog] using {count} configured catalog hosts");
    }
}

/// The endpoints lookups use now: the installed override, else the built-in hosts. A lookup
/// takes this once as it starts; a later [`install`] does not change it mid-lookup.
pub fn current() -> CatalogHosts {
    INSTALLED
        .read()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone()
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoints(raw: &str) -> Vec<String> {
        CatalogHosts::parse(raw)
            .unwrap()
            .endpoints()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn default_is_the_four_built_in_hosts_in_order() {
        let hosts = CatalogHosts::default();
        assert!(hosts.is_built_in());
        let shown: Vec<_> = hosts.endpoints().iter().map(ToString::to_string).collect();
        assert_eq!(
            shown,
            [
                "5.252.161.191:8081",
                "77.120.105.88:8081",
                "64.227.119.64:8081",
                "163.172.187.185:8081",
            ]
        );
        // Nothing installed in this test binary: lookups use the built-in list.
        assert_eq!(current().endpoints(), hosts.endpoints());
        install(&hosts);
        assert!(
            INSTALLED.read().unwrap().is_none(),
            "the default installs nothing"
        );

        // A later install replaces the list for lookups that start afterwards; a lookup that
        // took the list before keeps it. Installing the built-in list again restores it.
        let taken = current();
        let custom = CatalogHosts::parse("192.0.2.10,catalog.example.net:80").unwrap();
        install(&custom);
        assert_eq!(current(), custom);
        let replacement = CatalogHosts::parse("192.0.2.11").unwrap();
        install(&replacement);
        assert_eq!(current().endpoints(), replacement.endpoints());
        assert_eq!(taken.endpoints(), hosts.endpoints());
        install(&hosts);
        assert!(current().is_built_in());
        assert!(INSTALLED.read().unwrap().is_none());
    }

    #[test]
    fn parses_a_mixed_ordered_list_with_default_ports() {
        assert_eq!(
            endpoints(
                " catalog.example.net:80 , 192.0.2.10,[2001:db8::10]:8082,2001:db8::11,\
                 [2001:db8::12],Catalog-2.Example.NET.,192.0.2.10"
            ),
            [
                "catalog.example.net:80",
                "192.0.2.10:8081",
                "[2001:db8::10]:8082",
                "[2001:db8::11]:8081",
                "[2001:db8::12]:8081",
                "Catalog-2.Example.NET.:8081",
                "192.0.2.10:8081",
            ]
        );
        let parsed = CatalogHosts::parse("localhost:65535,127.0.0.1").unwrap();
        assert_eq!(
            parsed.endpoints(),
            [
                CatalogEndpoint::Name {
                    host: "localhost".into(),
                    port: 65535
                },
                CatalogEndpoint::Ip("127.0.0.1:8081".parse().unwrap()),
            ]
        );
        assert!(!parsed.is_built_in());
    }

    #[test]
    fn accepts_exactly_eight_entries() {
        let eight = ["192.0.2.1"; MAX_HOSTS].join(",");
        assert_eq!(endpoints(&eight).len(), MAX_HOSTS);
        let nine = ["192.0.2.1"; MAX_HOSTS + 1].join(",");
        assert!(CatalogHosts::parse(&nine)
            .unwrap_err()
            .to_string()
            .starts_with("lists more than 8 catalog hosts"));
    }

    #[test]
    fn rejects_malformed_values_without_echoing_them() {
        let long_label = format!("{}.example", "a".repeat(64));
        let long_name = format!("{}.example", vec!["a".repeat(60); 5].join("."));
        for (raw, entry, reason) in [
            ("", None, "is empty; unset"),
            ("  ", None, "is empty; unset"),
            ("192.0.2.1,", Some(2), "is empty"),
            (",192.0.2.1", Some(1), "is empty"),
            ("192.0.2.1,,192.0.2.2", Some(2), "is empty"),
            ("192.0.2.1:", Some(1), "the port must"),
            ("192.0.2.1:0", Some(1), "the port must"),
            ("192.0.2.1:65536", Some(1), "the port must"),
            ("192.0.2.1:+80", Some(1), "the port must"),
            ("192.0.2.1:080000", Some(1), "the port must"),
            ("192.0.2.1:80x", Some(1), "the port must"),
            (":8081", Some(1), "the host is empty"),
            ("2001:db8::5:8081x", Some(1), "not an IPv6 address"),
            ("[2001:db8::5", Some(1), "an opening '['"),
            ("[192.0.2.1]:80", Some(1), "brackets must hold"),
            ("[2001:db8::5]8081", Some(1), "only ':port'"),
            ("[2001:db8::5]:", Some(1), "the port must"),
            ("fe80::1%eth0", Some(1), "not an IPv6 address"),
            ("0.0.0.0", Some(1), "the address must be a unicast"),
            ("[::]:8081", Some(1), "the address must be a unicast"),
            ("224.0.0.1", Some(1), "the address must be a unicast"),
            ("255.255.255.255", Some(1), "the address must be a unicast"),
            ("ff02::1", Some(1), "the address must be a unicast"),
            ("256.1.1.1", Some(1), "not a valid host"),
            ("1.2.3", Some(1), "not a valid host"),
            ("http://catalog.example", Some(1), "the port must"),
            ("catalog.example/x", Some(1), "not a valid host"),
            ("catalog_example", Some(1), "not a valid host"),
            ("-catalog.example", Some(1), "not a valid host"),
            ("catalog-.example", Some(1), "not a valid host"),
            ("catalog..example", Some(1), "not a valid host"),
            ("catalog example", Some(1), "not a valid host"),
            ("catalög.example", Some(1), "not a valid host"),
            ("catalog.example\r\nX-y", Some(1), "not a valid host"),
            (long_label.as_str(), Some(1), "not a valid host"),
            (
                long_name.as_str(),
                Some(1),
                "the host name is longer than 250",
            ),
            ("user@catalog.example", Some(1), "not a valid host"),
        ] {
            let error = CatalogHosts::parse(raw).unwrap_err();
            assert_eq!(error.entry, entry, "{raw:?}");
            let message = error.to_string();
            let expected = entry.map_or(String::new(), |entry| format!("entry {entry}: "));
            assert!(
                message.starts_with(&format!("{expected}{reason}")),
                "{raw:?}: {message}"
            );
            let diagnostic = message.trim_end_matches(SYNTAX_HINT);
            if raw.trim().len() > 3 {
                assert!(
                    !diagnostic.contains(raw.trim()),
                    "{raw:?} echoed: {message}"
                );
            }
        }
    }

    #[test]
    fn longest_name_fits_the_bounded_resolver() {
        let name = format!(
            "{}.{}.example",
            vec!["a".repeat(60); 3].join("."),
            "a".repeat(59)
        );
        assert_eq!(name.len(), MAX_HOST_NAME);
        let hosts = CatalogHosts::parse(&format!("{name}:65535")).unwrap();
        assert!(hosts.endpoints()[0].to_string().len() <= 256);
    }
}
