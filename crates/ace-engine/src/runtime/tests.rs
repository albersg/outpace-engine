use super::*;

#[test]
fn search_services_environment_is_separate_strict_and_needs_no_key() {
    let _lock = ENV_LOCK.lock().unwrap();
    let names = [
        "OUTPACE_COMPAT_ACESTREAM_SERVICES",
        "OUTPACE_ACE_COMPAT",
        "OUTPACE_EXPERIMENTAL_ACE_COMPAT",
        "OUTPACE_PRIVATE_PEERS",
    ];
    struct Restore(Vec<(&'static str, Option<std::ffi::OsString>)>);
    impl Drop for Restore {
        fn drop(&mut self) {
            for (name, value) in self.0.drain(..) {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }
    let _restore = Restore(
        names
            .iter()
            .map(|&name| (name, std::env::var_os(name)))
            .collect(),
    );
    for name in names {
        std::env::remove_var(name);
    }
    assert!(!config_from_env().unwrap().acestream_services.enabled);
    std::env::set_var("OUTPACE_ACE_COMPAT", "1");
    assert!(!config_from_env().unwrap().acestream_services.enabled);
    std::env::set_var("OUTPACE_COMPAT_ACESTREAM_SERVICES", "1");
    let c = config_from_env().unwrap();
    assert!(c.acestream_services.enabled);
    std::env::set_var("OUTPACE_ACE_COMPAT", "0");
    assert!(config_from_env().unwrap().acestream_services.enabled);
    for flag in ["", "TRUE", "yes", "2"] {
        std::env::set_var("OUTPACE_COMPAT_ACESTREAM_SERVICES", flag);
        assert!(config_from_env().is_err());
    }
    std::env::set_var("OUTPACE_COMPAT_ACESTREAM_SERVICES", "1");
    std::env::set_var("OUTPACE_PRIVATE_PEERS", "127.0.0.1:8621");
    assert!(config_from_env().is_err());
    std::env::set_var("OUTPACE_COMPAT_ACESTREAM_SERVICES", "0");
    assert!(!config_from_env().unwrap().acestream_services.enabled);
}

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// How a `config_from_env` error names a variable: `path (OUTPACE_NAME)`.
fn named(name: &str) -> String {
    let prop = props::by_env(name).unwrap_or_else(|| panic!("{name} is not registered"));
    format!("{} ({name})", prop.path)
}

struct CompatEnvRestore([Option<std::ffi::OsString>; 2]);

impl CompatEnvRestore {
    fn new() -> Self {
        let names = ["OUTPACE_ACE_COMPAT", "OUTPACE_EXPERIMENTAL_ACE_COMPAT"];
        let old = names.map(std::env::var_os);
        for name in names {
            std::env::remove_var(name);
        }
        Self(old)
    }
}

impl Drop for CompatEnvRestore {
    fn drop(&mut self) {
        for (name, value) in ["OUTPACE_ACE_COMPAT", "OUTPACE_EXPERIMENTAL_ACE_COMPAT"]
            .into_iter()
            .zip(self.0.iter())
        {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }
}

#[test]
fn ace_compat_environment_prefers_canonical_and_strictly_parses_selected_value() {
    let _lock = ENV_LOCK.lock().unwrap();
    let _restore = CompatEnvRestore::new();
    let mut failures = Vec::new();
    macro_rules! check {
        ($condition:expr, $label:expr) => {
            if !$condition {
                failures.push($label);
            }
        };
    }
    macro_rules! check_error_name {
        ($result:expr, $name:literal, $label:expr) => {
            match $result {
                Err(error) => {
                    if !error.to_string().contains($name) {
                        failures.push($label);
                    }
                }
                Ok(_) => failures.push($label),
            }
        };
    }

    check!(
        matches!(config_from_env(), Ok(c) if c.experimental_ace_compat),
        "default is on"
    );
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var("OUTPACE_ACE_COMPAT", value);
        check!(
            matches!(config_from_env(), Ok(c) if c.experimental_ace_compat == expected),
            "canonical boolean values"
        );
    }

    std::env::remove_var("OUTPACE_ACE_COMPAT");
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", value);
        check!(
            matches!(config_from_env(), Ok(c) if c.experimental_ace_compat == expected),
            "legacy fallback values"
        );
    }

    std::env::set_var("OUTPACE_ACE_COMPAT", "0");
    std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", "1");
    check!(
        matches!(config_from_env(), Ok(c) if !c.experimental_ace_compat),
        "canonical false beats legacy true"
    );
    std::env::set_var("OUTPACE_ACE_COMPAT", "1");
    std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", "0");
    check!(
        matches!(config_from_env(), Ok(c) if c.experimental_ace_compat),
        "canonical true beats legacy false"
    );

    std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", "1");
    for value in ["", "yes"] {
        std::env::set_var("OUTPACE_ACE_COMPAT", value);
        check_error_name!(
            config_from_env(),
            "OUTPACE_ACE_COMPAT",
            "invalid canonical fails even with valid legacy"
        );
    }
    std::env::remove_var("OUTPACE_ACE_COMPAT");
    for value in ["", "invalid"] {
        std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", value);
        check_error_name!(
            config_from_env(),
            "OUTPACE_EXPERIMENTAL_ACE_COMPAT",
            "selected invalid legacy value fails"
        );
    }

    std::env::set_var("OUTPACE_ACE_COMPAT", "true");
    check!(
        matches!(config_from_env(), Ok(c) if c.experimental_ace_compat),
        "valid canonical ignores invalid legacy"
    );

    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let non_unicode = std::ffi::OsString::from_vec(vec![0xff]);
        std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", "1");
        std::env::set_var("OUTPACE_ACE_COMPAT", &non_unicode);
        check_error_name!(
            config_from_env(),
            "OUTPACE_ACE_COMPAT",
            "selected canonical non-Unicode fails despite valid legacy"
        );
        std::env::remove_var("OUTPACE_ACE_COMPAT");
        std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", &non_unicode);
        check_error_name!(
            config_from_env(),
            "OUTPACE_EXPERIMENTAL_ACE_COMPAT",
            "selected legacy non-Unicode fails"
        );
        std::env::set_var("OUTPACE_ACE_COMPAT", "true");
        check!(
            matches!(config_from_env(), Ok(c) if c.experimental_ace_compat),
            "canonical ignores non-Unicode legacy"
        );
    }
    drop(_restore);
    drop(_lock);
    assert!(
        failures.is_empty(),
        "failed compatibility cases: {failures:?}"
    );
}

#[tokio::test]
async fn canonical_false_keeps_compat_routes_off_and_native_health_available() {
    use axum::{body::Body, http::Request, http::StatusCode};
    use tower::ServiceExt;

    let _lock = ENV_LOCK.lock().unwrap();
    let _restore = CompatEnvRestore::new();
    std::env::set_var("OUTPACE_ACE_COMPAT", "false");
    std::env::set_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT", "1");
    let config = config_from_env().unwrap();
    let disabled = !config.experimental_ace_compat;

    let app = router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(ProviderRegistry::new()),
        networks: Vec::new(),
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(crate::http::AceSessionStore::default()),
        experimental_ace_compat: config.experimental_ace_compat,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    });
    drop(_restore);
    drop(_lock);
    let health = app
        .clone()
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let compat = app
        .oneshot(
            Request::get("/server/api?method=get_version")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(disabled, "canonical false must override legacy true");
    assert_eq!(health.status(), StatusCode::OK);
    assert_eq!(compat.status(), StatusCode::NOT_FOUND);
}

#[test]
fn daemon_provider_receives_startup_buffer_from_runtime_config() {
    let config = Config {
        startup_buffer: crate::config::StartupBufferConfig {
            target_ms: 10_000,
            max_bytes: 33_554_432,
            timeout_ms: 9_000,
        },
        ..Config::default()
    };
    let provider = ace_provider_from_config(
        AceProvider::new(
            Arc::new(ace_wire::identity::Identity::generate()),
            config.peer_listen.port(),
        ),
        &config,
    );

    assert_eq!(provider.startup_buffer_config(), config.startup_buffer);
}

#[test]
fn daemon_provider_receives_bep9_policy_from_config() {
    for enabled in [false, true] {
        let config = Config {
            bep9_content_id_fallback: enabled,
            ..Config::default()
        };
        let provider = ace_provider_from_config(
            AceProvider::new(Arc::new(ace_wire::identity::Identity::generate()), 0),
            &config,
        );
        assert_eq!(
            crate::ace_provider::test_support::bep9_enabled(&provider),
            enabled
        );
    }
}

struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);

impl EnvRestore {
    fn clear(names: &[&'static str]) -> Self {
        let old = names
            .iter()
            .map(|&name| {
                let value = std::env::var_os(name);
                std::env::remove_var(name);
                (name, value)
            })
            .collect();
        Self(old)
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (name, value) in &self.0 {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }
    }
}

#[test]
fn acestream_identity_defaults_off_and_rejects_bad_overrides() {
    let _guard = ENV_LOCK.lock().unwrap();
    let names = [
        ace_swarm::engine_profile::ENV_IDENTITY,
        ace_swarm::engine_profile::ENV_VERSION,
        ace_swarm::engine_profile::ENV_PLATFORM,
        ace_swarm::engine_profile::ENV_DEVICE_ID,
        ace_swarm::engine_profile::ENV_HARDWARE_KEY,
        ace_swarm::engine_profile::ENV_ASN,
        ace_swarm::engine_profile::ENV_COUNTRY,
        ace_swarm::engine_profile::ENV_USER_AGENT,
    ];
    let _restore = EnvRestore::clear(&names);
    assert!(!config_from_env().unwrap().acestream_identity.enabled);
    std::env::set_var(ace_swarm::engine_profile::ENV_IDENTITY, "0");
    std::env::set_var(ace_swarm::engine_profile::ENV_VERSION, "nope");
    assert!(!config_from_env().unwrap().acestream_identity.enabled);
    let placeholder = "0123456789abcdef0123456789abcdef01234567";
    std::env::set_var(ace_swarm::engine_profile::ENV_IDENTITY, "1");
    std::env::set_var(ace_swarm::engine_profile::ENV_VERSION, "3.1.32");
    std::env::set_var(ace_swarm::engine_profile::ENV_PLATFORM, "linux");
    std::env::set_var(ace_swarm::engine_profile::ENV_DEVICE_ID, placeholder);
    std::env::set_var(ace_swarm::engine_profile::ENV_HARDWARE_KEY, placeholder);
    std::env::set_var(ace_swarm::engine_profile::ENV_ASN, "13335");
    std::env::set_var(ace_swarm::engine_profile::ENV_COUNTRY, "us");
    let settings = config_from_env().unwrap().acestream_identity;
    assert!(settings.enabled);
    assert_eq!(settings.version.as_deref(), Some("3.1.32"));
    assert_eq!(settings.country.as_deref(), Some("us"));
    assert_eq!(settings.device_id.as_deref(), Some(placeholder));
    std::env::set_var(ace_swarm::engine_profile::ENV_VERSION, "3.2");
    let error = config_from_env().unwrap_err().to_string();
    assert!(
        error.contains(ace_swarm::engine_profile::ENV_VERSION),
        "{error}"
    );
    std::env::set_var(ace_swarm::engine_profile::ENV_VERSION, "3.2.11");
    std::env::remove_var(ace_swarm::engine_profile::ENV_COUNTRY);
    let error = config_from_env().unwrap_err().to_string();
    assert!(
        error.contains(ace_swarm::engine_profile::ENV_ASN),
        "{error}"
    );
    std::env::set_var(ace_swarm::engine_profile::ENV_IDENTITY, "yes");
    let error = config_from_env().unwrap_err().to_string();
    assert!(
        error.contains(ace_swarm::engine_profile::ENV_IDENTITY),
        "{error}"
    );
}

#[test]
fn cache_dir_defaults_under_the_selected_data_dir() {
    let _guard = ENV_LOCK.lock().unwrap();
    let _restore = EnvRestore::clear(&["OUTPACE_DATA_DIR", "OUTPACE_CACHE_DIR"]);
    let root = std::env::temp_dir().join("outpace-cache-dir-default-test");

    std::env::set_var("OUTPACE_DATA_DIR", &root);
    let config = config_from_env().unwrap();
    assert_eq!(config.data_dir, root);
    assert_eq!(config.cache_dir, root.join("cache"));

    let explicit = std::env::temp_dir().join("outpace-cache-dir-explicit-test");
    std::env::set_var("OUTPACE_CACHE_DIR", &explicit);
    assert_eq!(config_from_env().unwrap().cache_dir, explicit);
}

#[test]
fn managed_hls_env_defaults_off_and_parses_strictly() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_MANAGED_HLS";
    let _restore = EnvRestore::clear(&[name]);
    assert!(!config_from_env().unwrap().managed_hls);
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var(name, value);
        assert_eq!(config_from_env().unwrap().managed_hls, expected);
    }
    for invalid in ["", "yes", "ture", " 1"] {
        std::env::set_var(name, invalid);
        assert!(config_from_env().unwrap_err().to_string().contains(name));
    }
}

#[test]
fn hls_as_ts_env_defaults_off_and_parses_strictly() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_HLS_AS_TS";
    let _restore = EnvRestore::clear(&[name]);
    assert!(!config_from_env().unwrap().hls_as_ts);
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var(name, value);
        assert_eq!(config_from_env().unwrap().hls_as_ts, expected);
    }
    for invalid in ["", "yes", "ture", " 1"] {
        std::env::set_var(name, invalid);
        assert!(config_from_env().unwrap_err().to_string().contains(name));
    }
}

#[test]
fn enable_cast_env_defaults_off_and_parses_strictly() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_ENABLE_CAST";
    let _restore = EnvRestore::clear(&[name]);
    assert!(!config_from_env().unwrap().enable_cast);
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var(name, value);
        assert_eq!(config_from_env().unwrap().enable_cast, expected);
    }
    for invalid in ["", "yes", " 1"] {
        std::env::set_var(name, invalid);
        assert!(config_from_env().unwrap_err().to_string().contains(name));
    }
}

#[test]
fn allowed_hosts_env_parses_lists_and_rejects_malformed_entries() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_ALLOWED_HOSTS";
    let _restore = EnvRestore::clear(&[name, "OUTPACE_HOST_CHECK", "OUTPACE_PRIVATE_PEERS"]);
    let config = config_from_env().unwrap();
    assert_eq!(config.allowed_hosts, Default::default());
    assert_eq!(
        config.host_check,
        crate::http::host_guard::HostCheck::Default
    );
    std::env::set_var(name, " outpace.example.com, ,*.tail.example ");
    std::env::set_var("OUTPACE_HOST_CHECK", "strict");
    let config = config_from_env().unwrap();
    assert_eq!(
        Vec::<String>::from(config.allowed_hosts),
        ["outpace.example.com", "*.tail.example"]
    );
    assert_eq!(
        config.host_check,
        crate::http::host_guard::HostCheck::Strict
    );
    std::env::set_var("OUTPACE_HOST_CHECK", "secret");
    let error = config_from_env().unwrap_err().to_string();
    assert!(error.starts_with(&named("OUTPACE_HOST_CHECK")), "{error}");
    assert!(!error.contains("secret"), "{error}");
    std::env::remove_var("OUTPACE_HOST_CHECK");
    for invalid in ["outpace.example.com:443", "http://secret.example"] {
        std::env::set_var(name, invalid);
        let error = config_from_env().unwrap_err().to_string();
        assert!(error.starts_with(&named(name)), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }
}

#[test]
fn media_cors_origins_env_is_off_by_default_and_rejects_wildcards() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_MEDIA_CORS_ORIGINS";
    let _restore = EnvRestore::clear(&[name, "OUTPACE_PRIVATE_PEERS"]);
    assert!(config_from_env().unwrap().media_cors_origins.is_empty());
    std::env::set_var(name, " https://Dash.Example.com , http://192.0.2.10:8080 ");
    assert_eq!(
        Vec::<String>::from(config_from_env().unwrap().media_cors_origins),
        ["https://dash.example.com", "http://192.0.2.10:8080"]
    );
    for invalid in ["*", "https://secret.example/path", "secret.example"] {
        std::env::set_var(name, invalid);
        let error = config_from_env().unwrap_err().to_string();
        assert!(error.starts_with(&named(name)), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }
}

#[test]
fn resolvers_env_is_empty_by_default_and_conflicts_with_private_mode() {
    let _guard = ENV_LOCK.lock().unwrap();
    let names = [
        "OUTPACE_RESOLVERS",
        "OUTPACE_RESOLVER_ATTESTERS",
        "OUTPACE_RESOLVER_TEST_TOKEN",
        "OUTPACE_PRIVATE_PEERS",
    ];
    let _restore = EnvRestore::clear(&names);
    assert!(config_from_env().unwrap().resolvers.is_empty());
    std::env::set_var("OUTPACE_RESOLVER_TEST_TOKEN", "synthetic-token-0123456789");
    std::env::set_var(
        "OUTPACE_RESOLVERS",
        "https://resolver.example.invalid token-env=OUTPACE_RESOLVER_TEST_TOKEN",
    );
    let config = config_from_env().unwrap();
    assert_eq!(config.resolvers.resolvers.len(), 1);
    assert!(!format!("{config:?}").contains("synthetic-token"));
    std::env::set_var("OUTPACE_RESOLVERS", "http://resolver.example.invalid");
    let error = config_from_env().unwrap_err().to_string();
    assert!(
        error.starts_with(&format!("{} entry 1", named("OUTPACE_RESOLVERS"))),
        "{error}"
    );
    assert!(!error.contains("example.invalid"), "{error}");
    std::env::set_var("OUTPACE_RESOLVERS", "https://resolver.example.invalid");
    std::env::set_var("OUTPACE_PRIVATE_PEERS", "127.0.0.1:8621");
    let error = config_from_env().unwrap_err().to_string();
    assert!(error.contains("private_mode_conflict_resolvers"), "{error}");
}

#[test]
fn resolver_relay_env_is_off_by_default_and_refuses_a_network_without_tokens() {
    let _guard = ENV_LOCK.lock().unwrap();
    let names = [
        "OUTPACE_RESOLVER_BIND",
        "OUTPACE_RESOLVER_TOKENS",
        "OUTPACE_RESOLVER_TOKENS_FILE",
        "OUTPACE_RESOLVER_RATE",
        "OUTPACE_RESOLVER_CACHE_ENTRIES",
        "OUTPACE_RESOLVER_ATTESTATION_KEY_FILE",
        "OUTPACE_PRIVATE_PEERS",
    ];
    let _restore = EnvRestore::clear(&names);
    assert!(config_from_env().unwrap().relay.is_none());
    std::env::set_var("OUTPACE_RESOLVER_BIND", "0.0.0.0:8653");
    let error = config_from_env().unwrap_err().to_string();
    assert!(error.contains("OUTPACE_RESOLVER_TOKENS"), "{error}");
    std::env::set_var("OUTPACE_RESOLVER_TOKENS", "synthetic-token-0123456789");
    let config = config_from_env().unwrap();
    assert_eq!(config.relay.as_ref().unwrap().token_count(), 1);
    assert!(!format!("{config:?}").contains("synthetic-token"));
    std::env::set_var("OUTPACE_RESOLVER_BIND", "127.0.0.1:8653");
    std::env::set_var("OUTPACE_PRIVATE_PEERS", "127.0.0.1:8621");
    let error = config_from_env().unwrap_err().to_string();
    assert!(
        error.contains("private_mode_conflict_resolver_relay"),
        "{error}"
    );
}

#[tokio::test]
async fn build_runtime_refuses_a_relay_facing_a_network_without_tokens() {
    let root =
        std::env::temp_dir().join(format!("outpace-relay-refusal-{}", rand::random::<u64>()));
    let config = Config {
        data_dir: root.clone(),
        enable_inbound: false,
        relay: Some(crate::relay::RelaySettings::new(
            "0.0.0.0:0".parse().unwrap(),
        )),
        ..Config::default()
    };
    let error = build_runtime(config, vec![])
        .await
        .err()
        .expect("a relay on a non-loopback bind without tokens must not start")
        .to_string();
    assert!(error.contains("OUTPACE_RESOLVER_TOKENS"), "{error}");
    // Refused before anything was written.
    assert!(!root.exists());
}

#[test]
fn the_first_import_works_in_an_attested_only_setup() {
    let _guard = ENV_LOCK.lock().unwrap();
    let _restore = EnvRestore::clear(&[
        "OUTPACE_RESOLVERS",
        "OUTPACE_RESOLVER_ATTESTERS",
        "OUTPACE_DATA_DIR",
        "OUTPACE_CACHE_DIR",
        "OUTPACE_PRIVATE_PEERS",
    ]);
    let root = crate::test_dir::TestDir::new("attested-import");
    let source = root.join("in.resolver-bundle");
    std::fs::write(
        &source,
        include_bytes!("../../../../tests/vectors/open-resolver/unsigned.resolver-bundle"),
    )
    .unwrap();
    std::env::set_var("OUTPACE_DATA_DIR", root.join("data"));
    std::env::set_var(
        "OUTPACE_RESOLVER_ATTESTERS",
        "8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394",
    );
    // `serve` needs a source for the attester keys, and there is none yet...
    assert!(config_from_env().is_err());
    assert_eq!(data_dir_from_env(), root.join("data"));
    // ...which is what this import adds: the descriptors commands read only the data dir.
    crate::cli::run_descriptors(crate::cli::DescriptorsCommand::Import(
        crate::cli::ImportArgs {
            file: source,
            signer: None,
            trust: Some("none".into()),
            force: false,
        },
    ))
    .unwrap();
    let config = config_from_env().unwrap();
    assert_eq!(config.resolvers.imported.len(), 1);
    assert!(!config.resolvers.imported[0].vouches());
}

#[test]
fn catalog_hosts_env_defaults_to_built_ins_and_rejects_malformed_lists() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_CATALOG_HOSTS";
    let _restore = EnvRestore::clear(&[name, "OUTPACE_PRIVATE_PEERS"]);
    assert!(config_from_env().unwrap().catalog_hosts.is_built_in());
    std::env::set_var(
        name,
        " catalog.example.net:80, 192.0.2.10 ,[2001:db8::10]:8082",
    );
    let shown: Vec<_> = config_from_env()
        .unwrap()
        .catalog_hosts
        .endpoints()
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(
        shown,
        [
            "catalog.example.net:80",
            "192.0.2.10:8081",
            "[2001:db8::10]:8082"
        ]
    );
    for invalid in ["", "192.0.2.10,", "192.0.2.10:0", "bad_host.example"] {
        std::env::set_var(name, invalid);
        let error = config_from_env().unwrap_err().to_string();
        assert!(error.starts_with(&named(name)), "{error}");
        assert!(!error.contains("bad_host"), "{error}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        std::env::set_var(name, std::ffi::OsStr::from_bytes(b"192.0.2.10\xff"));
        let error = config_from_env().unwrap_err().to_string();
        assert_eq!(
            error,
            format!("{} must be valid UTF-8", named("OUTPACE_CATALOG_HOSTS"))
        );
    }
    // Private mode never contacts the catalog; a valid list is not a conflict there.
    std::env::set_var(name, "192.0.2.10");
    std::env::set_var("OUTPACE_PRIVATE_PEERS", "127.0.0.1:8621");
    let config = config_from_env().unwrap();
    assert!(config.peer_policy.is_private());
    assert!(!config.catalog_hosts.is_built_in());
}

#[test]
fn metrics_env_defaults_off_and_parses_strictly() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_METRICS";
    let _restore = EnvRestore::clear(&[name]);
    assert!(!config_from_env().unwrap().metrics);
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var(name, value);
        assert_eq!(config_from_env().unwrap().metrics, expected);
    }
    for invalid in ["", "yes", " 1"] {
        std::env::set_var(name, invalid);
        assert!(config_from_env().unwrap_err().to_string().contains(name));
    }
}

#[test]
fn descriptor_fallback_env_defaults_on_bounds_and_disables_with_zero() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES";
    let _restore = EnvRestore::clear(&[name, "OUTPACE_DATA_DIR"]);
    let config = config_from_env().unwrap();
    assert_eq!(config.descriptor_fallback_entries, 64);
    assert_eq!(
        config.descriptor_fallback_dir(),
        config.data_dir.join("descriptors"),
        "outside the cache dir, which disk mode wipes at startup"
    );
    for (value, expected) in [("0", 0), ("1", 1), ("512", 512)] {
        std::env::set_var(name, value);
        assert_eq!(
            config_from_env().unwrap().descriptor_fallback_entries,
            expected
        );
    }
    for invalid in ["", "-1", "513", "64 ", "many"] {
        std::env::set_var(name, invalid);
        assert!(config_from_env().unwrap_err().to_string().contains(name));
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        std::env::set_var(name, std::ffi::OsStr::from_bytes(b"6\xff"));
        assert!(config_from_env().unwrap_err().to_string().contains(name));
    }
}

#[tokio::test]
async fn direct_config_rejects_an_oversized_descriptor_fallback_before_any_disk_work() {
    let root = crate::test_dir::TestDir::absent("descriptor-entries");
    let config = Config {
        data_dir: root.to_path_buf(),
        descriptor_fallback_entries: MAX_DESCRIPTOR_FALLBACK_ENTRIES + 1,
        enable_inbound: false,
        ..Config::default()
    };
    let error = build_runtime(config, vec![])
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES"),
        "{error}"
    );
    assert!(
        !root.exists(),
        "validation runs before any directory is created"
    );
}

#[test]
fn daemon_provider_receives_descriptor_fallback_from_config() {
    for (entries, enabled) in [(0, false), (8, true)] {
        let config = Config {
            descriptor_fallback_entries: entries,
            ..Config::default()
        };
        let provider = ace_provider_from_config(
            AceProvider::new(Arc::new(ace_wire::identity::Identity::generate()), 0),
            &config,
        );
        assert_eq!(
            crate::ace_provider::test_support::descriptor_fallback_enabled(&provider),
            enabled
        );
    }
}

#[test]
fn bep9_fallback_env_defaults_off_and_parses_strictly() {
    let _guard = ENV_LOCK.lock().unwrap();
    let name = "OUTPACE_BEP9_CONTENT_ID_FALLBACK";
    let old = std::env::var_os(name);
    std::env::remove_var(name);
    assert!(!config_from_env().unwrap().bep9_content_id_fallback);
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var(name, value);
        assert_eq!(
            config_from_env().unwrap().bep9_content_id_fallback,
            expected
        );
    }
    for invalid in ["", "yes", "TRUE", " true", "1 "] {
        std::env::set_var(name, invalid);
        assert!(config_from_env().unwrap_err().to_string().contains(name));
    }
    match old {
        Some(value) => std::env::set_var(name, value),
        None => std::env::remove_var(name),
    }
}

#[test]
fn live_audio_normalization_defaults_off_and_validates_shared_executable_only_when_enabled() {
    let _guard = ENV_LOCK.lock().unwrap();
    let names = [
        "OUTPACE_LIVE_AUDIO_NORMALIZE",
        "OUTPACE_HLS_AUDIO_NORMALIZE",
        "OUTPACE_FFMPEG_PATH",
    ];
    let old = names.map(std::env::var_os);
    for name in names {
        std::env::remove_var(name);
    }
    assert!(!config_from_env().unwrap().live_audio_normalize);
    std::env::set_var(names[2], "");
    assert!(
        config_from_env().is_ok(),
        "disabled modes never need an executable"
    );
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var(names[0], value);
        std::env::set_var(names[2], "ffmpeg-test");
        let config = config_from_env().unwrap();
        assert_eq!(config.live_audio_normalize, expected);
        assert!(
            !config.hls_audio.normalize,
            "live opt-in does not alter the HLS-only switch"
        );
    }
    for value in ["", "yes", "TRUE", " true", "1 "] {
        std::env::set_var(names[0], value);
        assert!(config_from_env()
            .unwrap_err()
            .to_string()
            .contains(names[0]));
    }
    std::env::set_var(names[0], "true");
    std::env::set_var(names[2], "");
    assert!(config_from_env()
        .unwrap_err()
        .to_string()
        .contains(names[2]));
    for (name, value) in names.into_iter().zip(old) {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
}

#[test]
fn hls_audio_normalization_env_defaults_off_and_parses_only_exact_booleans() {
    let _guard = ENV_LOCK.lock().unwrap();
    let normalize = "OUTPACE_HLS_AUDIO_NORMALIZE";
    let ffmpeg = "OUTPACE_FFMPEG_PATH";
    let old_normalize = std::env::var_os(normalize);
    let old_ffmpeg = std::env::var_os(ffmpeg);
    std::env::remove_var(normalize);
    std::env::remove_var(ffmpeg);
    assert!(!config_from_env().unwrap().hls_audio.normalize);
    assert_eq!(
        config_from_env().unwrap().hls_audio.ffmpeg_path,
        std::path::Path::new("ffmpeg")
    );
    for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
        std::env::set_var(normalize, value);
        assert_eq!(config_from_env().unwrap().hls_audio.normalize, expected);
    }
    for invalid in ["", "yes", "TRUE", " true", "1 "] {
        std::env::set_var(normalize, invalid);
        assert!(config_from_env()
            .unwrap_err()
            .to_string()
            .contains(normalize));
    }
    std::env::set_var(normalize, "true");
    std::env::set_var(ffmpeg, "");
    assert!(config_from_env().unwrap_err().to_string().contains(ffmpeg));
    match old_normalize {
        Some(value) => std::env::set_var(normalize, value),
        None => std::env::remove_var(normalize),
    }
    match old_ffmpeg {
        Some(value) => std::env::set_var(ffmpeg, value),
        None => std::env::remove_var(ffmpeg),
    }
}

#[test]
fn rtmp_bind_env_override_sets_config_rtmp_bind() {
    let _guard = ENV_LOCK.lock().unwrap();
    let old = std::env::var_os("OUTPACE_RTMP_BIND");

    std::env::set_var("OUTPACE_RTMP_BIND", "127.0.0.1:19935");
    let config = config_from_env();
    match old {
        Some(value) => std::env::set_var("OUTPACE_RTMP_BIND", value),
        None => std::env::remove_var("OUTPACE_RTMP_BIND"),
    }

    let config = config.unwrap();
    assert_eq!(config.rtmp_bind, "127.0.0.1:19935".parse().unwrap());
}

#[test]
fn broadcast_trackers_env_override_parsing() {
    let _g = ENV_LOCK.lock().unwrap();
    let old = std::env::var_os("OUTPACE_TRACKERS");

    let default: Vec<String> = DEFAULT_BROADCAST_TRACKERS
        .iter()
        .map(|s| s.to_string())
        .collect();

    // Unset -> untouched defaults.
    std::env::remove_var("OUTPACE_TRACKERS");
    assert_eq!(broadcast_trackers_from_env(), default);

    // Blank / whitespace-only -> defaults (treated as unset).
    std::env::set_var("OUTPACE_TRACKERS", "   ");
    assert_eq!(broadcast_trackers_from_env(), default);

    // Single URL fully replaces the default.
    std::env::set_var("OUTPACE_TRACKERS", "udp://a.local:1/announce");
    assert_eq!(
        broadcast_trackers_from_env(),
        vec!["udp://a.local:1/announce".to_string()]
    );

    // Multiple, comma-separated, with surrounding whitespace and a trailing comma.
    std::env::set_var(
        "OUTPACE_TRACKERS",
        " udp://a.local:1/announce , udp://b.local:2/announce ,",
    );
    assert_eq!(
        broadcast_trackers_from_env(),
        vec![
            "udp://a.local:1/announce".to_string(),
            "udp://b.local:2/announce".to_string(),
        ]
    );

    // Malformed entry (no scheme) is dropped; valid siblings survive.
    std::env::set_var("OUTPACE_TRACKERS", "udp://a.local:1/announce,not-a-url");
    assert_eq!(
        broadcast_trackers_from_env(),
        vec!["udp://a.local:1/announce".to_string()]
    );

    // All entries malformed -> empty list; we deliberately do NOT fall back to the public
    // default (the operator opted out of it), so the broadcast is DHT-only rather than
    // silently re-announced on t1.torrentstream.org.
    std::env::set_var("OUTPACE_TRACKERS", "nope,also-bad");
    assert!(broadcast_trackers_from_env().is_empty());

    // Non-udp and uppercase-UDP schemes are KEPT (minted for other descriptor consumers)
    // even though outpace itself won't self-announce to them (warn-only path).
    std::env::set_var(
        "OUTPACE_TRACKERS",
        "http://t.local/announce,UDP://h.local:1/announce,udp://a.local:1/announce",
    );
    assert_eq!(
        broadcast_trackers_from_env(),
        vec![
            "http://t.local/announce".to_string(),
            "UDP://h.local:1/announce".to_string(),
            "udp://a.local:1/announce".to_string(),
        ]
    );

    // Over-long entries are dropped (announce path would skip them anyway).
    let long = format!("udp://{}:1/announce", "h".repeat(300));
    std::env::set_var(
        "OUTPACE_TRACKERS",
        format!("{long},udp://a.local:1/announce"),
    );
    assert_eq!(
        broadcast_trackers_from_env(),
        vec!["udp://a.local:1/announce".to_string()]
    );

    // The kept list is clamped to the announce path's MAX_TRACKERS cap.
    let many: Vec<String> = (0..70).map(|i| format!("udp://t{i}.local:1/a")).collect();
    std::env::set_var("OUTPACE_TRACKERS", many.join(","));
    let clamped = broadcast_trackers_from_env();
    assert_eq!(clamped.len(), ace_swarm::discover::MAX_TRACKERS);
    assert_eq!(clamped[..], many[..ace_swarm::discover::MAX_TRACKERS]);

    match old {
        Some(v) => std::env::set_var("OUTPACE_TRACKERS", v),
        None => std::env::remove_var("OUTPACE_TRACKERS"),
    }
}

#[test]
fn tracker_entry_classification_matches_self_announce_reality() {
    use TrackerEntryClass::*;
    // Self-announced: only a literal lowercase udp:// scheme (what
    // ace_swarm::discover::resolve_trackers strips).
    assert_eq!(classify_tracker_entry("udp://t.local:1/announce"), Udp);
    // Kept-but-warned: well-formed, but outpace never self-announces to these.
    assert_eq!(
        classify_tracker_entry("http://t.local/announce"),
        NonUdpScheme
    );
    assert_eq!(
        classify_tracker_entry("ws://t.local/announce"),
        NonUdpScheme
    );
    assert_eq!(
        classify_tracker_entry("UDP://t.local:1/announce"),
        NonUdpScheme,
        "resolve_trackers only matches lowercase udp://, so uppercase must be flagged"
    );
    // Dropped-and-warned.
    assert_eq!(classify_tracker_entry("t.local:1"), Malformed);
    assert_eq!(classify_tracker_entry("://rest"), Malformed);
    assert_eq!(classify_tracker_entry("udp://"), Malformed);
    let long = format!("udp://{}:1/a", "h".repeat(300));
    assert_eq!(classify_tracker_entry(&long), TooLong);
}

#[tokio::test]
async fn minted_broadcast_descriptor_reflects_tracker_override() {
    // Resolve the override under the env lock, then drop the guard before the async mint so a
    // std mutex is never held across an await.
    let trackers = {
        let _g = ENV_LOCK.lock().unwrap();
        let old = std::env::var_os("OUTPACE_TRACKERS");
        std::env::set_var(
            "OUTPACE_TRACKERS",
            "udp://priv.local:1337/announce,udp://priv2.local:2/announce",
        );
        let t = broadcast_trackers_from_env();
        match old {
            Some(v) => std::env::set_var("OUTPACE_TRACKERS", v),
            None => std::env::remove_var("OUTPACE_TRACKERS"),
        }
        t
    };

    let reg = crate::broadcast::BroadcastRegistry::new();
    let seed = ace_swarm::listen::SeedRegistry::new();
    let bc = reg.mint("t", &trackers, &seed, 1 << 20).await.unwrap();
    let decoded = ace_wire::transport::decode_transport(&bc.transport_bytes).unwrap();
    assert_eq!(
        decoded.trackers,
        vec![
            "udp://priv.local:1337/announce".to_string(),
            "udp://priv2.local:2/announce".to_string(),
        ],
        "minted descriptor must carry the OUTPACE_TRACKERS override, not the public default"
    );
}

#[test]
fn broadcast_urls_use_raw_and_rtmp_labels() {
    let http = "127.0.0.1:6878".parse().unwrap();
    let rtmp = "127.0.0.1:1935".parse().unwrap();
    let urls = broadcast_ingest_urls(http, rtmp, None, "mychan");

    assert_eq!(urls.raw, "http://127.0.0.1:6878/broadcast/mychan");
    assert_eq!(urls.rtmp, "rtmp://127.0.0.1:1935/live/mychan");
}

#[test]
fn broadcast_urls_use_public_host_for_displayed_hosts() {
    let http = "0.0.0.0:6878".parse().unwrap();
    let rtmp = "0.0.0.0:1935".parse().unwrap();
    let urls = broadcast_ingest_urls(http, rtmp, Some("stream.example".to_string()), "mychan");

    assert_eq!(urls.raw, "http://stream.example:6878/broadcast/mychan");
    assert_eq!(urls.rtmp, "rtmp://stream.example:1935/live/mychan");
}

#[test]
fn broadcast_urls_use_bracketed_ipv6_bind_hosts() {
    let http = "[::1]:6878".parse().unwrap();
    let rtmp = "[::1]:1935".parse().unwrap();
    let urls = broadcast_ingest_urls(http, rtmp, None, "mychan");

    assert_eq!(urls.raw, "http://[::1]:6878/broadcast/mychan");
    assert_eq!(urls.rtmp, "rtmp://[::1]:1935/live/mychan");
}

#[test]
fn parses_playback_policy_and_distinguishes_absent_prefetch() {
    let _g = ENV_LOCK.lock().unwrap();
    let names = [
        "OUTPACE_PREBUFFER_MS",
        "OUTPACE_PREBUFFER_BYTES",
        "OUTPACE_PREBUFFER_TIMEOUT_MS",
        "OUTPACE_HLS_STARTUP_SEGMENTS",
        "OUTPACE_HLS_STARTUP_TIMEOUT_MS",
        "OUTPACE_PREFETCH_PIECES",
        "OUTPACE_SKIP_REPEATS",
        "OUTPACE_SESSION_BUFFER",
    ];
    let old: Vec<_> = names.iter().map(std::env::var_os).collect();
    for name in names {
        std::env::remove_var(name);
    }

    let c = config_from_env().unwrap();
    assert_eq!(c.prefetch_pieces, None);
    assert!(c.skip_repeats);

    std::env::set_var("OUTPACE_SKIP_REPEATS", "0");
    std::env::set_var("OUTPACE_PREBUFFER_MS", "12000");
    std::env::set_var("OUTPACE_PREBUFFER_BYTES", "33554432");
    std::env::set_var("OUTPACE_PREBUFFER_TIMEOUT_MS", "9000");
    std::env::set_var("OUTPACE_HLS_STARTUP_SEGMENTS", "3");
    std::env::set_var("OUTPACE_HLS_STARTUP_TIMEOUT_MS", "18000");
    std::env::set_var("OUTPACE_PREFETCH_PIECES", "32");
    std::env::set_var("OUTPACE_SESSION_BUFFER", "512");
    let c = config_from_env().unwrap();
    assert_eq!(c.startup_buffer.target_ms, 12_000);
    assert_eq!(c.startup_buffer.max_bytes, 33_554_432);
    assert_eq!(c.startup_buffer.timeout_ms, 9_000);
    assert_eq!(c.hls.startup_segments, 3);
    assert_eq!(c.hls.startup_timeout_ms, 18_000);
    assert_eq!(c.prefetch_pieces, Some(32));
    assert_eq!(c.session_buffer, 512);
    assert!(!c.skip_repeats);

    std::env::set_var("OUTPACE_PREFETCH_PIECES", "8");
    assert_eq!(config_from_env().unwrap().prefetch_pieces, Some(8));

    for (name, value) in names.into_iter().zip(old) {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
}

#[test]
fn history_env_defaults_off_and_validates_budgets() {
    let _g = ENV_LOCK.lock().unwrap();
    let names = [
        "OUTPACE_HISTORY_SECONDS",
        "OUTPACE_HISTORY_BYTES",
        "OUTPACE_HISTORY_TOTAL_BYTES",
    ];
    let old: Vec<_> = names.iter().map(std::env::var_os).collect();
    for name in names {
        std::env::remove_var(name);
    }

    let c = config_from_env().unwrap();
    assert!(!c.hls_history.enabled());
    assert_eq!(c.hls_history, crate::config::HlsHistoryConfig::default());
    assert_eq!(c.hls_history.max_bytes, 128 * 1024 * 1024);
    assert_eq!(c.hls_history.global_max_bytes, 256 * 1024 * 1024);

    std::env::set_var("OUTPACE_HISTORY_SECONDS", "600");
    std::env::set_var("OUTPACE_HISTORY_BYTES", "1048576");
    std::env::set_var("OUTPACE_HISTORY_TOTAL_BYTES", "2097152");
    let c = config_from_env().unwrap();
    assert!(c.hls_history.enabled());
    assert_eq!(c.hls_history.max_seconds, 600);
    assert_eq!(c.hls_history.max_bytes, 1_048_576);
    assert_eq!(c.hls_history.global_max_bytes, 2_097_152);

    std::env::set_var("OUTPACE_HISTORY_SECONDS", "3601");
    assert!(config_from_env().is_err());
    std::env::set_var("OUTPACE_HISTORY_SECONDS", "600");
    std::env::set_var("OUTPACE_HISTORY_TOTAL_BYTES", "1048575");
    assert!(config_from_env().is_err(), "total must cover per-source");
    std::env::set_var("OUTPACE_HISTORY_TOTAL_BYTES", "2097152");
    std::env::set_var("OUTPACE_HISTORY_BYTES", "187");
    assert!(config_from_env().is_err());
    std::env::set_var("OUTPACE_HISTORY_BYTES", "-1");
    assert!(config_from_env().is_err());

    for (name, value) in names.into_iter().zip(old) {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
}

#[test]
fn port_mapping_env_overrides_parse_and_default_off() {
    let _g = ENV_LOCK.lock().unwrap();
    // Default: no env set -> port mapping is off, backend auto, no external override.
    std::env::remove_var("OUTPACE_ENABLE_PORT_MAPPING");
    std::env::remove_var("OUTPACE_PORT_MAP_BACKEND");
    std::env::remove_var("OUTPACE_PORT_MAP_EXTERNAL_PORT");
    let c = config_from_env().unwrap();
    assert!(!c.enable_port_mapping);
    assert_eq!(c.port_map_backend, ace_swarm::portmap::PortMapBackend::Auto);
    assert_eq!(c.port_map_external_port, None);

    // Overrides applied.
    std::env::set_var("OUTPACE_ENABLE_PORT_MAPPING", "1");
    std::env::set_var("OUTPACE_PORT_MAP_BACKEND", "natpmp");
    std::env::set_var("OUTPACE_PORT_MAP_EXTERNAL_PORT", "9000");
    let c = config_from_env().unwrap();
    assert!(c.enable_port_mapping);
    assert_eq!(
        c.port_map_backend,
        ace_swarm::portmap::PortMapBackend::Natpmp
    );
    assert_eq!(c.port_map_external_port, Some(9000));

    std::env::remove_var("OUTPACE_ENABLE_PORT_MAPPING");
    std::env::remove_var("OUTPACE_PORT_MAP_BACKEND");
    std::env::remove_var("OUTPACE_PORT_MAP_EXTERNAL_PORT");
}

#[test]
fn exposed_boolean_gates_use_one_strict_parser() {
    let _g = ENV_LOCK.lock().unwrap();
    let _restore = CompatEnvRestore::new();
    let mut config_errors = Vec::new();
    let names = [
        "OUTPACE_ENABLE_SEEDING",
        "OUTPACE_ENABLE_INBOUND",
        "OUTPACE_ADOPT_INBOUND",
        "OUTPACE_ENABLE_PORT_MAPPING",
        "OUTPACE_ACE_COMPAT",
        "OUTPACE_EXPERIMENTAL_ACE_COMPAT",
        "OUTPACE_BEP9_CONTENT_ID_FALLBACK",
    ];
    for name in names {
        if name == "OUTPACE_ACE_COMPAT" || name == "OUTPACE_EXPERIMENTAL_ACE_COMPAT" {
            std::env::remove_var("OUTPACE_ACE_COMPAT");
            std::env::remove_var("OUTPACE_EXPERIMENTAL_ACE_COMPAT");
        }
        std::env::remove_var(name);
        for (value, expected) in [("1", true), ("true", true), ("0", false), ("false", false)] {
            std::env::set_var(name, value);
            assert_eq!(
                bool_from_env(name).unwrap(),
                Some(expected),
                "{name}={value}"
            );
        }
        std::env::set_var(name, "ture");
        match config_from_env() {
            Ok(_) => config_errors.push(format!("{name} malformed value was accepted")),
            Err(error) => {
                let error = error.to_string();
                if !error.contains(name) || !error.contains("expected one of") {
                    config_errors.push(format!("{name} unexpected error: {error}"));
                }
            }
        }
        std::env::remove_var(name);
    }
    drop(_restore);
    drop(_g);
    assert!(config_errors.is_empty(), "{config_errors:?}");
}

#[tokio::test]
async fn mapped_port_replaces_local_port_and_loss_falls_back() {
    use ace_swarm::portmap::MappedEndpoint;
    use std::time::Duration;

    const LOCAL: u16 = 8621;
    const EXTERNAL: u16 = 49152;
    let (mapped_tx, mapped_rx) = tokio::sync::watch::channel(None);
    let (announce_tx, mut announce_rx) = tokio::sync::watch::channel(Some(LOCAL));
    assert_eq!(*announce_rx.borrow(), Some(LOCAL));
    tokio::spawn(propagate_mapped_announce_port(
        mapped_rx,
        announce_tx,
        LOCAL,
    ));

    mapped_tx
        .send(Some(MappedEndpoint {
            external_ip: None,
            external_port: EXTERNAL,
            lease_duration: Duration::from_secs(3600),
            backend: "test",
        }))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while *announce_rx.borrow_and_update() != Some(EXTERNAL) {
            announce_rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(*announce_rx.borrow_and_update(), Some(EXTERNAL));

    drop(mapped_tx);
    tokio::time::timeout(Duration::from_secs(1), announce_rx.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*announce_rx.borrow(), Some(LOCAL));
}

#[test]
fn invalid_port_map_backend_env_is_rejected() {
    let _g = ENV_LOCK.lock().unwrap();
    std::env::set_var("OUTPACE_PORT_MAP_BACKEND", "bogus");
    let err = config_from_env().err();
    std::env::remove_var("OUTPACE_PORT_MAP_BACKEND");
    assert!(err.is_some(), "invalid backend must be rejected");
}

#[test]
fn rejects_zero_session_buffer() {
    let _g = ENV_LOCK.lock().unwrap();
    std::env::set_var("OUTPACE_SESSION_BUFFER", "0");
    let err = config_from_env().err();
    std::env::remove_var("OUTPACE_SESSION_BUFFER");
    assert!(err.is_some(), "session_buffer=0 must be rejected");
}

#[test]
fn admission_config_default_zero_positive_invalid() {
    let _g = ENV_LOCK.lock().unwrap();
    let key = "OUTPACE_MAX_SESSIONS";
    std::env::remove_var(key);
    assert_eq!(config_from_env().unwrap().max_sessions, 0);
    for (value, expected) in [("0", 0), ("3", 3)] {
        std::env::set_var(key, value);
        assert_eq!(config_from_env().unwrap().max_sessions, expected);
    }
    for value in ["-1", "no", "", "999999999999999999999999999999999999999"] {
        std::env::set_var(key, value);
        assert!(config_from_env().is_err());
    }
    std::env::remove_var(key);
}

#[test]
fn default_config_has_live_recovery_and_hls_defaults() {
    let c = Config::default();
    assert_eq!(c.live_recovery.request_timeout_ms, 1500);
    assert_eq!(c.live_recovery.stale_upstream_timeout_ms, 12000);
    assert_eq!(c.live_recovery.request_check_interval_ms, 1000);
    assert_eq!(c.live_recovery.max_active_upstreams, 4);
    assert_eq!(c.live_recovery.max_parallel_connect, 12);
    assert_eq!(c.live_recovery.max_piece_advance, 256);
    assert_eq!(c.live_recovery.max_reasm_pieces_ahead, 512);
    assert_eq!(c.hls.segment_packets, 65_536);
    assert_eq!(c.hls.window_segments, 8);
    assert_eq!(c.hls.segment_duration_ms, 5000);
    assert_eq!(c.hls.startup_segments, 6);
    assert_eq!(c.hls.startup_timeout_ms, 45_000);
}

#[test]
fn parses_live_recovery_and_hls_knobs() {
    let _g = ENV_LOCK.lock().unwrap();
    let keys = [
        "OUTPACE_REQUEST_TIMEOUT_MS",
        "OUTPACE_STALE_UPSTREAM_TIMEOUT_MS",
        "OUTPACE_REQUEST_CHECK_INTERVAL_MS",
        "OUTPACE_MAX_ACTIVE_UPSTREAMS",
        "OUTPACE_MAX_PARALLEL_CONNECT",
        "OUTPACE_MAX_PIECE_ADVANCE",
        "OUTPACE_MAX_REASM_PIECES_AHEAD",
        "OUTPACE_HLS_SEGMENT_PACKETS",
        "OUTPACE_HLS_WINDOW_SEGMENTS",
        "OUTPACE_HLS_SEGMENT_DURATION_MS",
    ];
    for key in keys {
        std::env::remove_var(key);
    }
    std::env::set_var("OUTPACE_REQUEST_TIMEOUT_MS", "2500");
    std::env::set_var("OUTPACE_STALE_UPSTREAM_TIMEOUT_MS", "10000");
    std::env::set_var("OUTPACE_REQUEST_CHECK_INTERVAL_MS", "500");
    std::env::set_var("OUTPACE_MAX_ACTIVE_UPSTREAMS", "3");
    std::env::set_var("OUTPACE_MAX_PARALLEL_CONNECT", "9");
    std::env::set_var("OUTPACE_MAX_PIECE_ADVANCE", "128");
    std::env::set_var("OUTPACE_MAX_REASM_PIECES_AHEAD", "256");
    std::env::set_var("OUTPACE_HLS_SEGMENT_PACKETS", "64");
    std::env::set_var("OUTPACE_HLS_WINDOW_SEGMENTS", "7");
    std::env::set_var("OUTPACE_HLS_SEGMENT_DURATION_MS", "1500");

    let c = config_from_env().unwrap();

    assert_eq!(c.live_recovery.request_timeout_ms, 2500);
    assert_eq!(c.live_recovery.stale_upstream_timeout_ms, 10000);
    assert_eq!(c.live_recovery.request_check_interval_ms, 500);
    assert_eq!(c.live_recovery.max_active_upstreams, 3);
    assert_eq!(c.live_recovery.max_parallel_connect, 9);
    assert_eq!(c.live_recovery.max_piece_advance, 128);
    assert_eq!(c.live_recovery.max_reasm_pieces_ahead, 256);
    assert_eq!(c.hls.segment_packets, 64);
    assert_eq!(c.hls.window_segments, 7);
    assert_eq!(c.hls.segment_duration_ms, 1500);

    for key in keys {
        std::env::remove_var(key);
    }
}

#[test]
fn rejects_invalid_live_recovery_relationships() {
    let _g = ENV_LOCK.lock().unwrap();
    std::env::set_var("OUTPACE_REQUEST_TIMEOUT_MS", "12000");
    std::env::set_var("OUTPACE_STALE_UPSTREAM_TIMEOUT_MS", "12000");
    let err = config_from_env().unwrap_err().to_string();
    std::env::remove_var("OUTPACE_REQUEST_TIMEOUT_MS");
    std::env::remove_var("OUTPACE_STALE_UPSTREAM_TIMEOUT_MS");
    assert!(
        err.contains("stream.recovery.request_timeout_ms (OUTPACE_REQUEST_TIMEOUT_MS) must be < stream.recovery.stale_upstream_timeout_ms (OUTPACE_STALE_UPSTREAM_TIMEOUT_MS)"),
        "unexpected error: {err}"
    );
}

#[test]
fn rejects_hls_segment_byte_count_overflow() {
    let _g = ENV_LOCK.lock().unwrap();
    std::env::set_var("OUTPACE_HLS_SEGMENT_PACKETS", usize::MAX.to_string());
    let err = config_from_env().unwrap_err().to_string();
    std::env::remove_var("OUTPACE_HLS_SEGMENT_PACKETS");
    assert!(
        err.contains("OUTPACE_HLS_SEGMENT_PACKETS")
            && (err.contains("byte count overflows") || err.contains("object limit")),
        "unexpected error: {err}"
    );
}

#[test]
fn parses_cache_type_and_dir() {
    let _g = ENV_LOCK.lock().unwrap();
    std::env::set_var("OUTPACE_CACHE_TYPE", "disk");
    std::env::set_var("OUTPACE_CACHE_DIR", "/tmp/outpace-cache-test");
    let c = config_from_env().unwrap();
    assert_eq!(c.cache_type, CacheType::Disk);
    assert_eq!(
        c.cache_dir,
        std::path::PathBuf::from("/tmp/outpace-cache-test")
    );
    std::env::remove_var("OUTPACE_CACHE_TYPE");
    std::env::remove_var("OUTPACE_CACHE_DIR");
}

#[test]
fn rejects_invalid_cache_type() {
    let _g = ENV_LOCK.lock().unwrap();
    std::env::set_var("OUTPACE_CACHE_TYPE", "nvme");
    let err = config_from_env().err();
    std::env::remove_var("OUTPACE_CACHE_TYPE");
    assert!(err.is_some(), "unknown cache type must be rejected");
}

#[test]
fn disk_cache_may_be_nested_under_data_dir() {
    let root = crate::test_dir::TestDir::absent("safe-cache-paths");
    let mut config = Config {
        data_dir: root.to_path_buf(),
        cache_type: CacheType::Disk,
        cache_dir: root.join("state/../cache"),
        ..Config::default()
    };
    prepare_disk_cache_paths(&mut config).unwrap();
    assert!(config.cache_dir.starts_with(&config.data_dir));
}

#[test]
fn disk_cache_inside_the_descriptor_store_is_rejected() {
    let root = crate::test_dir::TestDir::absent("cache-in-descriptors");
    for cache_dir in [root.join("descriptors"), root.join("descriptors/cache")] {
        let mut config = Config {
            data_dir: root.to_path_buf(),
            cache_type: CacheType::Disk,
            cache_dir,
            ..Config::default()
        };
        assert!(preflight_disk_cache_paths(&config)
            .unwrap_err()
            .to_string()
            .contains("descriptor store"));
        assert!(prepare_disk_cache_paths(&mut config)
            .unwrap_err()
            .to_string()
            .contains("last-known-good descriptors"));
    }
}

#[test]
fn disk_cache_inside_the_relay_cache_is_rejected() {
    let root =
        std::env::temp_dir().join(format!("outpace-cache-in-relay-{}", rand::random::<u64>()));
    for cache_dir in [
        root.join("resolver-relay"),
        root.join("resolver-relay/cache"),
    ] {
        let mut config = Config {
            data_dir: root.clone(),
            cache_type: CacheType::Disk,
            cache_dir,
            ..Config::default()
        };
        assert!(preflight_disk_cache_paths(&config)
            .unwrap_err()
            .to_string()
            .contains("resolver relay"));
        assert!(prepare_disk_cache_paths(&mut config)
            .unwrap_err()
            .to_string()
            .contains("resolver relay"));
    }
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn disk_cache_equal_to_data_dir_is_rejected_before_cleanup() {
    let root = crate::test_dir::TestDir::new("cache-equals-data");
    let marker = root.join("persistent-state");
    std::fs::write(&marker, b"keep").unwrap();
    let config = Config {
        data_dir: root.to_path_buf(),
        cache_type: CacheType::Disk,
        cache_dir: root.to_path_buf(),
        enable_inbound: false,
        ..Config::default()
    };

    let error = build_runtime(config, vec![])
        .await
        .err()
        .expect("equal cache/data paths must fail")
        .to_string();
    assert!(
        error.contains("must not equal or contain"),
        "unexpected error: {error}"
    );
    assert!(
        marker.exists(),
        "validation must run before destructive cache cleanup"
    );
}

#[tokio::test]
async fn disk_cache_ancestor_of_data_dir_is_rejected_before_cleanup() {
    let root = crate::test_dir::TestDir::absent("cache-contains-data");
    let data_dir = root.join("persistent");
    std::fs::create_dir_all(&data_dir).unwrap();
    let marker = data_dir.join("identity-and-broadcast-state");
    std::fs::write(&marker, b"keep").unwrap();
    let config = Config {
        data_dir,
        cache_type: CacheType::Disk,
        cache_dir: root.to_path_buf(),
        enable_inbound: false,
        ..Config::default()
    };

    let error = build_runtime(config, vec![])
        .await
        .err()
        .expect("a cache containing the data directory must fail")
        .to_string();
    assert!(
        error.contains("must not equal or contain"),
        "unexpected error: {error}"
    );
    assert!(
        marker.exists(),
        "validation must run before destructive cache cleanup"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_sensitive_parent_path_cannot_bypass_cache_guard() {
    use std::os::unix::fs::symlink;

    let root = crate::test_dir::TestDir::absent("cache-symlink-parent");
    let a = root.join("a");
    let b = root.join("b");
    let symlink_target = b.join("sub");
    let data_dir = b.join("state");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&symlink_target).unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();
    symlink(&symlink_target, a.join("link")).unwrap();
    let marker = data_dir.join("MUST_SURVIVE");
    std::fs::write(&marker, b"persistent state").unwrap();

    let config = Config {
        data_dir,
        cache_type: CacheType::Disk,
        // Filesystem resolution is `<target-of-link>/..` = `b`, not lexical `a`.
        cache_dir: a.join("link/.."),
        enable_inbound: false,
        ..Config::default()
    };

    let error = build_runtime(config, vec![])
        .await
        .err()
        .expect("symlink-sensitive cache ancestor must fail")
        .to_string();
    assert!(
        error.contains("must not equal or contain"),
        "unexpected error: {error}"
    );
    assert!(
        marker.exists(),
        "validated cache path and deleted path must have identical filesystem semantics"
    );
}

#[tokio::test]
async fn disk_cache_sibling_of_data_dir_does_not_wipe_unrelated_contents() {
    let root = crate::test_dir::TestDir::absent("cache-sibling");
    let data_dir = root.join("data");
    let cache_dir = root.join("cache");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    let canary = cache_dir.join("MUST_SURVIVE");
    std::fs::write(&canary, b"unrelated").unwrap();

    let config = Config {
        data_dir,
        cache_type: CacheType::Disk,
        cache_dir: cache_dir.clone(),
        enable_inbound: false,
        ..Config::default()
    };

    let result = build_runtime(config, vec![]).await;
    assert!(
        canary.exists(),
        "disk cache cleanup must not wipe a sibling directory's unrelated contents"
    );
    let error = result
        .err()
        .expect("an unmarked cache directory must not be wiped")
        .to_string();
    assert!(
        error.contains("dedicated Outpace cache") || error.contains(".outpace-cache"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn disk_cache_fresh_empty_dir_is_marked_and_starts() {
    let root = crate::test_dir::TestDir::absent("cache-fresh");
    let data_dir = root.join("data");
    let cache_dir = data_dir.join("cache");
    let config = Config {
        data_dir,
        cache_type: CacheType::Disk,
        cache_dir: cache_dir.clone(),
        enable_inbound: false,
        ..Config::default()
    };

    build_runtime(config, vec![])
        .await
        .expect("a fresh empty cache directory must start");
    assert!(
        cache_dir.join(".outpace-cache").is_file(),
        "first startup must mark the cache so later wipes are allowed"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn disk_cache_symlink_sentinel_does_not_authorize_wipe() {
    use std::os::unix::fs::symlink;

    let root = crate::test_dir::TestDir::absent("cache-linked-marker");
    let cache_dir = root.join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();
    let canary = cache_dir.join("MUST_SURVIVE");
    std::fs::write(&canary, b"unrelated").unwrap();
    let link_target = root.join("external-file");
    std::fs::write(&link_target, b"external data").unwrap();
    symlink(&link_target, cache_dir.join(DISK_CACHE_SENTINEL)).unwrap();

    let config = Config {
        data_dir: root.join("data"),
        cache_type: CacheType::Disk,
        cache_dir,
        enable_inbound: false,
        ..Config::default()
    };
    let result = build_runtime(config, vec![]).await;
    let canary_bytes = std::fs::read(canary).ok();
    let target_bytes = std::fs::read(link_target).unwrap();

    assert_eq!(
        canary_bytes.as_deref(),
        Some(b"unrelated".as_slice()),
        "a linked sentinel must not authorize deleting unrelated contents"
    );
    assert_eq!(target_bytes, b"external data");
    let error = result
        .err()
        .expect("a symlink sentinel must be rejected")
        .to_string();
    assert!(error.contains("dedicated Outpace cache"), "{error}");
}

#[tokio::test]
async fn disk_cache_with_sentinel_still_wipes_leftover_files() {
    let root = crate::test_dir::TestDir::absent("cache-marked");
    let data_dir = root.join("data");
    let cache_dir = root.join("cache");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    // Operators may explicitly dedicate an existing cache using an empty regular marker.
    std::fs::write(cache_dir.join(".outpace-cache"), b"").unwrap();
    let leftover = cache_dir.join("orphan");
    std::fs::write(&leftover, b"stale").unwrap();

    let config = Config {
        data_dir,
        cache_type: CacheType::Disk,
        cache_dir: cache_dir.clone(),
        enable_inbound: false,
        ..Config::default()
    };

    build_runtime(config, vec![])
        .await
        .expect("a marked cache directory must still be wipeable");
    assert!(
        !leftover.exists(),
        "a dedicated cache must still be cleared at startup"
    );
    assert!(
        cache_dir.join(".outpace-cache").is_file(),
        "the sentinel must be rewritten after the wipe"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn disk_cache_wipe_keeps_the_recent_peer_hints_of_public_mode_only() {
    use std::os::unix::fs::PermissionsExt;
    for private in [false, true] {
        let root = crate::test_dir::TestDir::absent("cache-hints");
        let data_dir = root.join("data");
        let cache_dir = root.join("cache");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&cache_dir).unwrap();
        std::fs::write(cache_dir.join(DISK_CACHE_SENTINEL), b"").unwrap();
        let set_mode = |path: &std::path::Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        set_mode(&cache_dir, 0o700);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let saved = format!(
            "OUTPACE-WARM-1\n{} {now} D 1.2.3.4 23456\n",
            "00".repeat(20)
        );
        let hints = cache_dir.join("recent-peers-v1");
        std::fs::write(&hints, &saved).unwrap();
        set_mode(&hints, 0o600);
        let pieces = cache_dir.join("pieces");
        std::fs::create_dir(&pieces).unwrap();
        std::fs::write(pieces.join("0"), b"stale").unwrap();

        let mut config = Config {
            data_dir,
            cache_type: CacheType::Disk,
            cache_dir: cache_dir.clone(),
            enable_inbound: false,
            ..Config::default()
        };
        if private {
            config.peer_policy =
                ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234"))
                    .unwrap();
        }
        build_runtime(config, vec![]).await.unwrap();
        assert!(!pieces.exists(), "stale pieces must still be cleared");
        let mode = std::fs::metadata(&cache_dir).unwrap().permissions().mode();
        if !private && mode & 0o022 != 0 {
            continue; // A umask that lets others write here: no hints are stored, as always.
        }
        assert_eq!(
            std::fs::read_to_string(&hints).ok(),
            (!private).then_some(saved),
            "private={private}"
        );
    }
}

#[test]
fn simulated_32_bit_memory_cache_enforces_conservative_boundary() {
    let object_limit = i32::MAX as u64;
    let safe_limit = safe_in_memory_pool_limit(object_limit);
    let mut config = Config {
        cache_type: CacheType::Memory,
        seed_store_bytes: safe_limit,
        ..Config::default()
    };
    validate_cache_budget_for_object_limit(&config, object_limit).unwrap();

    config.seed_store_bytes = safe_limit + 1;
    let err = validate_cache_budget_for_object_limit(&config, object_limit).unwrap_err();
    assert!(
        err.contains("OUTPACE_SEED_STORE_BYTES"),
        "unexpected error: {err}"
    );

    config.cache_type = CacheType::Disk;
    config.seed_store_bytes = u64::MAX;
    validate_cache_budget_for_object_limit(&config, object_limit).unwrap();
}

#[tokio::test]
async fn build_runtime_reloads_persisted_broadcasts_and_serves_them() {
    use crate::broadcast::BroadcastRegistry;

    let data_dir = crate::test_dir::TestDir::new("rt-test");

    // Mint a broadcast under this data_dir with a throwaway registry (writes the record),
    // capturing its identity, then drop the registry to simulate a shutdown.
    let infohash = {
        let seed = ace_swarm::listen::SeedRegistry::new();
        let reg = BroadcastRegistry::with_persist(
            &data_dir,
            CacheType::Memory,
            std::path::PathBuf::new(),
        );
        let bc = reg.mint("news", &[], &seed, 1 << 20).await.unwrap();
        bc.infohash
    };

    // A fresh daemon start over the same data_dir must reload it and serve it.
    // `enable_inbound` off keeps the reload path offline — this test covers reload+serve,
    // not the (network) self-announce that a reloaded broadcast would otherwise spawn.
    let config = Config {
        data_dir: data_dir.to_path_buf(),
        networks: vec![],
        enable_inbound: false,
        ..Config::default()
    };
    let runtime = build_runtime(config, vec![]).await.unwrap();

    let reloaded = runtime.broadcasts.registry.get("news").await;
    assert!(
        reloaded.is_some(),
        "persisted broadcast reloaded into the registry"
    );
    assert_eq!(
        reloaded.unwrap().infohash,
        infohash,
        "identity survives restart"
    );
    assert!(
        runtime.seed_registry.serves(&infohash),
        "reloaded broadcast is immediately servable"
    );
}

#[tokio::test]
async fn build_runtime_wires_max_unchoked_without_error() {
    let dir = crate::test_dir::TestDir::new("rt-mu");
    let config = Config {
        data_dir: dir.to_path_buf(),
        cache_dir: dir.join("cache"),
        max_unchoked: 2,
        enable_inbound: true,
        bind: "127.0.0.1:0".parse().unwrap(),
        peer_listen: "127.0.0.1:0".parse().unwrap(),
        rtmp_bind: "127.0.0.1:0".parse().unwrap(),
        ..Config::default()
    };
    let runtime = build_runtime(config, vec![]).await.unwrap();
    assert_eq!(runtime.config.max_unchoked, 2);
    assert!(
        runtime.reachability.is_some(),
        "a reachability monitor exists when inbound serving is on"
    );
}

#[tokio::test]
async fn reachability_monitor_is_absent_when_inbound_is_disabled() {
    // Issue #22 task 5: with inbound serving off we can never be dialed, so the whole
    // reachability feature must be inert — no monitor is created, nothing harvests `yourip`
    // or counts inbound peers, and the status logger never runs.
    let dir = crate::test_dir::TestDir::new("rt-reach");
    let config = Config {
        data_dir: dir.to_path_buf(),
        cache_dir: dir.join("cache"),
        networks: vec![],
        enable_inbound: false,
        bind: "127.0.0.1:0".parse().unwrap(),
        peer_listen: "127.0.0.1:0".parse().unwrap(),
        rtmp_bind: "127.0.0.1:0".parse().unwrap(),
        ..Config::default()
    };
    let runtime = build_runtime(config, vec![]).await.unwrap();
    assert!(
        runtime.reachability.is_none(),
        "no reachability monitor when inbound serving is disabled"
    );
}

#[test]
fn utf8_value_separates_missing_from_non_unicode() {
    assert_eq!(
        utf8_value(Ok("x".to_owned()), || "bad"),
        Ok(Some("x".to_owned()))
    );
    assert_eq!(
        utf8_value(Err(std::env::VarError::NotPresent), || "bad"),
        Ok(None)
    );
    assert_eq!(
        utf8_value(
            Err(std::env::VarError::NotUnicode(std::ffi::OsString::from(
                "x"
            ))),
            || "bad"
        ),
        Err("bad")
    );
}

#[cfg(unix)]
#[test]
fn env_override_rejects_non_utf8_and_names_the_variable_in_parser_errors() {
    use std::os::unix::ffi::OsStrExt;
    const NAME: &str = "OUTPACE_SEED_TTL_SECS";
    let prop = &props::STORE_SEED_TTL_SECS;
    let _lock = ENV_LOCK.lock().unwrap();
    let _restore = EnvRestore::clear(&[NAME]);

    let mut slot = 7u64;
    env_override(&mut slot, prop).unwrap();
    assert_eq!(slot, 7, "unset keeps the default");

    std::env::set_var(NAME, std::ffi::OsStr::from_bytes(b"9\xff"));
    let error = env_override(&mut slot, prop).unwrap_err().to_string();
    assert_eq!(error, "OUTPACE_SEED_TTL_SECS must be valid UTF-8");
    assert_eq!(slot, 7, "a rejected value leaves the slot untouched");

    std::env::set_var(NAME, "42");
    env_override(&mut slot, prop).unwrap();
    assert_eq!(slot, 42);

    std::env::set_var(NAME, "nope");
    let error = env_override(&mut slot, prop).unwrap_err().to_string();
    let parser = "nope".parse::<u64>().unwrap_err().to_string();
    assert_eq!(error, format!("OUTPACE_SEED_TTL_SECS: {parser}"));
    assert_eq!(
        props::annotate_env_error(error.into()).to_string(),
        format!("store.seed.ttl_secs (OUTPACE_SEED_TTL_SECS): {parser}")
    );
    assert_eq!(slot, 42, "a parse failure leaves the slot untouched");
}

/// #674: a non-path variable with a non-UTF-8 value stops startup with an error naming it,
/// instead of silently reading as unset.
#[cfg(unix)]
#[test]
fn non_path_variables_reject_non_utf8() {
    use std::os::unix::ffi::OsStrExt;
    let names = [
        "OUTPACE_BIND",
        "OUTPACE_RTMP_BIND",
        "OUTPACE_PEER_LISTEN",
        "OUTPACE_PORT_MAP_BACKEND",
        "OUTPACE_PREFETCH_PIECES",
        "OUTPACE_HOST_CHECK",
        "OUTPACE_CACHE_TYPE",
        "OUTPACE_ALLOW_NON_GLOBAL_BROADCAST_SOURCE",
        "OUTPACE_TRACKERS",
        "OUTPACE_ACE_PEERS",
        "OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT",
    ];
    let _lock = ENV_LOCK.lock().unwrap();
    let _restore = EnvRestore::clear(&names);
    config_from_env().unwrap();
    for name in names {
        std::env::set_var(name, std::ffi::OsStr::from_bytes(b"1\xff"));
        match config_from_env() {
            Ok(_) => panic!("{name}: a non-UTF-8 value was ignored"),
            Err(error) => assert_eq!(
                error.to_string(),
                format!("{} must be valid UTF-8", named(name))
            ),
        }
        std::env::remove_var(name);
    }
}

/// #674: path variables keep a non-UTF-8 value instead of falling back to the default.
#[cfg(unix)]
#[test]
fn path_variables_accept_non_utf8() {
    use std::os::unix::ffi::OsStrExt;
    let _lock = ENV_LOCK.lock().unwrap();
    let _restore = EnvRestore::clear(&["OUTPACE_DATA_DIR", "OUTPACE_CACHE_DIR"]);
    let root = std::env::temp_dir().join("outpace-non-utf8-path-test");
    let data = root.join(std::ffi::OsStr::from_bytes(b"data-\xff"));
    let cache = root.join(std::ffi::OsStr::from_bytes(b"cache-\xff"));

    std::env::set_var("OUTPACE_DATA_DIR", &data);
    assert_eq!(data_dir_from_env(), data);
    let config = config_from_env().unwrap();
    assert_eq!(config.data_dir, data);
    assert_eq!(config.cache_dir, data.join("cache"));

    std::env::set_var("OUTPACE_CACHE_DIR", &cache);
    assert_eq!(config_from_env().unwrap().cache_dir, cache);
}

#[tokio::test]
async fn accepting_guard_clears_the_flag_when_the_serve_task_is_cancelled() {
    let accepting = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let flag = accepting.clone();
    let task = tokio::spawn(async move {
        let _accepting = AcceptingGuard(flag);
        std::future::pending::<()>().await;
    });
    tokio::task::yield_now().await;
    assert!(accepting.load(std::sync::atomic::Ordering::Relaxed));
    task.abort();
    let _ = task.await;
    assert!(!accepting.load(std::sync::atomic::Ordering::Relaxed));
}

/// #794: the environment variables that were read where they are used now set properties in
/// the snapshot, with the same semantics: the non-global opt-ins only for exactly `1`, and
/// `OUTPACE_SEED_DEBUG` for any value, even empty or `0`.
#[test]
fn moved_switches_keep_their_environment_semantics() {
    let names = [
        "OUTPACE_TRACKER_ALLOW_NON_GLOBAL",
        "OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT",
        "OUTPACE_SEED_DEBUG",
    ];
    let _lock = ENV_LOCK.lock().unwrap();
    let _restore = EnvRestore::clear(&names);
    let config = config_from_env().unwrap();
    assert!(!config.tracker_allow_non_global);
    assert!(!config.transport_allow_non_global);
    assert!(!config.seed_debug);
    for value in ["0", "true", "", " 1"] {
        std::env::set_var("OUTPACE_TRACKER_ALLOW_NON_GLOBAL", value);
        std::env::set_var("OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT", value);
        let config = config_from_env().unwrap();
        assert!(!config.tracker_allow_non_global, "{value:?}");
        assert!(!config.transport_allow_non_global, "{value:?}");
    }
    std::env::set_var("OUTPACE_TRACKER_ALLOW_NON_GLOBAL", "1");
    std::env::set_var("OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT", "1");
    let config = config_from_env().unwrap();
    assert!(config.tracker_allow_non_global && config.transport_allow_non_global);
    for value in ["", "0", "1"] {
        std::env::set_var("OUTPACE_SEED_DEBUG", value);
        assert!(config_from_env().unwrap().seed_debug, "{value:?}");
    }
}
