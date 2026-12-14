//! `outpace config`, `--config`, `--set` and `OUTPACE_DEFAULTS_FILE`, end to end through the
//! binary, so every case gets its own process environment.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};

#[allow(dead_code)]
#[path = "../src/test_dir.rs"]
mod test_dir;
use test_dir::TestDir;

/// The binary with no inherited `OUTPACE_*` variable, its platform config directory pointed at
/// `dir`, and its data directory inside `dir`.
fn outpace(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_outpace"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("OUTPACE_") {
            command.env_remove(name);
        }
    }
    command
        .env("XDG_CONFIG_HOME", dir.join("xdg"))
        .env("HOME", dir.join("home"))
        .env("OUTPACE_DATA_DIR", dir.join("data"));
    command
}

fn run(command: &mut Command) -> (bool, String, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = command.output().unwrap();
    (
        status.success(),
        String::from_utf8_lossy(&stdout).into_owned(),
        String::from_utf8_lossy(&stderr).into_owned(),
    )
}

fn line<'a>(show: &'a str, path: &str) -> &'a str {
    let prefix = format!("{path} = ");
    show.lines()
        .find(|line| line.starts_with(&prefix))
        .unwrap_or_else(|| panic!("{path} missing from:\n{show}"))
}

#[test]
fn layers_rank_default_image_file_env_cli() {
    let dir = TestDir::new("config-cli-layers");
    let defaults = dir.join("image-defaults.toml");
    std::fs::write(
        &defaults,
        "[http]\nbind = \"0.0.0.0:6878\"\n[broadcast.ingest.rtmp]\nbind = \"0.0.0.0:1935\"\n[engine]\nmax_sessions = 1\n",
    )
    .unwrap();
    let config = dir.join("outpace.toml");
    std::fs::write(
        &config,
        "# operator file\n[http]\nbind = \"127.0.0.1:7000\"\n\n[stream.hls]\nwindow_segments = 10\nstartup_segments = 4\n[engine]\nmax_sessions = 2\n",
    )
    .unwrap();
    let (ok, show, stderr) = run(outpace(&dir)
        .args(["config", "show", "--config"])
        .arg(&config)
        .args(["--set", "engine.max_sessions=3"])
        .env("OUTPACE_DEFAULTS_FILE", &defaults)
        .env("OUTPACE_HLS_WINDOW_SEGMENTS", "12"));
    assert!(ok, "{stderr}");
    assert_eq!(
        line(&show, "http.bind"),
        "http.bind = \"127.0.0.1:7000\"  # file"
    );
    assert_eq!(
        line(&show, "broadcast.ingest.rtmp.bind"),
        "broadcast.ingest.rtmp.bind = \"0.0.0.0:1935\"  # image"
    );
    assert_eq!(
        line(&show, "stream.hls.window_segments"),
        "stream.hls.window_segments = 12  # env:OUTPACE_HLS_WINDOW_SEGMENTS"
    );
    assert_eq!(
        line(&show, "engine.max_sessions"),
        "engine.max_sessions = 3  # cli"
    );
    assert_eq!(
        line(&show, "peer.listen"),
        "peer.listen = \"0.0.0.0:8621\"  # default"
    );

    // The same layers validate together: `check` passes, and the merged values are those
    // `serve` would use.
    let (ok, stdout, stderr) = run(outpace(&dir)
        .args(["--config"])
        .arg(&config)
        .args(["config", "check", "--set", "engine.max_sessions=3"])
        .env("OUTPACE_DEFAULTS_FILE", &defaults)
        .env("OUTPACE_HLS_WINDOW_SEGMENTS", "12"));
    assert!(ok, "{stderr}");
    assert!(stdout.starts_with("outpace config: valid"), "{stdout}");

    // `--layers` lists every layer that sets a property.
    let (ok, show, _) = run(outpace(&dir)
        .args([
            "config",
            "show",
            "--layers",
            "--prefix",
            "http.bind",
            "--config",
        ])
        .arg(&config)
        .env("OUTPACE_DEFAULTS_FILE", &defaults)
        .env("OUTPACE_BIND", "127.0.0.1:7001"));
    assert!(ok);
    assert!(
        show.contains("http.bind = \"127.0.0.1:7001\"  # env:OUTPACE_BIND"),
        "{show}"
    );
    assert!(show.contains("#   image    \"0.0.0.0:6878\""), "{show}");
    assert!(
        show.contains("#   file     \"127.0.0.1:7000\" (line 3)"),
        "{show}"
    );
    assert!(!show.contains("stream.hls"), "{show}");
}

#[test]
fn an_invalid_merged_value_names_the_file_and_line() {
    let dir = TestDir::new("config-cli-invalid");
    let config = dir.join("outpace.toml");
    std::fs::write(
        &config,
        "[stream.hls]\nwindow_segments = 2\nstartup_segments = 6\n",
    )
    .unwrap();
    let (ok, _, stderr) = run(outpace(&dir)
        .args(["config", "check", "--config"])
        .arg(&config));
    assert!(!ok);
    assert!(stderr.contains("stream.hls.startup_segments"), "{stderr}");
    assert!(
        stderr.contains(&format!("is set in {}, line 3", config.display())),
        "{stderr}"
    );
    // `serve` stops on the same error, before any listener opens.
    let (ok, _, stderr) = run(outpace(&dir)
        .args(["serve", "--config"])
        .arg(&config)
        .env("OUTPACE_BIND", "127.0.0.1:0")
        .env("OUTPACE_RTMP_BIND", "127.0.0.1:0"));
    assert!(!ok);
    assert!(stderr.contains("stream.hls.startup_segments"), "{stderr}");

    std::fs::write(&config, "[stream.hls]\nwindow_segment = 2\n").unwrap();
    let (ok, _, stderr) = run(outpace(&dir)
        .args(["config", "show", "--config"])
        .arg(&config));
    assert!(!ok);
    assert!(
        stderr.contains("line 2: unknown property stream.hls.window_segment"),
        "{stderr}"
    );
    // A load error prints like every other startup error, not as a debug struct.
    assert!(!stderr.contains("LoadError"), "{stderr}");
    let config_error = run(outpace(&dir)
        .args(["config", "check", "--config"])
        .arg(&config))
    .2;
    let other_error = run(outpace(&dir).args(["config", "show", "--prefix", "nope"])).2;
    assert!(config_error.starts_with("Error: \""), "{config_error}");
    assert!(other_error.starts_with("Error: \""), "{other_error}");

    // A malformed --set never echoes its argument, which may hold a secret.
    let (ok, _, stderr) = run(outpace(&dir).args([
        "config",
        "check",
        "--set",
        "proxy.url:socks5://u:hunter2@h:1",
    ]));
    assert!(!ok);
    assert!(
        stderr.contains("--set: expected PATH=VALUE (for proxy.url)"),
        "{stderr}"
    );
    assert!(!stderr.contains("hunter2"), "{stderr}");
}

#[test]
fn env_values_shown_paste_into_the_config_file() {
    let dir = TestDir::new("config-cli-env-paste");
    let env = [
        ("OUTPACE_ALLOWED_HOSTS", "tv.example,*.lan"),
        (
            "OUTPACE_BROADCAST_OPTIONS",
            r#"{"sports":{"video":true,"segment_secs":2}}"#,
        ),
        ("OUTPACE_TRACKER_ALLOW_NON_GLOBAL", "1"),
        ("OUTPACE_SEED_DEBUG", "0"),
        ("OUTPACE_ACE_COMPAT", "1"),
        ("OUTPACE_HLS_WINDOW_SEGMENTS", "10"),
    ];
    let paths = [
        "http.allowed_hosts",
        "broadcast.options",
        "discovery.tracker_allow_non_global",
        "diagnostics.seed_debug",
        "compat.enabled",
        "stream.hls.window_segments",
    ];
    let mut command = outpace(&dir);
    command.args(["config", "show", "--no-config"]);
    for (name, value) in env {
        command.env(name, value);
    }
    let (ok, show, stderr) = run(&mut command);
    assert!(ok, "{stderr}");
    // Each env line, pasted into a config file, gives the same shown value from the file.
    let mut pasted = String::new();
    for path in paths {
        let line = line(&show, path);
        assert!(line.contains("# env:"), "{line}");
        pasted.push_str(line.split("  # ").next().unwrap());
        pasted.push('\n');
    }
    let config = dir.join("pasted.toml");
    std::fs::write(&config, &pasted).unwrap();
    let (ok, from_file, stderr) = run(outpace(&dir)
        .args(["config", "show", "--config"])
        .arg(&config));
    assert!(ok, "{pasted}\n{stderr}");
    for path in paths {
        let file_line = line(&from_file, path);
        assert!(file_line.ends_with("# file"), "{file_line}");
        assert_eq!(
            file_line.split("  # ").next(),
            line(&show, path).split("  # ").next(),
            "{pasted}"
        );
    }
    assert!(line(&show, "http.allowed_hosts")
        .starts_with(r#"http.allowed_hosts = ["tv.example", "*.lan"]"#));
    assert!(line(&show, "diagnostics.seed_debug").starts_with("diagnostics.seed_debug = true"));
}

#[test]
fn config_file_selection() {
    let dir = TestDir::new("config-cli-selection");
    let platform = dir.join("xdg").join("outpace");
    std::fs::create_dir_all(&platform).unwrap();
    std::fs::write(platform.join("outpace.toml"), "engine.max_sessions = 5\n").unwrap();
    let named = dir.join("named.toml");
    std::fs::write(&named, "engine.max_sessions = 6\n").unwrap();

    let show = |command: &mut Command| {
        let (ok, show, stderr) =
            run(command.args(["config", "show", "--prefix", "engine.max_sessions"]));
        assert!(ok, "{stderr}");
        line(&show, "engine.max_sessions").to_owned()
    };
    // The platform default, then OUTPACE_CONFIG, then --config.
    assert_eq!(show(&mut outpace(&dir)), "engine.max_sessions = 5  # file");
    assert_eq!(
        show(outpace(&dir).env("OUTPACE_CONFIG", &named)),
        "engine.max_sessions = 6  # file"
    );
    assert_eq!(
        show(
            outpace(&dir)
                .env("OUTPACE_CONFIG", dir.join("missing.toml"))
                .arg("--config")
                .arg(&named)
        ),
        "engine.max_sessions = 6  # file"
    );
    // --no-config reads none; a missing file is an empty layer.
    assert_eq!(
        show(outpace(&dir).arg("--no-config")),
        "engine.max_sessions = 0  # default"
    );
    assert_eq!(
        show(outpace(&dir).env("OUTPACE_CONFIG", dir.join("missing.toml"))),
        "engine.max_sessions = 0  # default"
    );
    // A defaults file must exist.
    let (ok, _, stderr) = run(outpace(&dir)
        .args(["config", "check"])
        .env("OUTPACE_DEFAULTS_FILE", dir.join("missing.toml")));
    assert!(!ok);
    assert!(stderr.contains("cannot read defaults file"), "{stderr}");
    let (ok, _, _) = run(outpace(&dir).args(["config", "check", "--config", "x", "--no-config"]));
    assert!(!ok);
}

#[test]
fn secrets_are_never_shown() {
    let dir = TestDir::new("config-cli-secrets");
    let config = dir.join("outpace.toml");
    std::fs::write(
        &config,
        "[proxy]\nurl = \"socks5://user:SYNTHETIC_FILE_SECRET@192.0.2.1:1080\"\n",
    )
    .unwrap();
    let (ok, show, stderr) = run(outpace(&dir)
        .args([
            "config",
            "show",
            "--layers",
            "--prefix",
            "proxy",
            "--prefix",
            "relay.tokens",
            "--config",
        ])
        .arg(&config)
        .env("OUTPACE_RESOLVER_TOKENS", "SYNTHETIC_ENV_SECRET"));
    assert!(ok, "{stderr}");
    assert!(show.contains("proxy.url = (set)  # file"), "{show}");
    assert!(
        show.contains("relay.tokens = (set)  # env:OUTPACE_RESOLVER_TOKENS"),
        "{show}"
    );
    assert!(!show.contains("SYNTHETIC_"), "{show}");
}

#[test]
fn file_values_reach_settings_read_where_they_are_used() {
    // Exact-`1` switches and lists read outside `config_from_env` see the file too: an
    // explicit tracker list conflicts with private mode exactly as the variable does.
    let dir = TestDir::new("config-cli-external");
    let config = dir.join("outpace.toml");
    std::fs::write(
        &config,
        "discovery.trackers = [\"udp://192.0.2.1:2710/announce\"]\nprivate.peers = [\"192.0.2.10:8621\"]\n",
    )
    .unwrap();
    let (ok, _, stderr) = run(outpace(&dir)
        .args(["config", "check", "--config"])
        .arg(&config));
    assert!(
        !ok,
        "an explicit tracker list must conflict with private mode"
    );
    assert!(stderr.contains("private"), "{stderr}");
}

#[test]
fn schema_lists_every_property() {
    let dir = TestDir::new("config-cli-schema");
    // The schema reads no layers, so a broken config file does not stop it.
    std::fs::write(dir.join("broken.toml"), "[[").unwrap();
    let (ok, json, stderr) = run(outpace(&dir)
        .args(["config", "schema", "--config"])
        .arg(dir.join("broken.toml")));
    assert!(ok, "{stderr}");
    let schema: serde_json::Value = serde_json::from_str(&json).unwrap();
    let properties = schema["properties"].as_array().unwrap();
    assert_eq!(properties.len(), ace_engine::props::PROPS.len());
    let bind = properties
        .iter()
        .find(|prop| prop["path"] == "http.bind")
        .unwrap();
    assert_eq!(bind["env"], "OUTPACE_BIND");
    assert_eq!(bind["default"], "127.0.0.1:6878");
    assert_eq!(bind["apply"], "reload");
    assert_eq!(bind["reload_unit"], "http");
    assert_eq!(bind["applies"], "reload");
    let (ok, markdown, _) = run(outpace(&dir).args(["config", "schema", "--format", "markdown"]));
    assert!(ok);
    assert!(
        markdown.contains(
            "| `http.bind` | `OUTPACE_BIND` | `addr` | `\"127.0.0.1:6878\"` | reload | reload (http) |"
        ),
        "{markdown}"
    );
}

#[test]
fn healthcheck_finds_the_bind_through_the_layers() {
    let dir = TestDir::new("config-cli-healthcheck");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0u8; 512];
        let _ = stream.read(&mut request);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
    });
    let defaults = dir.join("image-defaults.toml");
    std::fs::write(&defaults, "http.bind = \"0.0.0.0:1\"\n").unwrap();
    let config = dir.join("outpace.toml");
    // A wildcard bind is probed on loopback.
    std::fs::write(
        &config,
        format!("http.bind = \"0.0.0.0:{}\"\n", addr.port()),
    )
    .unwrap();
    let (ok, _, stderr) = run(outpace(&dir)
        .args(["healthcheck", "--config"])
        .arg(&config)
        .env("OUTPACE_DEFAULTS_FILE", &defaults));
    assert!(ok, "{stderr}");
    assert!(
        stderr.contains(&format!("127.0.0.1:{} healthy", addr.port())),
        "{stderr}"
    );
    server.join().unwrap();
}
