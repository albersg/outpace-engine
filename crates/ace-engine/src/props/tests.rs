use super::*;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// Variable families that are test or harness hooks, not settings. The same list as
/// `TEST_ONLY_VARS` in `tools/docs/check_reference.py`; a trailing `*` matches any suffix.
const TEST_ONLY_VARS: &[&str] = &[
    "OUTPACE_TEST_*",
    "OUTPACE_RUN_*",
    "OUTPACE_DHT_COMPARE_*",
    "OUTPACE_CAST_LIVE",
];

const SCOPES: &[&str] = &[
    "engine",
    "http",
    "compat",
    "identity",
    "stream",
    "peer",
    "store",
    "discovery",
    "relay",
    "broadcast",
    "support",
    "cast",
    "proxy",
    "private",
    "diagnostics",
];

fn test_only(name: &str) -> bool {
    TEST_ONLY_VARS
        .iter()
        .any(|pattern| match pattern.strip_suffix('*') {
            Some(prefix) => name.starts_with(prefix),
            None => name == *pattern,
        })
}

fn registry_env_names() -> BTreeSet<&'static str> {
    PROPS
        .iter()
        .flat_map(|prop| std::iter::once(prop.env).chain(prop.aliases.iter().copied()))
        .collect()
}

#[test]
fn registry_env_names_equal_the_variables_the_source_reads() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut scanned = BTreeSet::new();
    let mut outside_registry = BTreeSet::new();
    for path in rust_sources(&root.join("crates")) {
        let source = std::fs::read_to_string(&path).unwrap();
        let is_registry = path.ends_with("ace-engine/src/props.rs");
        for literal in string_literals(&source) {
            for name in env_names_in(&literal) {
                if test_only(&name) || layers::SOURCE_SELECTORS.contains(&name.as_str()) {
                    continue;
                }
                if !is_registry {
                    outside_registry.insert(name.clone());
                }
                scanned.insert(name);
            }
        }
    }
    let registry: BTreeSet<String> = registry_env_names()
        .into_iter()
        .map(str::to_owned)
        .collect();
    let unregistered: Vec<_> = outside_registry.difference(&registry).collect();
    assert!(
        unregistered.is_empty(),
        "OUTPACE_* variables read by the source but missing from the property registry: {unregistered:?}"
    );
    assert_eq!(scanned, registry);
}

#[test]
fn registry_defaults_equal_config_default() {
    let config = Config::default();
    let mut checked = 0;
    for prop in PROPS {
        let actual = (prop.get)(&config);
        match &prop.default {
            Fixed(expected) if actual != Value::External => {
                assert_eq!(&actual, expected, "{} default", prop.path);
                checked += 1;
            }
            Fixed(_) => {}
            Derived(description) => assert!(!description.is_empty(), "{}", prop.path),
        }
    }
    // Every property stored in `Config` with a fixed default is compared.
    assert!(checked >= 70, "only {checked} defaults compared");
}

#[test]
fn registry_paths_follow_the_naming_rules() {
    assert_eq!(PROPS.len(), 92);
    let mut paths = BTreeSet::new();
    let mut envs = BTreeSet::new();
    for prop in PROPS {
        assert!(paths.insert(prop.path), "duplicate path {}", prop.path);
        for env in std::iter::once(prop.env).chain(prop.aliases.iter().copied()) {
            assert!(envs.insert(env), "duplicate variable {env}");
            assert!(env.starts_with("OUTPACE_"), "{env}");
        }
        let segments: Vec<_> = prop.path.split('.').collect();
        assert!(segments.len() <= 4, "{} has too many segments", prop.path);
        assert!(SCOPES.contains(&segments[0]), "{} has no scope", prop.path);
        for segment in &segments {
            assert!(
                !segment.is_empty()
                    && segment
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
                "{} has an invalid segment",
                prop.path
            );
        }
        assert!(!prop.doc.is_empty(), "{} has no doc", prop.path);
        assert!(
            !prop.path.ends_with("_seconds") || prop.path == "stream.hls.history.max_seconds",
            "{} spells seconds as _secs",
            prop.path
        );
    }
    // A path is a leaf or a prefix, never both.
    for prop in PROPS {
        let prefix = format!("{}.", prop.path);
        assert!(
            !paths.iter().any(|path| path.starts_with(&prefix)),
            "{} is both a leaf and a prefix",
            prop.path
        );
    }
}

#[test]
fn registry_flags_match_the_design() {
    let secret: BTreeSet<_> = PROPS
        .iter()
        .filter(|prop| prop.flags.secret())
        .map(|prop| prop.path)
        .collect();
    assert_eq!(
        secret,
        BTreeSet::from([
            "identity.acestream.device_id",
            "identity.acestream.hardware_key",
            "identity.acestream.user_agent",
            "proxy.url",
            "relay.tokens",
            "discovery.resolvers",
            "broadcast.sources",
            "support.sources",
            "private.peers",
            "private.descriptors",
        ])
    );
    let local_access: BTreeSet<_> = PROPS
        .iter()
        .filter(|prop| prop.flags.local_access())
        .map(|prop| prop.path)
        .collect();
    assert_eq!(
        local_access,
        BTreeSet::from([
            "engine.data_dir",
            "stream.audio.ffmpeg_path",
            "store.cache.dir",
            "discovery.resolvers",
            "relay.tokens_file",
            "relay.attestation_key_file",
            "broadcast.ingest.srt.passphrase_file",
            "private.descriptors",
        ])
    );
    for path in ["store.cache.type", "store.cache.dir"] {
        assert_eq!(by_path(path).unwrap().apply, Restart, "{path}");
    }
}

#[test]
fn lookups_find_names_aliases_and_paths() {
    assert_eq!(by_env("OUTPACE_ACE_COMPAT").unwrap().path, "compat.enabled");
    assert_eq!(
        by_env("OUTPACE_EXPERIMENTAL_ACE_COMPAT").unwrap().path,
        "compat.enabled"
    );
    assert!(by_env("OUTPACE_TEST_ANYTHING").is_none());
    assert_eq!(
        by_path("stream.hls.window_segments").unwrap().env,
        "OUTPACE_HLS_WINDOW_SEGMENTS"
    );
    assert!(by_path("stream.hls").is_none());
}

#[test]
fn errors_name_the_property_next_to_the_variable() {
    let cases = [
        (
            "OUTPACE_HLS_WINDOW_SEGMENTS must be >= 1",
            "stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS) must be >= 1",
        ),
        (
            "OUTPACE_PREBUFFER_TIMEOUT_MS must be >= 1 when OUTPACE_PREBUFFER_MS > 0",
            "stream.prebuffer.timeout_ms (OUTPACE_PREBUFFER_TIMEOUT_MS) must be >= 1 when stream.prebuffer.duration_ms (OUTPACE_PREBUFFER_MS) > 0",
        ),
        (
            "OUTPACE_PROXY_MODE=on conflicts with OUTPACE_ENABLE_INBOUND=1",
            "proxy.mode (OUTPACE_PROXY_MODE=on) conflicts with peer.inbound.enabled (OUTPACE_ENABLE_INBOUND=1)",
        ),
        (
            "invalid OUTPACE_EXPERIMENTAL_ACE_COMPAT: \"yes\"",
            "invalid compat.enabled (OUTPACE_EXPERIMENTAL_ACE_COMPAT): \"yes\"",
        ),
        (
            "set OUTPACE_PROXY.",
            "set proxy.url (OUTPACE_PROXY).",
        ),
        (
            "OUTPACE_CACHE_DIR must not be inside <OUTPACE_DATA_DIR>/descriptors",
            "store.cache.dir (OUTPACE_CACHE_DIR) must not be inside <OUTPACE_DATA_DIR>/descriptors",
        ),
    ];
    for (raw, annotated) in cases {
        assert_eq!(annotate_message(raw).as_deref(), Some(annotated), "{raw}");
    }
    for unchanged in [
        "invalid_broadcast_options",
        "OUTPACE_TEST_FIXTURE is not a setting",
        "",
    ] {
        assert_eq!(annotate_message(unchanged), None, "{unchanged}");
    }
}

#[test]
fn errors_without_a_variable_keep_their_type() {
    #[derive(Debug)]
    struct Coded;
    impl std::fmt::Display for Coded {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("invalid_source_config")
        }
    }
    impl std::error::Error for Coded {}
    let error = annotate_env_error(Box::new(Coded));
    assert!(error.downcast_ref::<Coded>().is_some());
}

// A Rust source scanner equivalent to the one in `tools/docs/check_reference.py`: string
// literals outside comments, test files and `#[cfg(test)] mod name { ... }` blocks.

fn rust_sources(crates: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(crates).unwrap() {
        let src = entry.unwrap().path().join("src");
        if src.is_dir() {
            collect_rust_files(&src, &mut found);
        }
    }
    found.sort();
    assert!(!found.is_empty(), "no sources under {}", crates.display());
    found
}

fn collect_rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.is_dir() {
            if name != "tests" {
                collect_rust_files(&path, found);
            }
        } else if name.ends_with(".rs")
            && name != "tests.rs"
            && !name.starts_with("tests_")
            && !name.starts_with("test_")
            && !name.ends_with("_tests.rs")
        {
            found.push(path);
        }
    }
}

fn env_names_in(literal: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut rest = literal;
    while let Some(at) = rest.find("OUTPACE_") {
        let from = &rest[at..];
        let len = from
            .bytes()
            .position(|b| !(b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'))
            .unwrap_or(from.len());
        if len > "OUTPACE_".len() {
            names.push(from[..len].to_owned());
        }
        rest = &from[len..];
    }
    names
}

/// A comment or string literal: its byte span and, for a string, its body.
struct Lexeme {
    start: usize,
    end: usize,
    body: Option<String>,
}

fn lexemes(source: &str) -> Vec<Lexeme> {
    let bytes = source.as_bytes();
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut found = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let start = i;
        let prev_ident = i > 0 && ident(bytes[i - 1]);
        match bytes[i] {
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                i = source[i..].find('\n').map_or(bytes.len(), |n| i + n);
                found.push(Lexeme {
                    start,
                    end: i,
                    body: None,
                });
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let mut depth = 1;
                i += 2;
                while i < bytes.len() && depth > 0 {
                    if bytes[i..].starts_with(b"/*") {
                        depth += 1;
                        i += 2;
                    } else if bytes[i..].starts_with(b"*/") {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                found.push(Lexeme {
                    start,
                    end: i,
                    body: None,
                });
            }
            b'b' | b'r' if !prev_ident && raw_string_at(bytes, i).is_some() => {
                let (body_start, hashes) = raw_string_at(bytes, i).unwrap();
                let close = format!("\"{}", "#".repeat(hashes));
                let body_end = source[body_start..]
                    .find(&close)
                    .map_or(bytes.len(), |n| body_start + n);
                i = (body_end + close.len()).min(bytes.len());
                found.push(Lexeme {
                    start,
                    end: i,
                    body: Some(source[body_start..body_end].to_owned()),
                });
            }
            b'\'' => match char_literal_len(&source[i..]) {
                Some(len) => {
                    i += len;
                    found.push(Lexeme {
                        start,
                        end: i,
                        body: None,
                    });
                }
                None => i += 1, // A lifetime.
            },
            b'"' | b'b' if bytes[i] == b'"' || (!prev_ident && bytes.get(i + 1) == Some(&b'"')) => {
                let body_start = if bytes[i] == b'b' { i + 2 } else { i + 1 };
                let mut j = body_start;
                while j < bytes.len() && bytes[j] != b'"' {
                    j += if bytes[j] == b'\\' { 2 } else { 1 };
                }
                let body_end = j.min(bytes.len());
                i = (j + 1).min(bytes.len());
                found.push(Lexeme {
                    start,
                    end: i,
                    body: Some(source[body_start..body_end].to_owned()),
                });
            }
            _ => i += 1,
        }
    }
    found
}

/// `(body start, hash count)` when a raw string (`r"`, `r#"`, `br"`) starts at `i`.
fn raw_string_at(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    let mut j = i;
    if bytes[j] == b'b' {
        j += 1;
    }
    if bytes.get(j) != Some(&b'r') {
        return None;
    }
    j += 1;
    let hashes = bytes[j..].iter().take_while(|&&b| b == b'#').count();
    j += hashes;
    (bytes.get(j) == Some(&b'"')).then_some((j + 1, hashes))
}

/// The length of a char literal at the start of `rest`, or `None` for a lifetime.
fn char_literal_len(rest: &str) -> Option<usize> {
    let mut chars = rest.char_indices().skip(1);
    let (_, first) = chars.next()?;
    match first {
        '\\' => {
            let (at, escaped) = chars.next()?;
            let after = if escaped == 'u' {
                at + rest[at..].find('}')? + 1
            } else {
                at + escaped.len_utf8()
            };
            rest[after..].starts_with('\'').then_some(after + 1)
        }
        '\'' | '\n' => None,
        c => {
            let after = 1 + c.len_utf8();
            rest[after..].starts_with('\'').then_some(after + 1)
        }
    }
}

/// Blank every lexeme, keeping offsets, so braces inside comments and strings do not count.
fn masked(source: &str, lexemes: &[Lexeme]) -> Vec<u8> {
    let mut code = source.as_bytes().to_vec();
    for lexeme in lexemes {
        for byte in &mut code[lexeme.start..lexeme.end] {
            if *byte != b'\n' {
                *byte = b' ';
            }
        }
    }
    code
}

/// Spans of `#[cfg(test)] [#[...]]* [pub[(..)]] mod name { ... }` blocks.
fn test_module_spans(code: &[u8]) -> Vec<(usize, usize)> {
    // Masking replaces whole lexemes with ASCII spaces, so the code stays valid UTF-8.
    let compact = std::str::from_utf8(code).unwrap();
    let mut spans = Vec::new();
    let mut search = 0;
    while let Some(found) = compact[search..].find("#[") {
        let start = search + found;
        search = start + 2;
        let Some(after) = attribute_is_cfg_test(&compact[start..]) else {
            continue;
        };
        let mut j = start + after;
        // Further attributes.
        loop {
            j += compact[j..].len() - compact[j..].trim_start().len();
            if compact[j..].starts_with("#[") {
                match compact[j..].find(']') {
                    Some(close) => j += close + 1,
                    None => break,
                }
            } else {
                break;
            }
        }
        let mut tail = compact[j..].trim_start();
        if let Some(rest) = tail.strip_prefix("pub") {
            tail = rest.trim_start();
            if tail.starts_with('(') {
                tail = tail[tail.find(')').map_or(tail.len(), |n| n + 1)..].trim_start();
            }
        }
        let Some(rest) = tail.strip_prefix("mod") else {
            continue;
        };
        if !rest.starts_with(char::is_whitespace) {
            continue;
        }
        let rest = rest.trim_start();
        let name_len = rest
            .bytes()
            .position(|b| !(b.is_ascii_alphanumeric() || b == b'_'))
            .unwrap_or(rest.len());
        let rest = rest[name_len..].trim_start();
        if !rest.starts_with('{') {
            continue;
        }
        let mut i = compact.len() - rest.len() + 1;
        let mut depth = 1;
        while i < code.len() && depth > 0 {
            match code[i] {
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        spans.push((start, i));
        search = i;
    }
    spans
}

/// The length of a `#[cfg(test)]` attribute at the start of `text`, allowing whitespace.
fn attribute_is_cfg_test(text: &str) -> Option<usize> {
    let close = text.find(']')?;
    let inner: String = text[2..close]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    (inner == "cfg(test)").then_some(close + 1)
}

fn string_literals(source: &str) -> Vec<String> {
    let lexemes = lexemes(source);
    let skipped = test_module_spans(&masked(source, &lexemes));
    lexemes
        .into_iter()
        .filter(|lexeme| {
            !skipped
                .iter()
                .any(|&(a, b)| a <= lexeme.start && lexeme.start < b)
        })
        .filter_map(|lexeme| lexeme.body)
        .collect()
}

#[test]
fn scanner_skips_comments_test_modules_and_lifetimes() {
    let source = r##"
        // "OUTPACE_IN_LINE_COMMENT"
        /* "OUTPACE_IN_BLOCK" /* nested */ "OUTPACE_STILL_BLOCK" */
        fn f<'a>(x: &'a str) -> char { let _ = "OUTPACE_KEPT"; '"' }
        const RAW: &str = r#"OUTPACE_RAW "quoted""#;
        #[cfg(test)]
        #[allow(dead_code)]
        mod tests { const X: &str = "OUTPACE_IN_TEST_MOD"; fn g() { let _ = '{'; } }
        const AFTER: &str = "OUTPACE_AFTER\"ESCAPED";
    "##;
    let names: Vec<String> = string_literals(source)
        .iter()
        .flat_map(|literal| env_names_in(literal))
        .collect();
    assert_eq!(names, ["OUTPACE_KEPT", "OUTPACE_RAW", "OUTPACE_AFTER"]);
}
