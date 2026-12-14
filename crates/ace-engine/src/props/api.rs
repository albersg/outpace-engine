//! The properties API (design sections 4.2, 4.3 and 4.5): `GET /properties`,
//! `GET /properties/{path}`, `GET /properties/defaults`, `PATCH /properties`,
//! `POST /properties/save`, `POST /engine/reload`, and the `properties` object of
//! `GET /engine`.
//!
//! Every entry is built when a revision is committed ([`super::store::PropertyStore`]), from
//! the layers, the environment and the configured [`Config`]. A read only filters the
//! prebuilt entries of the current revision, clones the parts it asked for and checks whether
//! the config file changed on disk (one `stat`, compared with the stamp taken when the file
//! was read). `PATCH` validates and commits through the store.
//!
//! Secrets follow `outpace config show` (design section 2.4): their value is `null` with
//! `"set": true|false`, a map-valued secret also lists its keys, and the same applies to every
//! layer and to the defaults. No error repeats a value; an unknown path is echoed only when it
//! looks like a property path.

use super::layers::{api_setting, display_json, env_toml, Layers, Setting, Source};
use super::report::{default_json, matches_prefix, unit_name};
use super::store::reload::ReloadError;
use super::store::save::{Mode, SaveError, SaveRequest};
use super::store::{PatchError, PatchRequest, PropertyStore};
use super::{by_path, Apply, DefaultValue, Effect, Prop, Type, Value, PROPS};
use crate::config::Config;
use axum::body::Body;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Map, Value as JsonValue};
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

/// Largest `PATCH /properties` or `POST /properties/save` body.
pub const MAX_PATCH_BODY: usize = 512 * 1024;

/// Most prefixes one `GET /properties` or `GET /properties/defaults` accepts.
pub const MAX_PREFIXES: usize = 16;

/// Longest path or prefix an error repeats.
const MAX_ECHOED_PATH: usize = 128;

/// The `properties` object of `GET /engine`: the revision and the pending lists of `snapshot`.
/// Without a store, nothing can change: revision 0 and empty lists.
pub fn engine_json(snapshot: Option<&Snapshot>) -> JsonValue {
    match snapshot {
        Some(snapshot) => {
            json!({ "revision": snapshot.revision, "pending": snapshot.pending_lists })
        }
        None => json!({ "revision": 0, "pending": pending_json(&BTreeMap::new()) }),
    }
}

/// The top-level `pending` lists: each pending path under what applies it, the entry's
/// `needs`.
fn pending_json(pending: &BTreeMap<&'static str, JsonValue>) -> JsonValue {
    let needing = |needs: &str| -> Vec<&str> {
        PROPS
            .iter()
            .map(|prop| prop.path)
            .filter(|path| {
                pending
                    .get(path)
                    .is_some_and(|entry| entry["needs"] == needs)
            })
            .collect()
    };
    json!({ "reload": needing("reload"), "restart": needing("restart") })
}

/// Everything the read routes report for one revision, built when it is committed.
#[derive(Debug)]
pub struct Snapshot {
    revision: u64,
    pending_lists: JsonValue,
    config_file: Option<ConfigFile>,
    entries: Vec<Entry>,
}

#[derive(Debug)]
struct ConfigFile {
    path: PathBuf,
    exists: bool,
    /// Length and modification time when the file was read; `None` when absent.
    stamp: Option<(u64, Option<SystemTime>)>,
}

#[derive(Debug)]
struct Entry {
    prop: &'static Prop,
    /// `value` (plus `set`/`keys` for a secret), `source` and `pending`.
    base: Map<String, JsonValue>,
    meta: JsonValue,
    layers: JsonValue,
    defaults: JsonValue,
}

impl Snapshot {
    /// The snapshot of `config` with the installed layers and the process environment.
    pub fn build(config: &Config) -> Self {
        let layers = super::layers::installed();
        let none = Layers::default();
        Self::build_with(layers.as_deref().unwrap_or(&none), config, &|name| {
            std::env::var_os(name)
        })
    }

    /// [`Self::build`] with explicit layers and environment, for tests.
    pub fn build_with(
        layers: &Layers,
        config: &Config,
        env: &dyn Fn(&str) -> Option<OsString>,
    ) -> Self {
        Self::build_state(
            layers,
            config,
            config,
            env,
            0,
            BTreeMap::new(),
            &BTreeMap::new(),
        )
    }

    /// A snapshot with no entries, replaced before anything reads it.
    pub(super) fn empty() -> Self {
        Snapshot {
            revision: 0,
            pending_lists: pending_json(&BTreeMap::new()),
            config_file: None,
            entries: Vec::new(),
        }
    }

    /// The snapshot of revision `revision`: `configured` is the configured configuration,
    /// `effective` the one the engine runs, and `pending` the `pending` entry of every property
    /// that has one. A pending property reads its configured value; every other property reads
    /// the running one, so a field an embedder set in the running `Config` without any layer
    /// keeps reading back after a write that leaves it alone. `saved` holds the API-layer
    /// value each property was last saved with (`POST /properties/save`).
    pub(super) fn build_state(
        layers: &Layers,
        configured: &Config,
        effective: &Config,
        env: &dyn Fn(&str) -> Option<OsString>,
        revision: u64,
        mut pending: BTreeMap<&'static str, JsonValue>,
        saved: &BTreeMap<&'static str, Option<OsString>>,
    ) -> Self {
        let defaults = Config::default();
        let config_file = layers.file.as_ref().map(|file| ConfigFile {
            path: file.path.clone(),
            exists: file.exists,
            stamp: file.stamp.map(|stamp| (stamp.len, stamp.modified)),
        });
        let pending_lists = pending_json(&pending);
        let entries = PROPS
            .iter()
            .map(|prop| {
                let pending = pending.remove(prop.path).unwrap_or(JsonValue::Null);
                let config = if pending.is_null() {
                    effective
                } else {
                    configured
                };
                Entry::build(prop, layers, config, &defaults, env, pending, saved)
            })
            .collect();
        Snapshot {
            revision,
            pending_lists,
            config_file,
            entries,
        }
    }

    /// The top-level `pending` lists of this revision.
    pub(super) fn pending_lists(&self) -> &JsonValue {
        &self.pending_lists
    }

    fn entry(&self, path: &str) -> Option<&Entry> {
        self.entries.iter().find(|entry| entry.prop.path == path)
    }

    fn select<'a>(&'a self, prefixes: &'a [String]) -> impl Iterator<Item = &'a Entry> {
        self.entries.iter().filter(move |entry| {
            prefixes.is_empty()
                || prefixes
                    .iter()
                    .any(|prefix| matches_prefix(entry.prop.path, prefix))
        })
    }

    async fn config_file_json(&self) -> JsonValue {
        let Some(file) = &self.config_file else {
            return JsonValue::Null;
        };
        let now = match tokio::fs::metadata(&file.path).await {
            Ok(metadata) => Some((metadata.len(), metadata.modified().ok())),
            Err(_) => None,
        };
        json!({
            "path": file.path.to_string_lossy(),
            "exists": file.exists,
            "changed_on_disk": now != file.stamp,
        })
    }
}

impl Entry {
    fn build(
        prop: &'static Prop,
        layers: &Layers,
        config: &Config,
        defaults: &Config,
        env: &dyn Fn(&str) -> Option<OsString>,
        pending: JsonValue,
        saved: &BTreeMap<&'static str, Option<OsString>>,
    ) -> Self {
        let source = layers.source_with(prop, &|name| env(name).is_some());
        let secret = prop.flags.secret();
        let mut base = Map::new();
        let default = default_value(prop, defaults);
        if secret {
            let raw = match source {
                Source::Env(name) => env(name),
                _ => layers.value(prop, source).and_then(|s| s.raw.clone()),
            };
            redacted(
                &mut base,
                prop,
                matches!((prop.get)(config), Value::Set),
                raw,
            );
        } else {
            let value = match source {
                Source::Default => match (prop.get)(config) {
                    value @ (Value::Bool(_) | Value::Uint(_) | Value::Text(_)) => {
                        scalar_json(&value)
                    }
                    _ => default.0.clone(),
                },
                Source::Env(name) => env_json(prop, env(name)),
                _ => layers
                    .value(prop, source)
                    .map_or(JsonValue::Null, |setting| setting_json(prop, setting)),
            };
            base.insert("value".into(), value);
        }
        base.insert("source".into(), source.to_string().into());
        if source == Source::Api {
            base.insert("saved".into(), is_saved(prop, layers, saved).into());
        }
        base.insert("pending".into(), pending);

        // A secret's `default` and `image` take the redacted read shape, so a client can tell
        // a value that is set but hidden from one that is not set.
        let mut defaults_entry = Map::new();
        if secret {
            let mut item = Map::new();
            redacted(&mut item, prop, false, None);
            defaults_entry.insert("default".into(), JsonValue::Object(item));
        } else {
            defaults_entry.insert("default".into(), default.0.clone());
        }
        if let Some(note) = default.1 {
            defaults_entry.insert("default_note".into(), note.into());
        }
        if let Some(setting) = layers.value(prop, Source::Image) {
            let image = if secret {
                let mut item = Map::new();
                redacted(
                    &mut item,
                    prop,
                    is_set(setting.raw.as_ref()),
                    setting.raw.clone(),
                );
                JsonValue::Object(item)
            } else {
                setting_json(prop, setting)
            };
            defaults_entry.insert("image".into(), image);
        }

        Entry {
            prop,
            base,
            meta: meta_json(prop, &default),
            layers: layers_json(prop, layers, &default, env),
            defaults: JsonValue::Object(defaults_entry),
        }
    }

    fn render(&self, meta: bool, layers: bool) -> Map<String, JsonValue> {
        let mut entry = self.base.clone();
        if meta {
            entry.insert("meta".into(), self.meta.clone());
        }
        if layers {
            entry.insert("layers".into(), self.layers.clone());
        }
        entry
    }
}

/// Whether `prop`'s API-layer value is in the config file. A non-secret is saved when the file
/// holds the same value. A secret is saved only when this process saved that value and no
/// write has changed it since: comparing it with the file would tell a caller whether a value
/// they set matches the one the operator wrote.
fn is_saved(
    prop: &Prop,
    layers: &Layers,
    saved: &BTreeMap<&'static str, Option<OsString>>,
) -> bool {
    let Some(api) = layers.api.get(prop.path) else {
        return false;
    };
    if prop.flags.secret() {
        saved.get(prop.path) == Some(&api.raw)
    } else {
        layers
            .value(prop, Source::File)
            .is_some_and(|file| file.raw == api.raw)
    }
}

/// A secret's redacted form: `value` `null`, whether it is set, and a map's keys.
fn redacted(out: &mut Map<String, JsonValue>, prop: &Prop, set: bool, raw: Option<OsString>) {
    out.insert("value".into(), JsonValue::Null);
    out.insert("set".into(), set.into());
    if matches!(prop.ty, Type::Map) {
        out.insert("keys".into(), map_keys(raw.as_ref()).into());
    }
}

/// Whether a secret layer value counts as set: the engine reads an empty value as unset.
fn is_set(raw: Option<&OsString>) -> bool {
    raw.is_some_and(|raw| !raw.is_empty())
}

/// The names of a map value in its environment (JSON) form. The names are public through
/// `/broadcasts` and `/support`; the values are not.
fn map_keys(raw: Option<&OsString>) -> Vec<String> {
    raw.and_then(|raw| raw.to_str())
        .and_then(|raw| serde_json::from_str::<Map<String, JsonValue>>(raw).ok())
        .map(|map| map.into_iter().map(|(key, _)| key).collect())
        .unwrap_or_default()
}

/// The built-in default as JSON, with a note when it is worked out at startup.
fn default_value(prop: &Prop, defaults: &Config) -> (JsonValue, Option<&'static str>) {
    match &prop.default {
        DefaultValue::Fixed(_) => default_json(prop),
        DefaultValue::Derived(description) => match (prop.get)(defaults) {
            value @ (Value::Bool(_) | Value::Uint(_) | Value::Text(_)) if !prop.flags.secret() => {
                (scalar_json(&value), None)
            }
            _ => (JsonValue::Null, Some(description)),
        },
    }
}

fn scalar_json(value: &Value) -> JsonValue {
    match value {
        Value::Bool(value) => (*value).into(),
        Value::Uint(value) => (*value).into(),
        Value::Text(text) => text.as_ref().into(),
        _ => JsonValue::Null,
    }
}

fn setting_json(prop: &Prop, setting: &Setting) -> JsonValue {
    canonical(
        prop,
        display_json(&setting.display).unwrap_or(JsonValue::Null),
    )
}

/// The value `config` runs `prop` with: `raw`, its environment form, when a layer or variable
/// sets it, else the value stored in `config` (a derived default such as `http.bind` or
/// `store.cache.dir`), else the built-in default.
pub(super) fn running_json(prop: &Prop, raw: Option<OsString>, config: &Config) -> JsonValue {
    if raw.is_some() {
        return env_json(prop, raw);
    }
    match (prop.get)(config) {
        value @ (Value::Bool(_) | Value::Uint(_) | Value::Text(_)) => scalar_json(&value),
        _ => default_value(prop, &Config::default()).0,
    }
}

/// An environment value, read the way the engine reads it (as `outpace config show` does).
pub(super) fn env_json(prop: &Prop, raw: Option<OsString>) -> JsonValue {
    let raw = raw.unwrap_or_default();
    canonical(
        prop,
        display_json(&env_toml(prop, &raw.to_string_lossy())).unwrap_or(JsonValue::Null),
    )
}

/// An enum value in its declared spelling: the engine trims and ignores case (`STRICT` runs
/// as `strict`), so the API reports the value it runs. Anything else is unchanged.
fn canonical(prop: &Prop, value: JsonValue) -> JsonValue {
    let Type::Enum(values) = prop.ty else {
        return value;
    };
    match value.as_str().map(str::trim).and_then(|text| {
        values
            .iter()
            .find(|declared| declared.eq_ignore_ascii_case(text))
    }) {
        Some(declared) => (*declared).into(),
        None => value,
    }
}

/// Every layer that sets `prop`, lowest first.
fn layers_json(
    prop: &Prop,
    layers: &Layers,
    default: &(JsonValue, Option<&'static str>),
    env: &dyn Fn(&str) -> Option<OsString>,
) -> JsonValue {
    let secret = prop.flags.secret();
    let mut out = Vec::new();
    let entry = |source: String, value: JsonValue, raw: Option<OsString>| {
        let mut item = Map::new();
        item.insert("source".into(), source.into());
        if secret {
            redacted(&mut item, prop, is_set(raw.as_ref()), raw);
        } else {
            item.insert("value".into(), value);
        }
        item
    };

    let mut item = Map::new();
    item.insert("source".into(), "default".into());
    if secret {
        redacted(&mut item, prop, false, None);
    } else {
        item.insert("value".into(), default.0.clone());
    }
    out.push(JsonValue::Object(item));

    for source in [Source::Image, Source::File] {
        if let Some(setting) = layers.value(prop, source) {
            let mut item = entry(
                source.to_string(),
                setting_json(prop, setting),
                setting.raw.clone(),
            );
            if let Some(line) = setting.line {
                item.insert("line".into(), line.into());
            }
            if let Some(origin) = setting.origin {
                item.insert("origin".into(), origin.into());
            }
            out.push(JsonValue::Object(item));
        }
    }
    // Deprecated aliases first, in reverse precedence, then the property's own variable, so the
    // variable that wins (`layers::env_name`) is the last environment layer.
    for name in prop
        .aliases
        .iter()
        .rev()
        .copied()
        .chain(std::iter::once(prop.env))
    {
        if let Some(raw) = env(name) {
            let value = if secret {
                JsonValue::Null
            } else {
                env_json(prop, Some(raw.clone()))
            };
            out.push(JsonValue::Object(entry(
                format!("env:{name}"),
                value,
                Some(raw),
            )));
        }
    }
    for source in [Source::Cli, Source::Api] {
        if let Some(setting) = layers.value(prop, source) {
            out.push(JsonValue::Object(entry(
                source.to_string(),
                setting_json(prop, setting),
                setting.raw.clone(),
            )));
        }
    }
    JsonValue::Array(out)
}

/// The registry's apply class of `prop` as `apply`, plus `effect` for a live property and
/// the reload unit for a reload one, under `unit_key`: `reload_unit` in `meta` (where `unit`
/// is the value's unit) and `unit` in a `pending` entry (design section 4.3).
pub(super) fn apply_fields(prop: &Prop, out: &mut Map<String, JsonValue>, unit_key: &str) {
    let apply = match prop.apply {
        Apply::Live(effect) => {
            let effect = match effect {
                Effect::Now => "now".to_owned(),
                Effect::New(what) => format!("new_{}", what.to_lowercase().replace(' ', "_")),
            };
            out.insert("effect".into(), effect.into());
            "live"
        }
        Apply::Reload(unit) => {
            out.insert(unit_key.into(), unit_name(unit).into());
            "reload"
        }
        Apply::Restart => "restart",
    };
    out.insert("apply".into(), apply.into());
}

/// Registry metadata, from the same declarations `outpace config schema` prints.
fn meta_json(prop: &Prop, default: &(JsonValue, Option<&'static str>)) -> JsonValue {
    let mut meta = Map::new();
    let ty = match prop.ty {
        Type::Bool => "bool",
        Type::Uint => "uint",
        Type::Addr => "addr",
        Type::Path => "path",
        Type::Str => "string",
        Type::Enum(values) => {
            meta.insert("values".into(), json!(values));
            "enum"
        }
        Type::List(element) => {
            meta.insert("items".into(), element.into());
            "list"
        }
        Type::Map => "map",
    };
    meta.insert("type".into(), ty.into());
    if let Some(unit) = prop.unit {
        meta.insert("unit".into(), unit.into());
    }
    meta.insert(
        "default".into(),
        if prop.flags.secret() {
            JsonValue::Null
        } else {
            default.0.clone()
        },
    );
    if let Some(note) = default.1 {
        meta.insert("default_note".into(), note.into());
    }
    meta.insert("env".into(), prop.env.into());
    if !prop.aliases.is_empty() {
        meta.insert("aliases".into(), json!(prop.aliases));
    }
    apply_fields(prop, &mut meta, "reload_unit");
    meta.insert("applies".into(), super::store::applies(prop).into());
    meta.insert("secret".into(), prop.flags.secret().into());
    meta.insert("local_access".into(), prop.flags.local_access().into());
    // Every property is settable through the API (maintainer decision D2).
    meta.insert("api_writable".into(), true.into());
    meta.insert("doc".into(), prop.doc.into());
    JsonValue::Object(meta)
}

/// Where the read routes take their snapshot from.
#[derive(Clone)]
enum Reads {
    /// One snapshot for the life of the router: read-only.
    Fixed(Arc<Snapshot>),
    /// The current revision of a store, which also takes writes.
    Store(Arc<PropertyStore>),
}

impl Reads {
    fn snapshot(&self) -> Arc<Snapshot> {
        match self {
            Reads::Fixed(snapshot) => snapshot.clone(),
            Reads::Store(store) => store.snapshot(),
        }
    }
}

/// Add the read routes over one fixed snapshot to `app`. Mount it before the host guard
/// layer, like every route, and outside the media CORS paths (which never match
/// `/properties`).
pub fn mount(app: Router, snapshot: Snapshot) -> Router {
    routes(app, Reads::Fixed(Arc::new(snapshot)))
}

/// Add the read routes, `PATCH /properties`, `POST /properties/save` and
/// `POST /engine/reload` over `store` to `app`, mounted like [`mount`].
pub fn mount_store(app: Router, store: Arc<PropertyStore>) -> Router {
    let reads = Reads::Store(store);
    routes(app, reads.clone())
        .route("/properties/save", post(save).with_state(reads.clone()))
        .route("/engine/reload", post(reload).with_state(reads))
}

fn routes(app: Router, reads: Reads) -> Router {
    let list_route = match &reads {
        Reads::Fixed(_) => get(list),
        Reads::Store(_) => get(list).patch(patch),
    };
    app.route("/properties", list_route.with_state(reads.clone()))
        .route(
            "/properties/defaults",
            get(defaults).with_state(reads.clone()),
        )
        .route("/properties/{path}", get(one).with_state(reads))
}

/// The query pairs, in order. A query that is not `application/x-www-form-urlencoded` is
/// `400 invalid_request`, never axum's plain-text rejection.
type Params = Result<Query<Vec<(String, String)>>, QueryRejection>;

/// Why a read route refused a request.
#[derive(Debug, PartialEq, Eq)]
enum ReadError {
    /// `400` with this code.
    BadRequest(&'static str),
    /// `404 unknown_property` naming these paths or prefixes, in request order.
    Unknown(Vec<String>),
}

impl IntoResponse for ReadError {
    fn into_response(self) -> Response {
        match self {
            ReadError::BadRequest(code) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": { "code": code } })),
            )
                .into_response(),
            ReadError::Unknown(paths) => unknown_property(&paths),
        }
    }
}

/// The parsed query of a read route.
#[derive(Default)]
struct Options {
    prefixes: Vec<String>,
    meta: bool,
    layers: bool,
}

/// Parse `params`, accepting only `allowed` names. A malformed query, an unknown name, a
/// malformed boolean or more than [`MAX_PREFIXES`] prefixes is `400`, checked before any
/// prefix lookup; prefixes no property has are then `404`.
fn options(params: Params, allowed: &[&str]) -> Result<Options, ReadError> {
    const INVALID: ReadError = ReadError::BadRequest("invalid_request");
    let Ok(Query(params)) = params else {
        return Err(INVALID);
    };
    let mut options = Options::default();
    for (name, value) in params {
        if !allowed.contains(&name.as_str()) {
            return Err(INVALID);
        }
        match name.as_str() {
            "prefix" => options.prefixes.extend(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|prefix| !prefix.is_empty())
                    .map(str::to_owned),
            ),
            "meta" => options.meta = flag(&value).ok_or(INVALID)?,
            "layers" => options.layers = flag(&value).ok_or(INVALID)?,
            _ => unreachable!("checked against `allowed`"),
        }
    }
    if options.prefixes.len() > MAX_PREFIXES {
        return Err(ReadError::BadRequest("too_many_prefixes"));
    }
    let unknown: Vec<String> = options
        .prefixes
        .iter()
        .filter(|prefix| !PROPS.iter().any(|prop| matches_prefix(prop.path, prefix)))
        .cloned()
        .collect();
    if !unknown.is_empty() {
        return Err(ReadError::Unknown(unknown));
    }
    Ok(options)
}

fn flag(value: &str) -> Option<bool> {
    match value {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

/// `404 unknown_property` with an `errors` entry per unknown path or prefix, in request order.
/// A path is repeated only when it looks like one, so a value pasted by mistake is never echoed.
fn unknown_property(paths: &[String]) -> Response {
    let mut seen: HashSet<&str> = HashSet::with_capacity(paths.len());
    let mut errors = Vec::new();
    for path in paths {
        if !seen.insert(path.as_str()) {
            continue;
        }
        errors.push(if looks_like_path(path) {
            json!({ "path": path, "code": "unknown_property" })
        } else {
            json!({ "code": "invalid_path" })
        });
    }
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": { "code": "unknown_property", "errors": errors } })),
    )
        .into_response()
}

fn looks_like_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= MAX_ECHOED_PATH
        && path
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.'))
}

/// `GET /properties?prefix=a,b&meta=true&layers=true`.
async fn list(State(reads): State<Reads>, params: Params) -> Result<Json<JsonValue>, ReadError> {
    let snapshot = reads.snapshot();
    let options = options(params, &["prefix", "meta", "layers"])?;
    let properties: Map<String, JsonValue> = snapshot
        .select(&options.prefixes)
        .map(|entry| {
            (
                entry.prop.path.to_owned(),
                JsonValue::Object(entry.render(options.meta, options.layers)),
            )
        })
        .collect();
    Ok(Json(json!({
        "revision": snapshot.revision,
        "config_file": snapshot.config_file_json().await,
        "pending": snapshot.pending_lists,
        "properties": properties,
    })))
}

/// `GET /properties/{path}?meta=true&layers=true`: one entry plus the revision.
async fn one(
    State(reads): State<Reads>,
    path: Result<UrlPath<String>, PathRejection>,
    params: Params,
) -> Result<Json<JsonValue>, ReadError> {
    let snapshot = reads.snapshot();
    let options = options(params, &["meta", "layers"])?;
    let path = path.map(|UrlPath(path)| path).unwrap_or_default();
    // A prefix is not a property: `GET /properties?prefix=` lists one.
    let Some(entry) = by_path(&path).and_then(|prop| snapshot.entry(prop.path)) else {
        return Err(ReadError::Unknown(vec![path]));
    };
    let mut body = entry.render(options.meta, options.layers);
    body.insert("revision".into(), snapshot.revision.into());
    Ok(Json(JsonValue::Object(body)))
}

/// `GET /properties/defaults?prefix=a,b`: built-in and image defaults.
async fn defaults(
    State(reads): State<Reads>,
    params: Params,
) -> Result<Json<JsonValue>, ReadError> {
    let snapshot = reads.snapshot();
    let options = options(params, &["prefix"])?;
    let properties: Map<String, JsonValue> = snapshot
        .select(&options.prefixes)
        .map(|entry| (entry.prop.path.to_owned(), entry.defaults.clone()))
        .collect();
    Ok(Json(json!({ "properties": properties })))
}

fn error(status: StatusCode, code: &str) -> Response {
    (status, Json(json!({ "error": { "code": code } }))).into_response()
}

/// Whether the request says its body is JSON: `application/json`, with any parameters.
fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
}

/// The checks every write route runs first (design section 4.6), in order: a cross-site
/// browser request is `403 cross_origin`, any browser request (one with `Origin`) while the
/// Host guard is off (`http.allowed_hosts` contains `*`) `403 host_guard_off`, a body that is
/// not JSON `415`, an oversized one `413`, malformed JSON `400`. With `optional`, an empty
/// body is accepted without a content type and reads as `None`.
async fn write_body(
    store: &PropertyStore,
    headers: &HeaderMap,
    body: Body,
    optional: bool,
) -> Result<Option<JsonValue>, Box<Response>> {
    if crate::http::cross_site(headers) {
        return Err(Box::new(error(StatusCode::FORBIDDEN, "cross_origin")));
    }
    // A DNS-rebinding page is same-origin with the API (its `Origin` names the `Host` it
    // sends), so only the Host guard stops it. With the guard off, no browser write is safe.
    if headers.contains_key(header::ORIGIN) && store.effective().allowed_hosts.allows_any() {
        return Err(Box::new(error(StatusCode::FORBIDDEN, "host_guard_off")));
    }
    let unsupported = || error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type");
    if !optional && !is_json(headers) {
        return Err(Box::new(unsupported()));
    }
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared.is_some_and(|length| length > MAX_PATCH_BODY as u64) {
        return Err(Box::new(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "body_too_large",
        )));
    }
    let Ok(bytes) = axum::body::to_bytes(body, MAX_PATCH_BODY).await else {
        return Err(Box::new(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "body_too_large",
        )));
    };
    if optional && bytes.is_empty() {
        return Ok(None);
    }
    if !is_json(headers) {
        return Err(Box::new(unsupported()));
    }
    let Ok(value) = serde_json::from_slice::<JsonValue>(&bytes) else {
        return Err(Box::new(error(StatusCode::BAD_REQUEST, "invalid_json")));
    };
    Ok(Some(value))
}

/// `PATCH /properties` (design section 4.3). After [`write_body`], a malformed shape is `400`,
/// unknown paths `404`, wrong types `422`; then the store validates the candidate.
async fn patch(State(reads): State<Reads>, headers: HeaderMap, body: Body) -> Response {
    let Reads::Store(store) = reads else {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    };
    let value = match write_body(&store, &headers, body, false).await {
        Ok(value) => value.unwrap_or_default(),
        Err(response) => return *response,
    };
    let request = match patch_request(value) {
        Ok(request) => request,
        Err(response) => return *response,
    };
    match store.patch(request).await {
        Ok(outcome) => (StatusCode::OK, Json(outcome.to_json())).into_response(),
        Err(PatchError::RevisionConflict(revision)) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": { "code": "revision_conflict", "revision": revision } })),
        )
            .into_response(),
        Err(PatchError::Validation(errors)) => validation_failed(errors),
        Err(PatchError::ReloadInProgress) => error(StatusCode::CONFLICT, "reload_in_progress"),
        Err(PatchError::Internal) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
    }
}

fn validation_failed(errors: Vec<JsonValue>) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({ "error": { "code": "validation_failed", "errors": errors } })),
    )
        .into_response()
}

/// Parse and type-check a `PATCH /properties` body. No error repeats a value.
fn patch_request(value: JsonValue) -> Result<PatchRequest, Box<Response>> {
    let invalid = || Box::new(error(StatusCode::BAD_REQUEST, "invalid_request"));
    let JsonValue::Object(body) = value else {
        return Err(invalid());
    };
    let mut set = Map::new();
    let mut unset: Vec<String> = Vec::new();
    let mut request = PatchRequest::default();
    for (key, value) in body {
        match (key.as_str(), value) {
            ("set", JsonValue::Object(entries)) => set = entries,
            ("unset", JsonValue::Array(paths)) => {
                // First occurrence of each path, in request order, in linear time.
                let mut seen: HashSet<String> = HashSet::with_capacity(paths.len());
                for path in paths {
                    let JsonValue::String(path) = path else {
                        return Err(invalid());
                    };
                    if seen.insert(path.clone()) {
                        unset.push(path);
                    }
                }
            }
            ("if_revision", value) => {
                request.if_revision = Some(value.as_u64().ok_or_else(invalid)?)
            }
            ("dry_run", JsonValue::Bool(dry_run)) => request.dry_run = dry_run,
            _ => return Err(invalid()),
        }
    }
    if unset.iter().any(|path| set.contains_key(path)) {
        return Err(invalid());
    }
    let unknown: Vec<String> = set
        .keys()
        .chain(unset.iter())
        .filter(|path| by_path(path).is_none())
        .cloned()
        .collect();
    if !unknown.is_empty() {
        return Err(Box::new(unknown_property(&unknown)));
    }
    let mut errors = Vec::new();
    for (path, value) in &set {
        let prop = by_path(path).expect("checked above");
        match api_setting(prop, value) {
            Ok(setting) => request.set.push((prop, setting)),
            Err(expected) => errors.push(json!({
                "path": prop.path,
                "code": "invalid_type",
                "message": format!("expected {expected}"),
            })),
        }
    }
    if !errors.is_empty() {
        return Err(Box::new(validation_failed(errors)));
    }
    request.unset = unset
        .iter()
        .map(|path| by_path(path).expect("checked above"))
        .collect();
    Ok(request)
}

/// `POST /properties/save` (design sections 3.4 and 4.4). The body is optional; after
/// [`write_body`], a malformed shape is `400` and unknown paths `404`.
async fn save(State(reads): State<Reads>, headers: HeaderMap, body: Body) -> Response {
    let Reads::Store(store) = reads else {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    };
    let value = match write_body(&store, &headers, body, true).await {
        Ok(value) => value.unwrap_or_else(|| JsonValue::Object(Map::new())),
        Err(response) => return *response,
    };
    let request = match save_request(value) {
        Ok(request) => request,
        Err(response) => return *response,
    };
    match store.save(request).await {
        Ok(outcome) => (StatusCode::OK, Json(outcome.to_json())).into_response(),
        Err(SaveError::Disabled) => error(StatusCode::CONFLICT, "config_file_disabled"),
        Err(SaveError::ReloadInProgress) => error(StatusCode::CONFLICT, "reload_in_progress"),
        Err(SaveError::Changed) => error(StatusCode::CONFLICT, "config_file_changed"),
        Err(SaveError::FileInvalid(message)) => config_file_invalid(&message),
        Err(SaveError::Validation(errors)) => validation_failed(errors),
        Err(SaveError::WriteFailed) => {
            error(StatusCode::INTERNAL_SERVER_ERROR, "config_write_failed")
        }
        Err(SaveError::SyncFailed(outcome)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(outcome.sync_failed_json()),
        )
            .into_response(),
        Err(SaveError::Internal) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
    }
}

fn config_file_invalid(message: &str) -> Response {
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({ "error": { "code": "config_file_invalid", "message": message } })),
    )
        .into_response()
}

/// `POST /engine/reload` (design section 4.4). The body is optional; after [`write_body`], a
/// malformed shape is `400`. `500 reload_failed` still lists the units that did reload.
async fn reload(State(reads): State<Reads>, headers: HeaderMap, body: Body) -> Response {
    let Reads::Store(store) = reads else {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    };
    let reread_file = match write_body(&store, &headers, body, true).await {
        Ok(value) => reload_request(value),
        Err(response) => return *response,
    };
    let Some(reread_file) = reread_file else {
        return error(StatusCode::BAD_REQUEST, "invalid_request");
    };
    match store.reload(reread_file).await {
        Ok(outcome) if outcome.failed.is_empty() => {
            (StatusCode::OK, Json(outcome.to_json())).into_response()
        }
        Ok(outcome) => (StatusCode::INTERNAL_SERVER_ERROR, Json(outcome.to_json())).into_response(),
        Err(ReloadError::InProgress) => error(StatusCode::CONFLICT, "reload_in_progress"),
        Err(ReloadError::FileInvalid(message)) => config_file_invalid(&message),
        Err(ReloadError::Validation(errors)) => validation_failed(errors),
        Err(ReloadError::Internal) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
    }
}

/// `reread_file` of a `POST /engine/reload` body, `None` when the body is not valid.
fn reload_request(body: Option<JsonValue>) -> Option<bool> {
    let Some(body) = body else {
        return Some(false);
    };
    let mut reread_file = false;
    for (key, value) in body.as_object()? {
        match (key.as_str(), value) {
            ("reread_file", JsonValue::Bool(reread)) => reread_file = *reread,
            _ => return None,
        }
    }
    Some(reread_file)
}

/// Parse a `POST /properties/save` body: `mode`, `paths` (paths or prefixes), `remove`
/// (property paths) and `force`. No error repeats a value.
fn save_request(value: JsonValue) -> Result<SaveRequest, Box<Response>> {
    let invalid = || Box::new(error(StatusCode::BAD_REQUEST, "invalid_request"));
    let JsonValue::Object(body) = value else {
        return Err(invalid());
    };
    let strings = |value: JsonValue| -> Result<Vec<String>, Box<Response>> {
        let JsonValue::Array(items) = value else {
            return Err(invalid());
        };
        let mut out: Vec<String> = Vec::with_capacity(items.len());
        let mut seen: HashSet<String> = HashSet::with_capacity(items.len());
        for item in items {
            let JsonValue::String(text) = item else {
                return Err(invalid());
            };
            if seen.insert(text.clone()) {
                out.push(text);
            }
        }
        Ok(out)
    };
    let mut request = SaveRequest::default();
    let mut remove = Vec::new();
    for (key, value) in body {
        match (key.as_str(), value) {
            ("mode", JsonValue::String(mode)) => {
                request.mode = match mode.as_str() {
                    "overrides" => Mode::Overrides,
                    "effective" => Mode::Effective,
                    _ => return Err(invalid()),
                }
            }
            ("paths", value) => request.paths = strings(value)?,
            ("remove", value) => remove = strings(value)?,
            ("force", JsonValue::Bool(force)) => request.force = force,
            _ => return Err(invalid()),
        }
    }
    if request.paths.len() > PROPS.len() {
        return Err(invalid());
    }
    let unknown: Vec<String> = request
        .paths
        .iter()
        .filter(|prefix| !PROPS.iter().any(|prop| matches_prefix(prop.path, prefix)))
        .chain(remove.iter().filter(|path| by_path(path).is_none()))
        .cloned()
        .collect();
    if !unknown.is_empty() {
        return Err(Box::new(unknown_property(&unknown)));
    }
    request.remove = remove
        .iter()
        .map(|path| by_path(path).expect("checked above"))
        .collect();
    Ok(request)
}

#[cfg(test)]
mod tests;
