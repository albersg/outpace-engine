//! Text renderings of the registry and the startup layers for `outpace config show` and
//! `outpace config schema`. Secret values are never rendered.

use super::layers::{Layers, Source};
use super::{Apply, DefaultValue, Effect, Prop, Type, Unit, Value, PROPS};
use crate::config::Config;
use std::fmt::Write as _;

/// Whether `path` is `prefix` or continues it on a segment boundary.
pub fn matches_prefix(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/// The properties under any of `prefixes` (all of them when empty). A prefix that matches no
/// property is an error, so a typo does not print an empty list.
pub fn select(prefixes: &[String]) -> Result<Vec<&'static Prop>, String> {
    for prefix in prefixes {
        if !PROPS.iter().any(|prop| matches_prefix(prop.path, prefix)) {
            return Err(format!("unknown property or prefix {prefix}"));
        }
    }
    Ok(PROPS
        .iter()
        .copied()
        .filter(|prop| {
            prefixes.is_empty()
                || prefixes
                    .iter()
                    .any(|prefix| matches_prefix(prop.path, prefix))
        })
        .collect())
}

/// `outpace config show`: each property's value and the layer it comes from, in TOML form.
/// With `layers`, every layer that sets a property is listed under it.
pub fn show(layers: &Layers, props: &[&'static Prop], with_layers: bool) -> String {
    let mut out = String::new();
    if let Some(image) = &layers.image {
        if !image.path.as_os_str().is_empty() {
            let _ = writeln!(out, "# defaults file: {}", image.path.display());
        }
    }
    match &layers.file {
        Some(file) if file.exists => {
            let _ = writeln!(out, "# config file: {}", file.path.display());
        }
        Some(file) => {
            let _ = writeln!(out, "# config file: {} (absent)", file.path.display());
        }
        None => out.push_str("# config file: disabled (--no-config)\n"),
    }
    let defaults = Config::default();
    for prop in props {
        let source = layers.source(prop);
        let value = match source {
            Source::Default => default_display(prop, &defaults),
            Source::Env(name) => env_display(prop, name),
            _ => layers
                .value(prop, source)
                .map_or_else(String::new, |setting| setting.display.clone()),
        };
        let _ = writeln!(out, "{} = {value}  # {source}", prop.path);
        if !with_layers {
            continue;
        }
        let _ = writeln!(out, "#   default  {}", default_display(prop, &defaults));
        for (name, layer) in [("image", Source::Image), ("file", Source::File)] {
            if let Some(setting) = layers.value(prop, layer) {
                let line = setting
                    .line
                    .map(|line| format!(" (line {line})"))
                    .unwrap_or_default();
                let _ = writeln!(out, "#   {name:<8} {}{line}", setting.display);
            }
        }
        for name in std::iter::once(prop.env).chain(prop.aliases.iter().copied()) {
            if std::env::var_os(name).is_some() {
                let _ = writeln!(out, "#   env      {}  ({name})", env_display(prop, name));
            }
        }
        if let Some(setting) = layers.value(prop, Source::Cli) {
            let _ = writeln!(out, "#   cli      {}", setting.display);
        }
    }
    out
}

/// A property's built-in default as `show` prints it.
fn default_display(prop: &Prop, defaults: &Config) -> String {
    match &prop.default {
        DefaultValue::Fixed(value) => value_display(prop, value),
        DefaultValue::Derived(description) => match (prop.get)(defaults) {
            value @ (Value::Bool(_) | Value::Uint(_) | Value::Text(_)) => {
                value_display(prop, &value)
            }
            _ => format!("({description})"),
        },
    }
}

fn value_display(prop: &Prop, value: &Value) -> String {
    match value {
        Value::Bool(value) => value.to_string(),
        Value::Uint(value) => value.to_string(),
        Value::Text(text) => serde_json::Value::from(text.as_ref()).to_string(),
        Value::Unset => "(unset)".to_owned(),
        Value::Empty if matches!(prop.ty, Type::Map) => "{}".to_owned(),
        Value::Empty => "[]".to_owned(),
        Value::BuiltIn => "(built-in)".to_owned(),
        Value::Set => "(set)".to_owned(),
        Value::External => "(unset)".to_owned(),
    }
}

/// An environment value in TOML form (see [`super::layers::env_toml`]); secrets show only
/// that they are set.
fn env_display(prop: &Prop, name: &str) -> String {
    if prop.flags.secret() {
        return "(set)".to_owned();
    }
    let raw = std::env::var_os(name).unwrap_or_default();
    super::layers::env_toml(prop, &raw.to_string_lossy())
}

fn type_name(ty: Type) -> String {
    match ty {
        Type::Bool => "bool".to_owned(),
        Type::Uint => "uint".to_owned(),
        Type::Addr => "addr".to_owned(),
        Type::Path => "path".to_owned(),
        Type::Str => "string".to_owned(),
        Type::Enum(values) => format!("enum({})", values.join(", ")),
        Type::List(element) => format!("list<{element}>"),
        Type::Map => "map".to_owned(),
    }
}

pub(super) fn unit_name(unit: Unit) -> &'static str {
    match unit {
        Unit::Http => "http",
        Unit::Rtmp => "rtmp",
        Unit::Srt => "srt",
        Unit::Peer => "peer",
        Unit::Relay => "relay",
        Unit::BroadcastSources => "broadcast_sources",
        Unit::Support => "support",
    }
}

fn apply_name(apply: Apply) -> String {
    match apply {
        Apply::Live(Effect::Now) => "live (now)".to_owned(),
        Apply::Live(Effect::New(what)) => format!("live (new {what})"),
        Apply::Reload(unit) => format!("reload ({})", unit_name(unit)),
        Apply::Restart => "restart".to_owned(),
    }
}

pub(super) fn default_json(prop: &Prop) -> (serde_json::Value, Option<&'static str>) {
    use serde_json::Value as Json;
    match &prop.default {
        DefaultValue::Fixed(value) => match value {
            Value::Bool(value) => (Json::Bool(*value), None),
            Value::Uint(value) => (Json::from(*value), None),
            Value::Text(text) => (Json::from(text.as_ref()), None),
            Value::Empty if matches!(prop.ty, Type::Map) => {
                (Json::Object(Default::default()), None)
            }
            Value::Empty => (Json::Array(Vec::new()), None),
            Value::BuiltIn => (Json::Null, Some("the built-in list")),
            Value::Unset | Value::Set | Value::External => (Json::Null, None),
        },
        DefaultValue::Derived(description) => (Json::Null, Some(description)),
    }
}

/// `outpace config schema --format json`: the registry as one JSON document.
pub fn schema_json() -> String {
    use serde_json::{json, Value as Json};
    let properties: Vec<Json> = PROPS
        .iter()
        .map(|prop| {
            let (default, default_note) = default_json(prop);
            let mut entry = json!({
                "path": prop.path,
                "env": prop.env,
                "type": type_name(prop.ty),
                "default": default,
                "apply": match prop.apply {
                    Apply::Live(_) => "live",
                    Apply::Reload(_) => "reload",
                    Apply::Restart => "restart",
                },
                "applies": super::store::applies(prop),
                "secret": prop.flags.secret(),
                "local_access": prop.flags.local_access(),
                "doc": prop.doc,
            });
            let object = entry.as_object_mut().expect("object");
            if !prop.aliases.is_empty() {
                object.insert("aliases".into(), json!(prop.aliases));
            }
            if let Some(unit) = prop.unit {
                object.insert("unit".into(), json!(unit));
            }
            if let Some(note) = default_note {
                object.insert("default_note".into(), json!(note));
            }
            match prop.apply {
                Apply::Live(Effect::Now) => {
                    object.insert("effect".into(), json!("now"));
                }
                Apply::Live(Effect::New(what)) => {
                    object.insert("effect".into(), json!(format!("new {what}")));
                }
                Apply::Reload(unit) => {
                    object.insert("reload_unit".into(), json!(unit_name(unit)));
                }
                Apply::Restart => {}
            }
            entry
        })
        .collect();
    let mut text =
        serde_json::to_string_pretty(&json!({ "properties": properties })).expect("serializable");
    text.push('\n');
    text
}

/// The `Applies` cell of the Markdown table: [`applies`](super::store::applies), and for a
/// property that applies now but only to what starts afterwards, which things those are.
fn applies_cell(prop: &Prop) -> String {
    match (super::store::applies(prop), prop.apply) {
        (applies @ "now", Apply::Live(Effect::New(what))) => format!("{applies} (new {what})"),
        (applies, _) => applies.to_owned(),
    }
}

/// `outpace config schema --format markdown`: the registry as a Markdown table.
pub fn schema_markdown() -> String {
    let mut out = String::from(
        "| Property | Variable | Type | Default | Applies | Planned apply | Flags | Description |\n| --- | --- | --- | --- | --- | --- | --- | --- |\n",
    );
    for prop in PROPS {
        let mut ty = type_name(prop.ty);
        if let Some(unit) = prop.unit {
            let _ = write!(ty, " ({unit})");
        }
        let default = match &prop.default {
            DefaultValue::Fixed(value) => format!("`{}`", value_display(prop, value)),
            DefaultValue::Derived(description) => description.to_string(),
        };
        let mut env = format!("`{}`", prop.env);
        for alias in prop.aliases {
            let _ = write!(env, ", `{alias}` (deprecated)");
        }
        let flags: Vec<&str> = [
            (prop.flags.secret(), "secret"),
            (prop.flags.local_access(), "local-access"),
        ]
        .into_iter()
        .filter_map(|(set, name)| set.then_some(name))
        .collect();
        let _ = writeln!(
            out,
            // A code span, so `list<string>` shows as text instead of being read as an HTML tag.
            "| `{}` | {env} | `{}` | {default} | {} | {} | {} | {} |",
            prop.path,
            ty.replace('|', "\\|"),
            applies_cell(prop),
            apply_name(prop.apply),
            flags.join(", "),
            prop.doc.replace('|', "\\|"),
        );
    }
    out
}
