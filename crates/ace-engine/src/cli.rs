use std::net::SocketAddrV4;

use crate::key_names::unix_now;
use ace_swarm::resolve::infohash_hex;
use clap::{Args, Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(
    name = "outpace",
    version,
    about = "Stream and broadcast public Acestream content",
    long_about = "Stream and broadcast public Acestream content.\n\nThe native CLI and /streams API are the primary interface. The supported Ace HTTP subset (/ace/getstream, /server/api) is enabled by default; disable it with OUTPACE_ACE_COMPAT=0."
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
    #[command(flatten)]
    pub sources: SourceArgs,
}

/// Where properties come from (see the Properties wiki page). Accepted before or after any
/// subcommand.
#[derive(Debug, Clone, Default, Args)]
pub struct SourceArgs {
    /// Engine config file (TOML). Defaults to OUTPACE_CONFIG, else
    /// <config dir>/outpace/outpace.toml. A missing file is an empty layer.
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<std::path::PathBuf>,
    /// Read no config file.
    #[arg(long, global = true)]
    pub no_config: bool,
    /// Set a property for this run, above the environment and the config file (repeatable):
    /// --set stream.hls.window_segments=10
    #[arg(long = "set", global = true, value_name = "PATH=VALUE")]
    pub set: Vec<String>,
}

impl SourceArgs {
    /// The loader options these flags select.
    pub fn options(&self) -> Result<crate::props::layers::Options, String> {
        use crate::props::layers::{ConfigChoice, Options};
        let config = match (&self.config, self.no_config) {
            (Some(_), true) => return Err("--config and --no-config cannot be combined".into()),
            (Some(path), false) => ConfigChoice::Path(path.clone()),
            (None, true) => ConfigChoice::Disabled,
            (None, false) => ConfigChoice::Auto,
        };
        Ok(Options::new(config, self.set.clone()))
    }

    /// `outpace service` takes none of these flags: the Service Control Manager starts
    /// `service run` with no arguments, so a flag given to `install` would not reach it, and the
    /// service chooses its config file itself (see the Deployment wiki page).
    #[cfg_attr(not(windows), allow(dead_code))]
    pub fn reject_for_service(&self) -> Result<(), String> {
        if self.config.is_none() && !self.no_config && self.set.is_empty() {
            return Ok(());
        }
        Err(
            "--config, --no-config and --set do not apply to `outpace service`; the service \
             reads OUTPACE_CONFIG from its Environment registry value, else \
             %ProgramData%\\outpace\\outpace.toml"
                .into(),
        )
    }
}

impl Cli {
    pub fn parse_cli() -> Self {
        Self::parse_cli_from(std::env::args_os())
    }

    fn parse_cli_from<I, T>(args: I) -> Self
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString>,
    {
        let mut args = args.into_iter().map(Into::into).collect::<Vec<_>>();
        if args.len() == 1 {
            args.push("serve".into());
        }
        // `outpace --config PATH` alone still means `serve`.
        match Self::try_parse_from(&args) {
            Err(error) if error.kind() == clap::error::ErrorKind::MissingSubcommand => {
                args.push("serve".into());
                Self::parse_from(args)
            }
            parsed => parsed.unwrap_or_else(|error| error.exit()),
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the HTTP API, RTMP ingest listener, and enabled peer services.
    Serve(ServeArgs),
    /// Create or resume a named broadcast and run its ingest server.
    Broadcast(BroadcastArgs),
    /// Write a live MPEG-TS stream (or verified VOD with --vod) to stdout.
    Play(PlayArgs),
    /// Check that a running daemon answers /healthz; exit 0 if healthy, 1 otherwise.
    Healthcheck(HealthcheckArgs),
    /// Export or import descriptor bundles, to share resolved descriptors offline.
    #[command(subcommand)]
    Descriptors(DescriptorsCommand),
    /// Inspect the engine's properties: effective values and their sources, validation, and
    /// the property schema. Starts nothing and uses no network.
    #[command(subcommand)]
    Config(ConfigCommand),
    /// Install, remove, or run outpace as a Windows service.
    #[cfg(windows)]
    #[command(subcommand)]
    Service(ServiceCommand),
}

#[derive(Debug, Subcommand)]
pub enum DescriptorsCommand {
    /// Write the saved catalog descriptors and the imported bundles' entries as one bundle.
    Export(ExportArgs),
    /// Check a bundle file as a whole and add it to the imported bundles.
    Import(ImportArgs),
}

#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Write the bundle to this file instead of standard output (mode 0600 on unix; on
    /// Windows it takes the folder's permissions).
    #[arg(long)]
    pub out: Option<std::path::PathBuf>,
    /// Sign the bundle with the ed25519 seed in this file (32 bytes, raw or 64 hex).
    #[arg(long)]
    pub sign_key: Option<std::path::PathBuf>,
}

#[derive(Debug, Args)]
pub struct ImportArgs {
    /// The bundle file.
    pub file: std::path::PathBuf,
    /// Require a valid signature by this ed25519 public key (64 hex). Without it the bundle's
    /// content-id mappings carry "unsigned bundle" provenance.
    #[arg(long)]
    pub signer: Option<String>,
    /// Whether the bundle vouches for content ids on its own (acestream), or only through
    /// attestations by keys in OUTPACE_RESOLVER_ATTESTERS (none). Defaults to acestream with
    /// --signer and to none without it.
    #[arg(long, value_parser = ["acestream", "none"])]
    pub trust: Option<String>,
    /// Import a bundle from the same signer even if it is older than the one already imported.
    #[arg(long)]
    pub force: bool,
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Print each property's effective value and the layer it comes from (default, image,
    /// file, env:<NAME>, cli). Secret values are never printed.
    Show(ConfigShowArgs),
    /// Validate the defaults file, the config file, the environment and --set as `serve`
    /// would, then exit: 0 when valid, 1 with the error otherwise.
    Check,
    /// Print the property registry.
    Schema(ConfigSchemaArgs),
}

#[derive(Debug, Args)]
pub struct ConfigShowArgs {
    /// Only properties under this dotted prefix (repeatable).
    #[arg(long)]
    pub prefix: Vec<String>,
    /// Also list every layer that sets each property.
    #[arg(long)]
    pub layers: bool,
}

#[derive(Debug, Args)]
pub struct ConfigSchemaArgs {
    #[arg(long, value_parser = ["json", "markdown"], default_value = "json")]
    pub format: String,
}

#[derive(Debug, Args)]
pub struct HealthcheckArgs {
    /// Address of the HTTP API to probe. Defaults to the address the engine recorded in
    /// http-addr in its data directory (a wildcard bind is probed on loopback), else http.bind
    /// from the startup layers (defaults file, config file, OUTPACE_BIND, --set), else
    /// 127.0.0.1:6878.
    #[arg(long)]
    pub addr: Option<std::net::SocketAddr>,
    /// Seconds to wait for the connection and the response.
    #[arg(long, default_value_t = 3)]
    pub timeout: u64,
}

#[cfg(windows)]
#[derive(Debug, Subcommand)]
pub enum ServiceCommand {
    /// Register outpace as an automatic-start service running as the NT SERVICE\outpace
    /// virtual account, with a private data directory (needs an elevated prompt). It is not
    /// started.
    Install,
    /// Stop the service if it is running, then remove it (needs an elevated prompt).
    Uninstall,
    /// Entry point used by the Service Control Manager; not meant to be run by hand.
    Run,
}

#[derive(Debug, Args)]
pub struct ServeArgs {}

#[derive(Debug, Args)]
pub struct BroadcastArgs {
    /// Broadcast name (1-64 ASCII letters, digits, '.', '_' or '-').
    #[arg(value_parser = parse_broadcast_name)]
    pub name: String,
    /// Host advertised in printed ingest and transport URLs.
    #[arg(long = "public-host")]
    pub public_host: Option<String>,
    /// Register this broadcast with the AceStream catalog so stock AceStream clients can play
    /// its catalog acestream:// link. This publishes the descriptor (trackers, public key) to
    /// the catalog operator and cannot be undone. The choice is saved with the broadcast and
    /// kept on later runs; only deleting the broadcast clears it.
    #[arg(long)]
    pub register: bool,
    /// Give this broadcast a self-certifying key: name, published in the BitTorrent DHT and
    /// kept across restarts: key:<this daemon's broadcast key>/<label>. The key is created in
    /// the data directory on first use. Not available in private peer mode.
    #[arg(long)]
    pub key_name: bool,
    /// The key: name's label (implies --key-name). Defaults to the broadcast name in lowercase;
    /// an empty value gives the bare key:<public key>.
    #[arg(long, value_name = "LABEL")]
    pub key_label: Option<String>,
}

fn parse_broadcast_name(value: &str) -> Result<String, String> {
    crate::broadcast::valid_broadcast_name(value)
        .then(|| value.to_string())
        .ok_or_else(|| {
            "broadcast name must be 1-64 ASCII letters, digits, '.', '_' or '-' and cannot be '.' or '..'"
                .to_string()
        })
}

#[derive(Debug, Args)]
pub struct PlayArgs {
    // Clap uses this text verbatim for CLI help; preserve the angle-bracket placeholder.
    #[allow(rustdoc::invalid_html_tags)]
    /// acestream://<content-id> URL, key:<public-key>[/<label>] name, or HTTP(S) transport-file
    /// URL. A key: name is resolved through the DHT and any configured open resolvers. `acestream:?infohash=` and
    /// magnet inputs resolve live descriptors through the authenticated catalog, requiring
    /// the descriptor to match the requested infohash. Remote Outpace broadcast Ace links require
    /// OUTPACE_BEP9_CONTENT_ID_FALLBACK=1; transport-file URLs are also supported.
    pub input: String,
    /// Bootstrap peer to try in addition to configured discovery (repeatable).
    #[arg(long = "peer")]
    pub peers: Vec<SocketAddrV4>,
    /// Treat the target as a VOD: download it, verify each piece against the descriptor's
    /// SHA-1 hashes, and write the verified bytes to stdout (instead of a live TS). A
    /// multi-file torrent needs the URI `index=N` option (zero-based raw metainfo file index).
    #[arg(long)]
    pub vod: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaybackTarget {
    pub provider_id: String,
    /// The URI `index` option, kept only by [`Self::parse_vod`]; `None` when absent.
    pub file_index: Option<u32>,
}

impl PlaybackTarget {
    /// Parse a live (or default-file) playback target. A non-default URI `index` is refused.
    pub fn parse(input: &str) -> Result<Self, String> {
        Self::parse_with(input, false)
    }

    /// Parse a native VOD target, keeping any URI `index=N` file selector.
    pub fn parse_vod(input: &str) -> Result<Self, String> {
        Self::parse_with(input, true)
    }

    fn parse_with(input: &str, vod: bool) -> Result<Self, String> {
        let input = input.trim();
        if let Some(alias) = input.strip_prefix("local:") {
            return crate::local_descriptors::alias_valid(alias)
                .then(|| Self {
                    provider_id: input.to_owned(),
                    file_index: None,
                })
                .ok_or_else(|| "invalid local descriptor alias".into());
        }
        if crate::key_names::is_key_id(input) {
            return key_target(input);
        }
        if let Some(rest) = input.strip_prefix("acestream://") {
            let rest = rest.split('#').next().unwrap_or("");
            let (id, query) = rest.split_once('?').unwrap_or((rest, ""));
            let file_index = validate_uri_options(&parse_query(query)?, vod)?;
            return content_id_target(id).map(|target| target.with_file_index(file_index));
        }
        if input.starts_with("magnet:") {
            return magnet_target(input);
        }
        // A bare transport-file URL is unambiguous — accept it directly so a URL carrying its own
        // `&`-joined query string never has to be squeezed through the `acestream:?` form.
        if input.starts_with("http://") || input.starts_with("https://") {
            return url_target(input);
        }
        if let Some(query) = input.strip_prefix("acestream:?") {
            // `parse_query` percent-decodes values, so a `url=`/`magnet=` whose own query string
            // is percent-encoded (`%26` for `&`) survives — matching the HTTP query contract. A
            // URL with literal `&` should use the bare-`http(s)://` form above instead.
            let params = parse_query(query.split('#').next().unwrap_or(""))?;
            let file_index = validate_uri_options(&params, vod)?;
            let target = if let Some(id) = params.get("content_id") {
                content_id_target(id)
            } else if let Some(id) = params.get("infohash") {
                infohash_target(id)
            } else if let Some(url) = params.get("url") {
                url_target(url)
            } else if let Some(magnet) = params.get("magnet") {
                magnet_target(magnet)
            } else {
                Err("acestream URL must contain content_id, infohash, url, or magnet".into())
            };
            return target.map(|target| target.with_file_index(file_index));
        }
        Err("expected an acestream://, acestream:?, magnet:, or http(s):// URL".into())
    }

    fn with_file_index(mut self, file_index: Option<u32>) -> Self {
        self.file_index = file_index;
        self
    }
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse_cli();
    // The schema needs no layers, and the Windows service reads its own.
    let layers = match &cli.command {
        Command::Config(ConfigCommand::Schema(_)) => None,
        #[cfg(windows)]
        Command::Service(_) => {
            cli.sources.reject_for_service()?;
            None
        }
        _ => Some(load_layers(&cli.sources)?),
    };
    match cli.command {
        Command::Config(command) => run_config(command, layers.unwrap_or_default()),
        Command::Serve(_) => run_serve().await,
        Command::Broadcast(args) => run_broadcast(args).await,
        Command::Play(args) => run_play(args).await,
        Command::Healthcheck(args) => run_healthcheck(args),
        Command::Descriptors(command) => tokio::task::block_in_place(|| run_descriptors(command)),
        #[cfg(windows)]
        Command::Service(command) => tokio::task::block_in_place(|| match command {
            ServiceCommand::Install => crate::win_service::install(),
            ServiceCommand::Uninstall => crate::win_service::uninstall(),
            ServiceCommand::Run => crate::win_service::run(),
        }),
    }
}

/// Read the startup layers and install them for every later `OUTPACE_*` read.
fn load_layers(
    sources: &SourceArgs,
) -> Result<crate::props::layers::Layers, Box<dyn std::error::Error>> {
    let layers = crate::props::layers::load(&sources.options()?)?;
    layers.install();
    Ok(layers)
}

fn run_config(
    command: ConfigCommand,
    layers: crate::props::layers::Layers,
) -> Result<(), Box<dyn std::error::Error>> {
    use crate::props::report;
    use std::io::Write;
    let text = match command {
        ConfigCommand::Show(args) => {
            let props = report::select(&args.prefix)?;
            report::show(&layers, &props, args.layers)
        }
        ConfigCommand::Check => {
            crate::runtime::config_from_env()?;
            format!("outpace config: valid ({})\n", layers.summary())
        }
        ConfigCommand::Schema(args) => match args.format.as_str() {
            "markdown" => report::schema_markdown(),
            _ => report::schema_json(),
        },
    };
    std::io::stdout().lock().write_all(text.as_bytes())?;
    Ok(())
}

pub(crate) fn run_descriptors(
    command: DescriptorsCommand,
) -> Result<(), Box<dyn std::error::Error>> {
    // Only the data directory: these commands start nothing, so serve-time checks don't apply.
    let data_dir = crate::runtime::data_dir_from_env();
    let imported_dir = crate::resolvers::bundles::imported_dir(&data_dir);
    match command {
        DescriptorsCommand::Export(args) => {
            let seed = args
                .sign_key
                .as_deref()
                .map(crate::descriptor_bundles::read_signing_seed)
                .transpose()?;
            let (bytes, summary) = crate::descriptor_bundles::export(
                &data_dir.join(crate::config::DESCRIPTOR_FALLBACK_SUBDIR),
                &imported_dir,
                seed.as_ref(),
                unix_now(),
            )?;
            match &args.out {
                Some(path) => crate::resolvers::bundles::write_private_file(path, &bytes)?,
                None => {
                    use std::io::Write;
                    let mut stdout = std::io::stdout().lock();
                    stdout.write_all(&bytes)?;
                    stdout.flush()?;
                }
            }
            eprintln!(
                "outpace descriptors: exported {} saved catalog descriptor(s) and {} imported entr{}",
                summary.catalog,
                summary.imported,
                if summary.imported == 1 { "y" } else { "ies" }
            );
            match seed {
                Some(seed) => eprintln!(
                    "outpace descriptors: signed by {}; import it with --signer set to that key",
                    hex::encode(ace_resolve::bundle::public_key(&seed))
                ),
                None => eprintln!(
                    "outpace descriptors: unsigned; sign it with --sign-key so an importer can check who made it"
                ),
            }
            if summary.without_transport > 0 {
                eprintln!(
                    "outpace descriptors: {} saved descriptor(s) were stored by an older version without their transport; they are exported after the catalog answers for them again",
                    summary.without_transport
                );
            }
            if summary.unusable + summary.skipped + summary.unreadable_bundles > 0 {
                eprintln!(
                    "outpace descriptors: left out {} expired or unusable, {} duplicate or untrusted entr{}, {} unreadable bundle(s)",
                    summary.unusable,
                    summary.skipped,
                    if summary.skipped == 1 { "y" } else { "ies" },
                    summary.unreadable_bundles
                );
            }
            if summary.oversized_bundles > 0 {
                eprintln!(
                    "outpace descriptors: left out {} imported bundle(s) that would take the export over its size or entry limit",
                    summary.oversized_bundles
                );
            }
            if let Some(until) = summary.vouches_until {
                let now = unix_now();
                eprintln!(
                    "outpace descriptors: its content ids answer on their own for {} more (30 days after the oldest was resolved); after that only with a trusted attestation",
                    crate::resolvers::bundles::describe_span(until.saturating_sub(now))
                );
            }
            Ok(())
        }
        DescriptorsCommand::Import(args) => {
            let signer = args
                .signer
                .as_deref()
                .map(|key| {
                    ace_resolve::bundle::parse_key(&key.trim().to_ascii_lowercase())
                        .filter(ace_resolve::record::is_strict_key)
                        .ok_or("--signer must be a 64-hex ed25519 public key")
                })
                .transpose()?;
            // An unsigned bundle vouches for content ids only when the user says so.
            let vouches = match args.trust.as_deref() {
                Some(trust) => trust == "acestream",
                None => signer.is_some(),
            };
            let imported = crate::resolvers::bundles::import(
                &imported_dir,
                &args.file,
                signer,
                vouches,
                args.force,
                unix_now(),
            )?;
            eprintln!(
                "outpace descriptors: imported {} entr{} into {}",
                imported.entries,
                if imported.entries == 1 { "y" } else { "ies" },
                imported.path.display()
            );
            if imported.replaced > 0 {
                eprintln!(
                    "outpace descriptors: replaced {} earlier import(s) of the same file or signer",
                    imported.replaced
                );
            }
            for (path, error) in &imported.not_removed {
                eprintln!(
                    "outpace descriptors: warning: could not remove the replaced {}: {error}; delete it to stop it answering",
                    path.display()
                );
            }
            if let Some(warning) = imported.stale_vouch(vouches, unix_now()) {
                eprintln!("outpace descriptors: warning: {warning}");
            }
            if signer.is_none() {
                if imported.signed_by.is_some() {
                    eprintln!(
                        "outpace descriptors: warning: the bundle is signed, but without --signer the signature only proves the file is intact"
                    );
                }
                if vouches {
                    eprintln!(
                        "outpace descriptors: warning: unsigned import trusted for content ids: whoever made this file decides what those ids play; pass --signer to check who made it"
                    );
                } else {
                    eprintln!(
                        "outpace descriptors: imported without --signer, so its content ids answer only with an attestation by a key in OUTPACE_RESOLVER_ATTESTERS; pass --trust acestream to trust the file itself"
                    );
                }
            }
            eprintln!("outpace descriptors: restart outpace serve to use a newly imported bundle");
            Ok(())
        }
    }
}

fn run_healthcheck(args: HealthcheckArgs) -> Result<(), Box<dyn std::error::Error>> {
    // Through the startup layers, so a bind set in the config or defaults file is found.
    let bind_env = crate::runtime::strict_env(crate::props::HTTP_BIND.env)?;
    let recorded = match args.addr {
        Some(_) => None,
        None => crate::healthcheck::recorded_address(&crate::runtime::data_dir_from_env()),
    };
    let addr = crate::healthcheck::target(
        args.addr,
        recorded,
        bind_env.as_deref(),
        crate::config::Config::default().bind,
    )?;
    if let Err(error) =
        crate::healthcheck::probe(addr, std::time::Duration::from_secs(args.timeout.max(1)))
    {
        eprintln!("outpace healthcheck: {error}");
        std::process::exit(1);
    }
    eprintln!("outpace healthcheck: {addr} healthy");
    Ok(())
}

async fn run_serve() -> Result<(), Box<dyn std::error::Error>> {
    let result = serve_from_env().await;
    // Exit code 0 after a clean stop, 1 when serving ends with an error (main returns it).
    // Non-panicking writes: a closed stderr must not turn exit code 1 into a 101 panic here.
    let _ = match &result {
        Ok(()) => ace_log::try_log(format_args!("[serve] stopped; exit code 0")),
        Err(error) => ace_log::try_log(format_args!("[serve] fatal: {error}; exit code 1")),
    };
    result
}

async fn serve_from_env() -> Result<(), Box<dyn std::error::Error>> {
    let config = crate::runtime::config_from_env()?;
    crate::props::layers::log_installed();
    let peers = crate::runtime::bootstrap_peers_from_env();
    let runtime = crate::runtime::build_runtime(config, peers).await?;
    crate::runtime::serve_http(runtime).await
}

fn broadcast_config(
    mut config: crate::config::Config,
) -> Result<crate::config::Config, &'static str> {
    if config.peer_policy.is_private() {
        return Err("private_mode_broadcast_cli_requires_inbound_peers");
    }
    if config.proxy.always_proxied() {
        return Err("OUTPACE_PROXY_MODE=on cannot broadcast: peers cannot reach the engine");
    }
    config.enable_inbound = true;
    Ok(config)
}

/// The settings `outpace broadcast` changes after the configuration is read, as `cli` layer
/// values, so `GET /properties` reports what the engine runs and where it came from: inbound
/// serving, which [`broadcast_config`] always turns on, and `broadcast.options` when
/// `--key-name` or `--key-label` changed a profile.
fn broadcast_cli_settings(
    config: &crate::config::Config,
    key_names: bool,
) -> Vec<(&'static crate::props::Prop, crate::props::layers::Setting)> {
    let mut values = vec![(
        &crate::props::PEER_INBOUND_ENABLED,
        config.enable_inbound.to_string(),
    )];
    if key_names {
        if let Ok(json) = serde_json::to_string(&config.broadcast_options) {
            values.push((&crate::props::BROADCAST_OPTIONS, json));
        }
    }
    values
        .into_iter()
        .filter_map(|(prop, value)| {
            crate::props::layers::parse_set(&format!("{}={value}", prop.path))
                .ok()
                .map(|(_, setting)| (prop, setting))
        })
        .collect()
}

/// The printed URLs use `--public-host`, so the HTTP API must answer that `Host` too. Its port
/// is dropped and an IP literal needs no entry. A value that is not a host name is only warned
/// about (the guard keeps refusing it); a full allowlist is an error.
fn allow_public_host(
    config: &mut crate::config::Config,
    public_host: Option<&str>,
) -> Result<(), &'static str> {
    use crate::http::host_guard::AllowedHostsError;
    let Some(host) = public_host else {
        return Ok(());
    };
    match config.allowed_hosts.add_authority(host) {
        Ok(()) => Ok(()),
        Err(AllowedHostsError::TooMany) => Err(
            "--public-host cannot be allowed: OUTPACE_ALLOWED_HOSTS already lists 64 hosts; remove one or add this host to it",
        ),
        Err(AllowedHostsError::Invalid) => {
            eprintln!("outpace broadcast: --public-host is not a host name, so the HTTP API will refuse it as Host; add the name to OUTPACE_ALLOWED_HOSTS");
            Ok(())
        }
    }
}

async fn run_broadcast(args: BroadcastArgs) -> Result<(), Box<dyn std::error::Error>> {
    let BroadcastArgs {
        name,
        public_host,
        register,
        key_name,
        key_label,
    } = args;
    let mut config = broadcast_config(crate::runtime::config_from_env()?)?;
    crate::props::layers::log_installed();
    let key_names = key_name || key_label.is_some();
    if key_names {
        crate::cli::apply_key_name_flags(&mut config, &name, key_label)?;
    }
    for (prop, setting) in broadcast_cli_settings(&config, key_names) {
        crate::props::layers::record_cli(prop, setting);
    }
    let hosts_before = config.allowed_hosts.clone();
    allow_public_host(&mut config, public_host.as_deref())?;
    if config.allowed_hosts != hosts_before {
        // The design files `--public-host` under the `cli` layer, so `GET /properties`
        // reports the list the Host guard really uses and where it came from.
        let prop = &crate::props::HTTP_ALLOWED_HOSTS;
        let entries = Vec::<String>::from(config.allowed_hosts.clone());
        crate::props::layers::record_cli(prop, crate::props::layers::list_setting(prop, &entries));
    }
    let peers = crate::runtime::bootstrap_peers_from_env();
    let runtime = crate::runtime::build_runtime(config, peers).await?;
    let bc = match crate::runtime::mint_broadcast(&runtime, &name).await {
        Ok(bc) => bc,
        Err(error) => {
            let _ = runtime.broadcasts.shutdown().await;
            runtime.manager.shutdown().await;
            return Err(Box::new(error));
        }
    };
    if register {
        // Saved before serving starts, so announcing registers it like a resumed opt-in.
        if let Err(error) = runtime.broadcasts.request_registration(&name, false).await {
            let _ = runtime.broadcasts.shutdown().await;
            runtime.manager.shutdown().await;
            return Err(match error {
                crate::http::RegistrationRefused::PrivateMode => {
                    "catalog_disabled_in_private_mode".into()
                }
                crate::http::RegistrationRefused::Broadcast(error) => Box::new(error),
            });
        }
    }
    // The serving runtime starts the same entry-owned announcers after listener startup.

    let bind = runtime.config.bind;
    let urls = crate::runtime::broadcast_ingest_urls(
        runtime.config.bind,
        runtime.config.rtmp_bind,
        public_host.clone(),
        &name,
    );
    let transport_host = public_host.unwrap_or_else(|| bind.ip().to_string());
    let content_id = infohash_hex(&bc.content_id);
    let infohash = infohash_hex(&bc.infohash);
    let catalog_id = runtime
        .broadcasts
        .registry
        .catalog_content_id(&bc.content_id)
        .map(|id| infohash_hex(&id));
    let registering = runtime.config.broadcast_catalog_register || bc.cursor.register_intent();

    eprint!(
        "{}",
        broadcast_output(
            &name,
            &urls,
            &content_id,
            &infohash,
            &transport_host,
            bind.port(),
            runtime.config.peer_listen,
            catalog_id.as_deref(),
        )
    );
    if let Some(key_name) = runtime.broadcasts.registry.key_name(&name) {
        eprint!(
            "{}",
            key_name_output(&key_name, &transport_host, bind.port())
        );
    }
    if registering && catalog_id.is_none() {
        eprintln!(
            "Catalog registration: on. The catalog acestream:// link for stock AceStream clients \
             is logged as \"[broadcast] {name}: catalog content id ...\" once registered."
        );
    }

    crate::runtime::serve_http(runtime).await
}

/// Opt `name` into a key: name for this run, keeping the rest of its profile.
fn apply_key_name_flags(
    config: &mut crate::config::Config,
    name: &str,
    key_label: Option<String>,
) -> Result<(), String> {
    if key_label
        .as_deref()
        .is_some_and(|label| !label.is_empty() && !ace_resolve::name::valid_label(label))
    {
        return Err(
            "--key-label must be 1-64 lowercase letters, digits, '.', '_' or '-', starting with a letter or digit"
                .into(),
        );
    }
    let mut profiles = config.broadcast_options.clone();
    let profile = profiles.entry(name.to_owned()).or_default();
    profile.key_name = true;
    if key_label.is_some() {
        profile.key_label = key_label;
    }
    crate::broadcast_options::validate_broadcast_options(&profiles)
        .map_err(|_| "--key-label is already used by another broadcast profile".to_owned())?;
    config.broadcast_options = profiles;
    Ok(())
}

/// The key: name lines of the broadcast banner.
fn key_name_output(key_name: &str, host: &str, port: u16) -> String {
    let route = crate::key_names::engine_id(key_name).unwrap_or_else(|_| key_name.to_owned());
    format!(
        concat!(
            "Key name: {key_name}\n",
            "Play it with: outpace play {key_name}\n",
            "HTTP: http://{host}:{port}/streams/ace/{route}.ts\n",
            "The key name stays the same across restarts and survives new descriptors.\n"
        ),
        key_name = key_name,
        host = host,
        port = port,
        route = route,
    )
}

#[allow(clippy::too_many_arguments)]
fn broadcast_output(
    name: &str,
    urls: &crate::runtime::BroadcastIngestUrls,
    content_id: &str,
    infohash: &str,
    transport_host: &str,
    transport_port: u16,
    peer_listen: std::net::SocketAddr,
    catalog_id: Option<&str>,
) -> String {
    // A known catalog id is the link stock clients play, so it comes first.
    let catalog = catalog_id.map_or_else(String::new, |id| {
        format!(
            "Catalog content ID: {id}\nAce link for stock AceStream clients: acestream://{id}\n"
        )
    });
    let ace_label = if catalog_id.is_some() {
        "Outpace-only Ace link"
    } else {
        "Ace link"
    };
    format!(
        concat!(
            "outpace broadcast: {name}\n",
            "RAW Ingest URL: {raw} (MPEG-TS)\n",
            "RTMP Ingest URL: {rtmp}\n",
            "{catalog}",
            "Content ID: {content_id}\n",
            "{ace_label}: acestream://{content_id}\n",
            "Remote Outpace consumers need OUTPACE_BEP9_CONTENT_ID_FALLBACK=1 for this raw-hash Ace link.\n",
            "The Transport URL also supports remote playback.\n",
            "Infohash: {infohash}\n",
            "Transport URL: http://{transport_host}:{transport_port}/broadcast/{name}\n",
            "Peer listen: {peer_listen}\n"
        ),
        name = name,
        catalog = catalog,
        ace_label = ace_label,
        raw = urls.raw.as_str(),
        rtmp = urls.rtmp.as_str(),
        content_id = content_id,
        infohash = infohash,
        transport_host = transport_host,
        transport_port = transport_port,
        peer_listen = peer_listen,
    )
}

fn play_provider_from_config(
    identity: std::sync::Arc<ace_wire::identity::Identity>,
    config: &crate::config::Config,
    peers: Vec<SocketAddrV4>,
    seed_registry: ace_swarm::listen::SeedRegistry,
) -> crate::ace_provider::AceProvider {
    // One-shot leech to stdout: it runs no inbound listener, so it discovers on the peer port
    // (never the HTTP port — issue #21) and does not self-announce as a dial-able seeder.
    // Content-id lookups also ask the operator's OUTPACE_TRACKERS (#578); private mode
    // contacts no trackers, and `with_trackers` ignores the list there.
    let lookup_trackers = if config.peer_policy.is_private() {
        Vec::new()
    } else {
        crate::ace_provider::content_id_lookup_trackers(
            &crate::runtime::broadcast_trackers_from_env(),
        )
    };
    crate::ace_provider::AceProvider::new(identity, config.peer_listen.port())
        .with_peer_policy(config.peer_policy.clone())
        .with_trackers(lookup_trackers)
        .with_bootstrap_peers(peers)
        .with_seed_registry(seed_registry)
        .with_seed_store_bytes(config.seed_store_bytes)
        .with_seed_store_retention(std::time::Duration::from_secs(config.seed_retention_secs))
        .with_cache(config.cache_type, config.cache_dir.clone())
        .with_vod_disk_reserve(config.vod_disk_reserve_bytes)
        .with_seeding_enabled(config.enable_seeding)
        .with_resolvers(std::sync::Arc::new(crate::resolvers::Resolvers::new(
            &config.resolvers,
        )))
        .with_bep9_content_id_fallback(config.bep9_content_id_fallback)
        .with_descriptor_fallback(
            config.descriptor_fallback_dir(),
            config.descriptor_fallback_entries,
        )
        .with_prefetch_pieces(config.prefetch_pieces)
        .with_skip_repeats(config.skip_repeats)
        .with_startup_buffer(config.startup_buffer)
        .with_live_recovery(config.live_recovery)
}

async fn run_play(args: PlayArgs) -> Result<(), Box<dyn std::error::Error>> {
    use crate::provider::StreamProvider;
    use tokio::io::AsyncWriteExt;

    let target = if args.vod {
        PlaybackTarget::parse_vod(&args.input)
    } else {
        PlaybackTarget::parse(&args.input)
    }
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let mut config = crate::runtime::config_from_env()?;
    let mut peers = crate::runtime::bootstrap_peers_from_env();
    peers.extend(args.peers);
    crate::private_network::validate_private_config(&config, &peers)?;
    crate::outbound_proxy::validate_proxy_config(&config)?;
    ace_swarm::proxy::install(&config.proxy);
    crate::runtime::install_process_policy(&mut config);
    let local_descriptors = config.private_descriptors.load()?;

    let identity = std::sync::Arc::new(crate::config::load_or_create_identity(&config.data_dir)?);
    ace_swarm::engine_profile::set_listen_port(config.peer_listen.port());
    crate::engine_identity::apply(&config)?;
    let provider = play_provider_from_config(
        identity,
        &config,
        peers,
        ace_swarm::listen::SeedRegistry::new(),
    )
    .with_local_descriptors(local_descriptors);

    // User-facing CLI progress: plain `eprintln!` on purpose (a human is watching this run,
    // so no `alog!` timestamp/`[tag]` prefix). See the `ace_log` crate docs.
    eprintln!("outpace play: {}", args.input);
    eprintln!("outpace play: provider id {}", target.provider_id);

    if args.vod {
        eprintln!("outpace play: VOD download (verified) to stdout");
        let vod = provider
            .resolve_vod(&target.provider_id)
            .await
            .map_err(|e| {
                eprintln!("outpace play: {e}");
                std::io::Error::other(e.to_string())
            })?;
        let mut stdout = tokio::io::stdout();
        write_selected_vod(vod.into(), target.file_index, &mut stdout).await?;
        return Ok(());
    }

    let mut source = provider.open(&target.provider_id).await.map_err(|e| {
        eprintln!("outpace play: {e}");
        std::io::Error::other(e.to_string())
    })?;
    let mut stdout = tokio::io::stdout();
    while let Some(chunk) = source.next().await {
        stdout.write_all(&chunk).await?;
        stdout.flush().await?;
    }
    Ok(())
}

/// Select the requested file (or the single file) of a resolved VOD and write exactly its
/// verified bytes. A refused selection writes nothing.
async fn write_selected_vod(
    vod: std::sync::Arc<dyn crate::provider::VodContent>,
    file_index: Option<u32>,
    output: &mut (impl tokio::io::AsyncWrite + Unpin),
) -> std::io::Result<()> {
    let selected = crate::vod_select::select(vod, file_index)
        .await
        .map_err(|e| {
            eprintln!("outpace play: {e}");
            std::io::Error::other(e.to_string())
        })?;
    let total = selected.content_length();
    if total == 0 {
        return Ok(());
    }
    let mut source = selected
        .open_range(0, total - 1)
        .await
        .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
    write_vod_output(source.as_mut(), total, output).await
}

async fn write_vod_output(
    source: &mut dyn crate::provider::VodByteSource,
    total: u64,
    output: &mut (impl tokio::io::AsyncWrite + Unpin),
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;

    let mut emitted = 0u64;
    while let Some(chunk) = source.next().await {
        let next = emitted.checked_add(chunk.len() as u64).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "VOD output length overflow",
            )
        })?;
        if next > total {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "VOD output exceeds its declared length",
            ));
        }
        output.write_all(&chunk).await?;
        emitted = next;
        output.flush().await?;
    }
    if emitted < total {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("VOD output ended after {emitted} of {total} bytes"),
        ));
    }
    Ok(())
}

/// A `key:` name (#616), in either spelling: its route form is the provider id.
fn key_target(id: &str) -> Result<PlaybackTarget, String> {
    Ok(PlaybackTarget {
        provider_id: crate::key_names::engine_id(id)?,
        file_index: None,
    })
}

fn content_id_target(id: &str) -> Result<PlaybackTarget, String> {
    if crate::key_names::is_key_id(id) {
        return key_target(id);
    }
    let id = normalize_hex40(id)?;
    Ok(PlaybackTarget {
        provider_id: format!("cid:{id}"),
        file_index: None,
    })
}

fn infohash_target(id: &str) -> Result<PlaybackTarget, String> {
    if crate::key_names::is_key_id(id) {
        return key_target(id);
    }
    Ok(PlaybackTarget {
        provider_id: normalize_hex40(id)?,
        file_index: None,
    })
}

fn url_target(url: &str) -> Result<PlaybackTarget, String> {
    Ok(PlaybackTarget {
        provider_id: crate::transport_url::encode_transport_url(url)?,
        file_index: None,
    })
}

fn magnet_target(magnet: &str) -> Result<PlaybackTarget, String> {
    let hex = crate::magnet::parse_magnet_infohash(magnet)?;
    infohash_target(&hex)
}

fn normalize_hex40(id: &str) -> Result<String, String> {
    crate::hex_id::normalize_hex40(id).ok_or_else(|| "identifier must be 40 hex characters".into())
}

/// Duplicate keys are rejected rather than resolved by position: a selector or file index
/// must not silently change meaning when a link is reordered.
fn parse_query(query: &str) -> Result<std::collections::BTreeMap<String, String>, String> {
    let mut params = std::collections::BTreeMap::new();
    for pair in query.split('&').filter(|pair| !pair.trim().is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = percent_decode(key.trim());
        if key.is_empty() || params.insert(key, percent_decode(value.trim())).is_some() {
            return Err("empty or duplicate query parameter".into());
        }
    }
    Ok(params)
}

fn validate_uri_options(
    params: &std::collections::BTreeMap<String, String>,
    vod: bool,
) -> Result<Option<u32>, String> {
    let params = params.iter().map(|(k, v)| (k.as_str(), v.as_str()));
    if vod {
        crate::source_options::vod_uri_file_index(params).map_err(Into::into)
    } else {
        crate::source_options::validate(params, true)
            .map(|()| None)
            .map_err(Into::into)
    }
}

/// Percent-decode a query value (`%XX` -> byte, `+` left as-is). Invalid escapes are kept
/// literally. Lets an `acestream:?url=`/`magnet=` value carry a percent-encoded query string
/// (`%26` for `&`) so it is not split apart by the `&` param separator.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::{
        allow_public_host, broadcast_output, play_provider_from_config, write_vod_output, Cli,
        Command, PlaybackTarget,
    };
    use bytes::Bytes;
    use clap::{CommandFactory, Parser};

    struct Chunks {
        length: u64,
        chunks: std::collections::VecDeque<Bytes>,
    }

    #[async_trait::async_trait]
    impl crate::provider::VodByteSource for Chunks {
        fn content_length(&self) -> u64 {
            self.length
        }

        async fn next(&mut self) -> Option<Bytes> {
            self.chunks.pop_front()
        }
    }

    fn chunks(length: u64, parts: &[&[u8]]) -> Chunks {
        Chunks {
            length,
            chunks: parts
                .iter()
                .map(|part| Bytes::copy_from_slice(part))
                .collect(),
        }
    }

    #[tokio::test]
    async fn vod_output_returns_unexpected_eof_when_source_is_short() {
        let mut source = chunks(3, &[b"ab"]);
        let mut output = Vec::new();

        let error = write_vod_output(&mut source, 3, &mut output)
            .await
            .expect_err("short VOD input must fail instead of succeeding with a truncated file");

        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(output, b"ab");
    }

    #[tokio::test]
    async fn vod_output_rejects_source_bytes_beyond_declared_total() {
        let mut source = chunks(2, &[b"abc"]);
        let mut output = Vec::new();

        let error = write_vod_output(&mut source, 2, &mut output)
            .await
            .expect_err("VOD output must not exceed the declared file length");

        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            output.is_empty(),
            "reject an oversized chunk before writing it"
        );
    }

    #[tokio::test]
    async fn vod_output_writes_exact_declared_bytes_and_succeeds() {
        let mut source = chunks(5, &[b"ab", b"cde"]);
        let mut output = Vec::new();

        write_vod_output(&mut source, 5, &mut output)
            .await
            .expect("complete VOD source should write successfully");

        assert_eq!(output, b"abcde");
    }

    #[test]
    fn play_provider_receives_live_playback_policy_from_runtime_config() {
        let mut config = crate::config::Config::default();
        config.prefetch_pieces = Some(17);
        config.startup_buffer = crate::config::StartupBufferConfig {
            target_ms: 12_000,
            max_bytes: 33_554_432,
            timeout_ms: 9_000,
        };
        config.live_recovery.max_active_upstreams = 7;

        let provider = play_provider_from_config(
            std::sync::Arc::new(ace_wire::identity::Identity::generate()),
            &config,
            vec![],
            ace_swarm::listen::SeedRegistry::new(),
        );

        assert_eq!(provider.prefetch_policy(), Some(17));
        assert_eq!(provider.startup_buffer_config(), config.startup_buffer);
        assert_eq!(provider.live_recovery_config(), config.live_recovery);
    }

    #[test]
    fn play_provider_receives_bep9_policy_from_config() {
        for enabled in [false, true] {
            let config = crate::config::Config {
                bep9_content_id_fallback: enabled,
                ..Default::default()
            };
            let provider = play_provider_from_config(
                std::sync::Arc::new(ace_wire::identity::Identity::generate()),
                &config,
                vec![],
                ace_swarm::listen::SeedRegistry::new(),
            );
            assert_eq!(
                crate::ace_provider::test_support::bep9_enabled(&provider),
                enabled
            );
        }
    }

    #[test]
    fn help_identifies_native_surface_and_describes_each_command() {
        let mut command = Cli::command();
        let help = command.render_long_help().to_string();
        assert!(help.contains("native CLI and /streams API are the primary interface"));
        assert!(help.contains("disable it with OUTPACE_ACE_COMPAT=0"));
        assert!(help.contains("Run the HTTP API, RTMP ingest listener"));
        assert!(help.contains("Create or resume a named broadcast"));
        assert!(help.contains("Write a live MPEG-TS stream"));

        let play = command
            .find_subcommand_mut("play")
            .expect("play subcommand")
            .render_long_help()
            .to_string();
        let play_flat = play.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(play_flat.contains(
            "acestream://<content-id> URL, key:<public-key>[/<label>] name, or HTTP(S) transport-file URL"
        ));
        assert!(play_flat.contains("authenticated catalog"));
        assert!(play_flat.contains("match the requested infohash"));
        assert!(play.contains("verified VOD"));
    }

    #[tokio::test]
    async fn play_unavailable_infohash_and_magnet_inputs_fail_closed_with_the_cid_hint() {
        use crate::provider::StreamProvider;
        let ih = "0123456789abcdef0123456789abcdef01234567";
        let provider = play_provider_from_config(
            std::sync::Arc::new(ace_wire::identity::Identity::generate()),
            &crate::config::Config::default(),
            vec![],
            ace_swarm::listen::SeedRegistry::new(),
        );
        provider.cache_infohash_failure_for_test(ih);
        for input in [
            format!("acestream:?infohash={ih}"),
            format!("magnet:?xt=urn:btih:{ih}"),
        ] {
            let target = PlaybackTarget::parse(&input).unwrap();
            let err = provider
                .open(&target.provider_id)
                .await
                .err()
                .expect("unavailable catalog metadata must fail closed");
            assert!(
                err.to_string().contains(&format!("cid:{ih}")),
                "{input}: {err}"
            );
        }
    }

    #[test]
    fn broadcast_name_rejects_unsafe_persistence_names() {
        for name in [".", "..", "../escape", "has/slash", "café"] {
            assert!(
                Cli::try_parse_from(["outpace", "broadcast", name]).is_err(),
                "accepted unsafe broadcast name {name:?}"
            );
        }
        let too_long = "a".repeat(65);
        assert!(Cli::try_parse_from(["outpace", "broadcast", &too_long]).is_err());
        assert!(Cli::try_parse_from(["outpace", "broadcast", "sports-1_test.ok"]).is_ok());
    }

    #[test]
    fn no_args_defaults_to_serve() {
        let cli = Cli::parse_cli_from(["outpace"]);

        assert!(matches!(cli.command, Command::Serve(_)));
    }

    #[test]
    fn parses_serve() {
        let cli = Cli::parse_from(["outpace", "serve"]);

        assert!(matches!(cli.command, Command::Serve(_)));
    }

    #[test]
    fn parses_healthcheck_defaults_and_flags() {
        match Cli::parse_from(["outpace", "healthcheck"]).command {
            Command::Healthcheck(args) => {
                assert_eq!(args.addr, None);
                assert_eq!(args.timeout, 3);
            }
            other => panic!("expected healthcheck, got {other:?}"),
        }
        match Cli::parse_from([
            "outpace",
            "healthcheck",
            "--addr",
            "127.0.0.1:7000",
            "--timeout",
            "5",
        ])
        .command
        {
            Command::Healthcheck(args) => {
                assert_eq!(args.addr, Some("127.0.0.1:7000".parse().unwrap()));
                assert_eq!(args.timeout, 5);
            }
            other => panic!("expected healthcheck, got {other:?}"),
        }
    }

    #[test]
    fn play_defaults_to_live_and_accepts_vod_flag() {
        let live = Cli::parse_from([
            "outpace",
            "play",
            "acestream://0123456789abcdef0123456789abcdef01234567",
        ]);
        match live.command {
            Command::Play(args) => assert!(!args.vod, "play defaults to live"),
            other => panic!("expected play command, got {other:?}"),
        }
        let vod = Cli::parse_from([
            "outpace",
            "play",
            "--vod",
            "acestream://0123456789abcdef0123456789abcdef01234567",
        ]);
        match vod.command {
            Command::Play(args) => assert!(args.vod, "--vod selects the VOD path"),
            other => panic!("expected play command, got {other:?}"),
        }
    }

    #[test]
    fn parses_broadcast_name() {
        let cli = Cli::parse_from(["outpace", "broadcast", "sports"]);

        match cli.command {
            Command::Broadcast(args) => assert_eq!(args.name, "sports"),
            other => panic!("expected broadcast command, got {other:?}"),
        }
    }

    #[test]
    fn broadcast_public_host_joins_the_host_allowlist() {
        let mut config = crate::config::Config::default();
        for host in [
            Some("stream.example:8443"),
            Some("192.0.2.1"),
            Some("not a host"),
            None,
        ] {
            allow_public_host(&mut config, host).unwrap();
        }
        assert_eq!(
            Vec::<String>::from(config.allowed_hosts.clone()),
            ["stream.example"]
        );
        let full = (0..64).map(|i| format!("h{i}.example")).collect::<Vec<_>>();
        config.allowed_hosts =
            crate::http::host_guard::AllowedHosts::parse(&full.join(",")).unwrap();
        let error = allow_public_host(&mut config, Some("new.example")).unwrap_err();
        assert!(error.contains("64 hosts"), "{error}");
    }

    #[test]
    fn parses_broadcast_public_host() {
        let cli = Cli::parse_from([
            "outpace",
            "broadcast",
            "sports",
            "--public-host",
            "stream.example",
        ]);

        match cli.command {
            Command::Broadcast(args) => {
                assert_eq!(args.name, "sports");
                assert_eq!(args.public_host.as_deref(), Some("stream.example"));
            }
            other => panic!("expected broadcast command, got {other:?}"),
        }
    }

    #[test]
    fn broadcast_output_uses_raw_and_rtmp_ingest_labels() {
        let urls = crate::runtime::BroadcastIngestUrls {
            raw: "http://stream.example:6878/broadcast/sports".to_string(),
            rtmp: "rtmp://stream.example:1935/live/sports".to_string(),
        };
        let output = broadcast_output(
            "sports",
            &urls,
            "0123456789abcdef0123456789abcdef01234567",
            "89abcdef0123456789abcdef0123456789abcdef",
            "stream.example",
            6878,
            "127.0.0.1:8621".parse().unwrap(),
            None,
        );

        assert!(output
            .contains("RAW Ingest URL: http://stream.example:6878/broadcast/sports (MPEG-TS)"));
        assert!(output.contains("RTMP Ingest URL: rtmp://stream.example:1935/live/sports"));
        assert!(output.contains("(MPEG-TS)"));
        let old_label = ["OBS", " ingest URL"].concat();
        assert!(!output.contains(&old_label));
    }

    #[test]
    fn broadcast_output_lists_a_known_catalog_link_first() {
        let urls = crate::runtime::BroadcastIngestUrls {
            raw: "http://stream.example:6878/broadcast/sports".to_string(),
            rtmp: "rtmp://stream.example:1935/live/sports".to_string(),
        };
        let content_id = "89abcdef0123456789abcdef0123456789abcdef";
        let catalog_id = "0123456789abcdef0123456789abcdef01234567";
        let without = broadcast_output(
            "sports",
            &urls,
            content_id,
            content_id,
            "stream.example",
            6878,
            "127.0.0.1:8621".parse().unwrap(),
            None,
        );
        assert!(without.contains(&format!("\nAce link: acestream://{content_id}\n")));
        assert!(!without.contains("Catalog"));
        assert!(!without.contains("Outpace-only"));

        let with = broadcast_output(
            "sports",
            &urls,
            content_id,
            content_id,
            "stream.example",
            6878,
            "127.0.0.1:8621".parse().unwrap(),
            Some(catalog_id),
        );
        let stock = format!("Ace link for stock AceStream clients: acestream://{catalog_id}\n");
        let outpace = format!("Outpace-only Ace link: acestream://{content_id}\n");
        let (stock_at, outpace_at) = (with.find(&stock).unwrap(), with.find(&outpace).unwrap());
        assert!(stock_at < outpace_at, "catalog link comes first: {with}");
        assert!(with.contains(&format!("Catalog content ID: {catalog_id}\n")));
    }

    #[test]
    fn play_accepts_key_names_in_either_spelling() {
        let key = hex::encode(ace_resolve::bundle::public_key(&[7; 32]));
        let route = format!("key:{key}~news");
        for input in [
            format!("key:{key}/news"),
            route.clone(),
            format!("acestream:?content_id=key:{key}~news"),
        ] {
            assert_eq!(PlaybackTarget::parse(&input).unwrap().provider_id, route);
        }
        assert_eq!(
            PlaybackTarget::parse(&format!("key:{key}"))
                .unwrap()
                .provider_id,
            format!("key:{key}")
        );
        assert!(PlaybackTarget::parse(&format!("key:{key}/News")).is_err());
    }

    #[test]
    fn broadcast_key_name_flags_opt_in_and_check_the_label() {
        let parse = |args: &[&str]| match Cli::try_parse_from(args).unwrap().command {
            Command::Broadcast(args) => (args.key_name, args.key_label),
            _ => unreachable!(),
        };
        assert_eq!(parse(&["outpace", "broadcast", "sports"]), (false, None));
        assert_eq!(
            parse(&["outpace", "broadcast", "sports", "--key-name"]),
            (true, None)
        );
        let mut config = crate::config::Config::default();
        crate::cli::apply_key_name_flags(&mut config, "Sports", Some("live".into())).unwrap();
        let profile = &config.broadcast_options["Sports"];
        assert!(profile.key_name);
        assert_eq!(profile.key_label.as_deref(), Some("live"));
        assert!(
            crate::cli::apply_key_name_flags(&mut config, "other", Some("Bad".into())).is_err()
        );
        assert!(
            crate::cli::apply_key_name_flags(&mut config, "other", Some("live".into())).is_err(),
            "labels are unique"
        );
        crate::cli::apply_key_name_flags(&mut config, "other", Some(String::new())).unwrap();
    }

    #[test]
    fn broadcast_register_flag_is_explicit_and_off_by_default() {
        let parse = |args: &[&str]| match Cli::parse_from(args).command {
            Command::Broadcast(args) => args.register,
            other => panic!("expected broadcast command, got {other:?}"),
        };
        assert!(!parse(&["outpace", "broadcast", "sports"]));
        assert!(parse(&["outpace", "broadcast", "sports", "--register"]));
        assert!(parse(&["outpace", "broadcast", "--register", "sports"]));
        assert!(Cli::try_parse_from(["outpace", "broadcast", "sports", "--register=no"]).is_err());
    }

    #[test]
    fn broadcast_register_help_states_publication_is_irreversible() {
        use clap::CommandFactory;
        let mut command = Cli::command();
        let help = command
            .find_subcommand_mut("broadcast")
            .unwrap()
            .render_long_help()
            .to_string();
        assert!(help.contains("--register"));
        assert!(help.contains("catalog operator"));
        assert!(help.contains("cannot be undone"));
    }

    #[test]
    fn parses_play_url() {
        let cli = Cli::parse_from([
            "outpace",
            "play",
            "acestream://0123456789abcdef0123456789abcdef01234567",
        ]);

        match cli.command {
            Command::Play(args) => {
                assert_eq!(
                    args.input,
                    "acestream://0123456789abcdef0123456789abcdef01234567"
                );
            }
            other => panic!("expected play command, got {other:?}"),
        }
    }

    #[test]
    fn parses_bare_magnet_input() {
        let t =
            PlaybackTarget::parse("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")
                .unwrap();
        assert_eq!(t.provider_id, "0123456789abcdef0123456789abcdef01234567");
    }

    #[test]
    fn parses_transport_url_input() {
        let t = PlaybackTarget::parse("acestream:?url=https://example.com/x.acelive").unwrap();
        assert_eq!(
            crate::transport_url::decode_transport_url(&t.provider_id).as_deref(),
            Some("https://example.com/x.acelive")
        );
    }

    #[test]
    fn parses_bare_transport_url_with_query_string() {
        // A literal `&` in the URL's own query works via the bare form (no acestream:? wrapper).
        let url = "https://cdn.example.com/t.acelive?token=abc&sig=xyz";
        let t = PlaybackTarget::parse(url).unwrap();
        assert_eq!(
            crate::transport_url::decode_transport_url(&t.provider_id).as_deref(),
            Some(url)
        );
    }

    #[test]
    fn acestream_url_percent_encoded_query_survives() {
        // %3F=? %3D== %26=& — the url's own query is percent-encoded so the outer `&` separator
        // does not truncate it.
        let t = PlaybackTarget::parse("acestream:?url=https://h/x%3Fa%3D1%26b%3D2").unwrap();
        assert_eq!(
            crate::transport_url::decode_transport_url(&t.provider_id).as_deref(),
            Some("https://h/x?a=1&b=2")
        );
    }

    #[test]
    fn selector_precedence_content_id_over_infohash_over_url_over_magnet() {
        let ih = "0123456789abcdef0123456789abcdef01234567";
        let cid = "89abcdef0123456789abcdef0123456789abcdef";
        // content_id wins.
        let t = PlaybackTarget::parse(&format!(
            "acestream:?content_id={cid}&infohash={ih}&url=https://e/x&magnet=magnet:?xt=urn:btih:{ih}"
        ))
        .unwrap();
        assert_eq!(t.provider_id, format!("cid:{cid}"));
        // then infohash.
        let t = PlaybackTarget::parse(&format!(
            "acestream:?infohash={ih}&url=https://e/x&magnet=magnet:?xt=urn:btih:{ih}"
        ))
        .unwrap();
        assert_eq!(t.provider_id, ih);
        // then url.
        let t = PlaybackTarget::parse(&format!(
            "acestream:?url=https://e/x.acelive&magnet=magnet:?xt=urn:btih:{ih}"
        ))
        .unwrap();
        assert_eq!(
            crate::transport_url::decode_transport_url(&t.provider_id).as_deref(),
            Some("https://e/x.acelive")
        );
    }

    #[test]
    fn ace_uri_keeps_selected_file_intent_and_rejects_duplicates() {
        let id = "0123456789abcdef0123456789abcdef01234567";
        for prefix in [
            format!("acestream://{id}?"),
            format!("acestream:?content_id={id}&"),
        ] {
            assert!(PlaybackTarget::parse(&format!("{prefix}index=0")).is_ok());
            assert!(PlaybackTarget::parse(&format!("{prefix}index=0#fragment")).is_ok());
            for query in [
                "index=1",
                "index=-1",
                "index=",
                "index=0&%69ndex=1",
                "_idx=0",
                "stream_id=0",
                "stream_id=-1",
                "direct_url=https%3A%2F%2Fexample.test%2Fmedia",
            ] {
                assert!(
                    PlaybackTarget::parse(&format!("{prefix}{query}")).is_err(),
                    "{prefix}{query}"
                );
            }
        }
        assert!(
            PlaybackTarget::parse(&format!("acestream:?content_id={id}&content_id={id}")).is_err()
        );
    }

    #[test]
    fn rejects_non_http_transport_url() {
        assert!(PlaybackTarget::parse("acestream:?url=file:///etc/passwd").is_err());
    }

    #[test]
    fn old_acestream_url_is_content_id() {
        let parsed =
            PlaybackTarget::parse("acestream://0123456789abcdef0123456789abcdef01234567").unwrap();
        assert_eq!(
            parsed.provider_id,
            "cid:0123456789abcdef0123456789abcdef01234567"
        );
    }

    #[test]
    fn query_content_id_is_content_id() {
        let parsed =
            PlaybackTarget::parse("acestream:?content_id=0123456789abcdef0123456789abcdef01234567")
                .unwrap();
        assert_eq!(
            parsed.provider_id,
            "cid:0123456789abcdef0123456789abcdef01234567"
        );
    }

    #[test]
    fn query_infohash_is_direct_infohash() {
        let parsed =
            PlaybackTarget::parse("acestream:?infohash=89abcdef0123456789abcdef0123456789abcdef")
                .unwrap();
        assert_eq!(
            parsed.provider_id,
            "89abcdef0123456789abcdef0123456789abcdef"
        );
    }

    #[test]
    fn invalid_playback_input_is_rejected() {
        assert!(PlaybackTarget::parse("acestream://nothex").is_err());
    }
}

#[cfg(test)]
mod local_alias_tests {
    use super::PlaybackTarget;
    #[test]
    fn local_alias_is_a_selector_not_a_request_path() {
        assert_eq!(
            PlaybackTarget::parse("local:fixture").unwrap().provider_id,
            "local:fixture"
        );
        for value in [
            "local:",
            "local:../fixture",
            "local:/etc/passwd",
            "local:a/b",
            "local:a?x",
        ] {
            assert!(PlaybackTarget::parse(value).is_err());
        }
    }
}

#[cfg(test)]
mod private_broadcast_tests {
    use super::*;
    #[test]
    fn private_broadcast_cli_never_widens_inbound_policy() {
        let private = crate::config::Config {
            peer_policy: ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some(
                "127.0.0.1:1234",
            ))
            .unwrap(),
            enable_inbound: false,
            ..Default::default()
        };
        assert!(matches!(
            broadcast_config(private),
            Err("private_mode_broadcast_cli_requires_inbound_peers")
        ));
        let public = crate::config::Config {
            enable_inbound: false,
            ..Default::default()
        };
        assert!(broadcast_config(public).unwrap().enable_inbound);
    }

    /// `outpace broadcast` files what it overrides under the `cli` layer, so the properties
    /// API reports the running value and its source instead of the default.
    #[tokio::test]
    async fn broadcast_overrides_are_reported_as_cli_settings() {
        use crate::props::api::{mount, Snapshot};
        use crate::props::layers::Layers;
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        let config = broadcast_config(crate::config::Config::default()).unwrap();
        let settings = super::broadcast_cli_settings(&config, false);
        assert_eq!(settings.len(), 1);

        let mut config = config;
        crate::cli::apply_key_name_flags(&mut config, "sports", Some("live".into())).unwrap();
        let mut layers = Layers::default();
        for (prop, setting) in super::broadcast_cli_settings(&config, true) {
            layers.cli.insert(prop.path, setting);
        }
        let app = mount(
            axum::Router::new(),
            Snapshot::build_with(&layers, &config, &|_| None),
        );
        let get = |uri: &'static str| {
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(Request::get(uri).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()
            }
        };
        let inbound = get("/properties/peer.inbound.enabled").await;
        assert_eq!(
            (inbound["value"].clone(), inbound["source"].clone()),
            (serde_json::json!(true), serde_json::json!("cli"))
        );
        let options = get("/properties/broadcast.options").await;
        assert_eq!(options["source"], "cli");
        assert_eq!(
            options["value"],
            serde_json::json!({"sports": {"key_name": true, "key_label": "live"}})
        );
    }
}

#[cfg(test)]
mod vod_selection_tests {
    use super::{write_selected_vod, PlaybackTarget};
    use crate::provider::{ProviderError, VodByteSource, VodContent};
    use ace_swarm::types::VodFile;
    use bytes::Bytes;
    use std::sync::Arc;

    const ID: &str = "0123456789abcdef0123456789abcdef01234567";

    struct Slice(Option<Bytes>);

    #[async_trait::async_trait]
    impl VodByteSource for Slice {
        fn content_length(&self) -> u64 {
            self.0.as_ref().map_or(0, |b| b.len() as u64)
        }
        async fn next(&mut self) -> Option<Bytes> {
            self.0.take()
        }
    }

    struct Torrent(Option<Vec<VodFile>>);

    #[async_trait::async_trait]
    impl VodContent for Torrent {
        fn content_length(&self) -> u64 {
            10
        }
        async fn open_range(
            &self,
            start: u64,
            end: u64,
        ) -> Result<Box<dyn VodByteSource>, ProviderError> {
            let data: Vec<u8> = (b'a'..=b'j').collect();
            Ok(Box::new(Slice(Some(Bytes::copy_from_slice(
                &data[start as usize..=end as usize],
            )))))
        }
        fn files(&self) -> Option<&[VodFile]> {
            self.0.as_deref()
        }
        async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
            Ok(())
        }
    }

    fn multi() -> Arc<dyn VodContent> {
        Arc::new(Torrent(Some(vec![
            VodFile {
                offset: 0,
                length: 4,
                padding: false,
            },
            VodFile {
                offset: 4,
                length: 6,
                padding: false,
            },
        ])))
    }

    #[test]
    fn vod_targets_keep_the_uri_file_index_and_live_targets_still_refuse_it() {
        for prefix in [
            format!("acestream://{ID}?"),
            format!("acestream:?content_id={ID}&"),
        ] {
            let target = PlaybackTarget::parse_vod(&format!("{prefix}index=3")).unwrap();
            assert_eq!(target.provider_id, format!("cid:{ID}"));
            assert_eq!(target.file_index, Some(3));
            assert_eq!(
                PlaybackTarget::parse_vod(&format!("{prefix}index=0"))
                    .unwrap()
                    .file_index,
                Some(0)
            );
            assert!(PlaybackTarget::parse(&format!("{prefix}index=3")).is_err());
            assert_eq!(
                PlaybackTarget::parse(&format!("{prefix}index=0"))
                    .unwrap()
                    .file_index,
                None
            );
            for query in ["index=-1", "index=", "index=0&%69ndex=1", "_idx=1"] {
                assert!(PlaybackTarget::parse_vod(&format!("{prefix}{query}")).is_err());
            }
        }
        let url = PlaybackTarget::parse_vod(
            "acestream:?url=https%3A%2F%2Fexample.invalid%2Fsynthetic.torrent&index=2",
        )
        .unwrap();
        assert_eq!(url.file_index, Some(2));
        assert_eq!(PlaybackTarget::parse_vod(ID).ok(), None);
        assert_eq!(
            PlaybackTarget::parse_vod(&format!("acestream://{ID}"))
                .unwrap()
                .file_index,
            None
        );
    }

    #[tokio::test]
    async fn multi_file_vod_output_needs_a_selector_and_writes_only_that_file() {
        let mut output = Vec::new();
        assert!(write_selected_vod(multi(), None, &mut output)
            .await
            .is_err());
        assert!(write_selected_vod(multi(), Some(2), &mut output)
            .await
            .is_err());
        assert!(output.is_empty(), "a refused selection writes nothing");
        write_selected_vod(multi(), Some(1), &mut output)
            .await
            .unwrap();
        assert_eq!(output, b"efghij");
        let mut single = Vec::new();
        write_selected_vod(Arc::new(Torrent(None)), None, &mut single)
            .await
            .unwrap();
        assert_eq!(single, b"abcdefghij");
    }
}
