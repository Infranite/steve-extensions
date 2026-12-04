//! Unified run contract for `steve-plugin-openlark` (`kind: "provider"`, `protocol: 2`).
//!
//! Supports:
//! - Managed Unix Domain Socket (`STEVE_PLUGIN_SOCK` / `--unix-sock`) speaking `channel.v2`
//!   NDJSON + `SMV2` binary media, with secrets delivered over `stdin` (`StartupBootstrap`) or via
//!   `STEVE_PLUGIN_CONFIG` (including non-seekable fd paths like `/dev/fd/3`).
//! - Loopback WebSocket + HTTP `/v2/media` (`STEVE_PLUGIN_LISTEN` / `--listen` with bearer token
//!   file or flag) for standalone / CLI conformance testing.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Parser;
use serde_json::Value;
use steve_channel_api::{CHANNEL_PROTOCOL_VERSION, CapabilityKey, StartupBootstrap};
use steve_channel_wire::is_valid_bearer_token;
use url::Url;
use zeroize::Zeroizing;

/// Maximum accepted length of a gateway credential token in bytes.
const MAX_GATEWAY_TOKEN_BYTES: usize = 4096;

/// Environment variable injected by Steve Hub when a bundled companion daemon is configured
/// (Steve #813 companion contract: `http://127.0.0.1:<port>` or `unix://<path>`).
pub const COMPANION_ENDPOINT_ENV: &str = "STEVE_PLUGIN_COMPANION_ENDPOINT";

/// Environment variable injected by Steve Hub carrying a read-only pipe path (`/dev/fd/5`) with
/// the internal bearer token shared between the bundled companion daemon and this plugin.
pub const COMPANION_TOKEN_FILE_ENV: &str = "STEVE_PLUGIN_COMPANION_TOKEN_FILE";

#[derive(Parser, Debug, Clone)]
#[command(
    name = "steve-plugin-openlark",
    version = crate::PLUGIN_VERSION,
    about = "Steve unified provider plugin: Feishu / Lark (IM channel.v2, Calendar calendar.v1, and workspace ops)"
)]
pub struct Args {
    /// Unix Domain Socket path to serve `channel.v2` (NDJSON + SMV2 media) on.
    #[arg(long, env = "STEVE_PLUGIN_SOCK")]
    pub unix_sock: Option<PathBuf>,
    /// Loopback TCP address (`127.0.0.1:<port>`) to serve `channel.v2` WebSocket + `/v2/media`.
    #[arg(long, env = "STEVE_PLUGIN_LISTEN")]
    pub listen: Option<String>,
    /// File holding the bearer token required when serving over WebSocket (`--listen`).
    #[arg(long, env = "STEVE_PLUGIN_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,
    /// JSON file (or pipe such as `/dev/fd/3`) containing `gateway_url` and `gateway_token`.
    #[arg(long, env = "STEVE_PLUGIN_CONFIG")]
    pub config: Option<PathBuf>,
    /// Directory where the plugin persists durable state (idempotency ledger and account cache).
    #[arg(long, env = "STEVE_PLUGIN_DATA")]
    pub data: Option<PathBuf>,
    /// Read a `channel.v2` `StartupBootstrap` JSON line from stdin (secrets stay in memory only).
    #[arg(long, env = "STEVE_PLUGIN_BOOTSTRAP_STDIN", value_parser = clap::builder::FalseyValueParser::new())]
    pub bootstrap_stdin: bool,
    /// Exit as soon as standard input reaches EOF (Hub process watchdog).
    #[arg(long, env = "STEVE_PLUGIN_SUPERVISED", value_parser = clap::builder::FalseyValueParser::new())]
    pub supervised: bool,
    /// Hub-injected bundled companion daemon endpoint (`http://127.0.0.1:<port>`) used when
    /// `gateway_url` is omitted or blank (Steve #813 companion contract).
    #[arg(long, env = "STEVE_PLUGIN_COMPANION_ENDPOINT")]
    pub companion_endpoint: Option<String>,
    /// Hub-injected read-only pipe/file (`/dev/fd/5`) carrying the internal companion bearer token
    /// used as fallback when both `gateway_url` and `gateway_token` are omitted.
    #[arg(long, env = "STEVE_PLUGIN_COMPANION_TOKEN_FILE")]
    pub companion_token_file: Option<PathBuf>,
}

/// Which transport endpoint the plugin binds to serve Steve Hub.
#[derive(Clone)]
pub enum BindTarget {
    #[cfg(unix)]
    Unix(PathBuf),
    Ws {
        addr: SocketAddr,
        token: Zeroizing<String>,
    },
}

impl fmt::Debug for BindTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(unix)]
            Self::Unix(p) => f.debug_tuple("Unix").field(p).finish(),
            Self::Ws { addr, .. } => f.debug_struct("Ws").field("addr", addr).field("token", &"[REDACTED]").finish(),
        }
    }
}

/// Why the plugin cannot start. No error variant carries secret contents.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("specify exactly one of --unix-sock (STEVE_PLUGIN_SOCK) or --listen (STEVE_PLUGIN_LISTEN)")]
    BindTargetMissing,
    #[error("--listen requires --token-file (STEVE_PLUGIN_TOKEN_FILE)")]
    TokenFileMissing,
    #[error("missing --config (STEVE_PLUGIN_CONFIG) or --bootstrap-stdin")]
    ConfigMissing,
    #[error("missing --data (STEVE_PLUGIN_DATA)")]
    DataMissing,
    #[error("the listen address {0:?} is not an address like 127.0.0.1:7801")]
    ListenSyntax(String),
    #[error("the listen address {0} is not a loopback address; the plugin serves without TLS")]
    ListenNotLoopback(SocketAddr),
    #[error("cannot read {what} {path}: {source}")]
    Read { what: &'static str, path: PathBuf, source: std::io::Error },
    #[error("invalid StartupBootstrap frame on stdin: {0}")]
    Bootstrap(&'static str),
    #[error("the token file {0} must hold 16 to 4096 printable ASCII characters with no space")]
    Token(PathBuf),
    #[error("the config file {0} is not a JSON object of string values")]
    ConfigShape(PathBuf),
    #[error("the config source has no usable {key}")]
    ConfigKey { key: &'static str },
    #[error("missing gateway_url and STEVE_PLUGIN_COMPANION_ENDPOINT is not set")]
    GatewayEndpointMissing,
    #[error("gateway_url is not usable: {0}")]
    GatewayUrl(&'static str),
    #[error("cannot use the data directory {path}: {source}")]
    Data { path: PathBuf, source: std::io::Error },
}

/// Bounded sub-timeout for best-effort reaction hydration (`reactions.list` / `messages.get`),
/// kept well below the Hub's 15 s history budget so a slow gateway degrades without failing the page.
pub const DEFAULT_REACTION_HYDRATE_TIMEOUT: Duration = Duration::from_secs(4);

/// Cooldown after a failed or timed-out fallback `reactions.list` / `messages.get` query before retrying.
pub const DEFAULT_FALLBACK_REACTION_COOLDOWN: Duration = Duration::from_secs(10);

/// Sliding rate-limit window for fallback `reactions.list` / `messages.get` background retries.
pub const DEFAULT_FALLBACK_REACTION_WINDOW: Duration = Duration::from_secs(10);

/// Timeouts and intervals for gateway communication. Tests shorten these for fast execution.
#[derive(Debug, Clone)]
pub struct Timing {
    /// How often the gateway's session and push state are checked.
    pub health_tick: Duration,
    /// The longest wait for one gateway RPC answer.
    pub call_timeout: Duration,
    /// Bounded sub-timeout for best-effort history/fallback reaction hydration.
    pub reaction_hydrate_timeout: Duration,
    /// Cooldown applied after a fallback `reactions.list` / `messages.get` failure or timeout.
    pub fallback_reaction_cooldown: Duration,
    /// Sliding rate-limit window for fallback `reactions.list` / `messages.get` background queries.
    pub fallback_reaction_window: Duration,
    /// Reconnect backoff towards the gateway, first and longest wait.
    pub reconnect_min: Duration,
    pub reconnect_max: Duration,
    /// How long `hello` waits for the gateway when identity is not yet known.
    pub hello_wait: Duration,
    /// A gateway silent for this long is treated as gone (it pings every 20 s).
    pub gateway_idle: Duration,
    /// Negative-cache retry window when a non-DM gateway chat temporarily lacks an `oc_` ID.
    pub oc_miss_retry: Duration,
    /// Shared wall-clock budget per realtime feeder event for space and sender-name resolution.
    pub realtime_enrich_budget: Duration,
    /// In-memory negative-cache TTL after an unresolvable or timed-out sender-name lookup.
    pub sender_miss_ttl: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            health_tick: Duration::from_secs(15),
            call_timeout: Duration::from_secs(30),
            reaction_hydrate_timeout: DEFAULT_REACTION_HYDRATE_TIMEOUT,
            fallback_reaction_cooldown: DEFAULT_FALLBACK_REACTION_COOLDOWN,
            fallback_reaction_window: DEFAULT_FALLBACK_REACTION_WINDOW,
            reconnect_min: Duration::from_secs(1),
            reconnect_max: Duration::from_secs(30),
            hello_wait: Duration::from_secs(5),
            gateway_idle: Duration::from_secs(70),
            oc_miss_retry: crate::chat_map::OC_MISS_RETRY_TTL,
            realtime_enrich_budget: DEFAULT_REALTIME_ENRICH_BUDGET,
            sender_miss_ttl: DEFAULT_SENDER_MISS_TTL,
        }
    }
}

/// Default wall-clock budget shared by space and sender-name resolution on the realtime feeder path.
/// Keeps a slow/hanging gateway RPC from causing head-of-line stalls across subsequent events.
pub const DEFAULT_REALTIME_ENRICH_BUDGET: Duration = Duration::from_secs(2);

/// Default in-memory negative-cache TTL for unresolvable or timed-out senders.
pub const DEFAULT_SENDER_MISS_TTL: Duration = crate::name_book::DEFAULT_SENDER_MISS_TTL;

/// Gateway endpoints derived from `gateway_url`: agent WebSocket, HTTP media download base, and HTTP upload route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoints {
    pub agent: Url,
    pub media: Url,
    pub uploads: Url,
}

/// Runtime settings for the unified `openlark` provider.
#[derive(Clone)]
pub struct Settings {
    pub gateway: Endpoints,
    pub gateway_token: Zeroizing<String>,
    pub data: PathBuf,
    pub timing: Timing,
    /// Optional initial capability allowlist supplied via `StartupBootstrap`.
    pub enabled_capabilities: Option<Vec<CapabilityKey>>,
}

impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settings")
            .field("gateway", &self.gateway)
            .field("gateway_token", &"[REDACTED]")
            .field("data", &self.data)
            .field("timing", &self.timing)
            .field("enabled_capabilities", &self.enabled_capabilities)
            .finish()
    }
}

impl Settings {
    /// Loads settings from `StartupBootstrap` JSON line (preferred Hub-managed path).
    pub fn from_bootstrap(bootstrap: StartupBootstrap) -> Result<(BindTarget, Settings), ConfigError> {
        Self::from_bootstrap_with_companion(bootstrap, None, None)
    }

    /// Loads settings from `StartupBootstrap`, falling back to Hub-injected companion endpoint
    /// (`STEVE_PLUGIN_COMPANION_ENDPOINT`) when `gateway_url` is omitted or blank.
    pub fn from_bootstrap_with_companion(
        bootstrap: StartupBootstrap,
        companion_endpoint: Option<&str>,
        companion_token_file: Option<&Path>,
    ) -> Result<(BindTarget, Settings), ConfigError> {
        if bootstrap.protocol_version != CHANNEL_PROTOCOL_VERSION {
            return Err(ConfigError::Bootstrap("unsupported protocol_version (expected 2)"));
        }
        if bootstrap.socket_path.trim().is_empty() {
            return Err(ConfigError::Bootstrap("empty socket_path"));
        }
        if bootstrap.data_dir.trim().is_empty() {
            return Err(ConfigError::Bootstrap("empty data_dir"));
        }
        let explicit_url = bootstrap.config.get("gateway_url").map(String::as_str);
        let explicit_token = bootstrap
            .secrets
            .get("gateway_token")
            .or_else(|| bootstrap.config.get("gateway_token"))
            .map(String::as_str);
        let (gateway, gateway_token) =
            resolve_gateway(explicit_url, explicit_token, companion_endpoint, companion_token_file)?;
        let data = PathBuf::from(bootstrap.data_dir.trim());
        prepare_data(&data)?;
        let enabled =
            if bootstrap.enabled_capabilities.is_empty() { None } else { Some(bootstrap.enabled_capabilities) };
        #[cfg(unix)]
        let target = BindTarget::Unix(PathBuf::from(bootstrap.socket_path.trim()));
        #[cfg(not(unix))]
        return Err(ConfigError::Bootstrap("unix socket transport requires unix"));
        Ok((
            target,
            Settings { gateway, gateway_token, data, timing: Timing::default(), enabled_capabilities: enabled },
        ))
    }

    /// Loads settings from CLI arguments / environment variables + config file (including pipes).
    pub fn load_from_args(args: &Args) -> Result<(BindTarget, Settings), ConfigError> {
        let target = match (&args.unix_sock, &args.listen) {
            #[cfg(unix)]
            (Some(sock), None) => BindTarget::Unix(sock.clone()),
            (None, Some(listen)) => {
                let addr = listen_addr(listen)?;
                let token_path = args.token_file.as_ref().ok_or(ConfigError::TokenFileMissing)?;
                let token = read_token(token_path)?;
                BindTarget::Ws { addr, token }
            }
            _ => return Err(ConfigError::BindTargetMissing),
        };
        let companion_endpoint = args.companion_endpoint.as_deref();
        let companion_token_file = args.companion_token_file.as_deref().filter(|p| !p.as_os_str().is_empty());
        let (gateway, gateway_token) = if let Some(cfg_path) = args.config.as_ref() {
            read_gateway_with_companion(cfg_path, companion_endpoint, companion_token_file)?
        } else if companion_endpoint.is_some_and(|s| !s.trim().is_empty()) {
            resolve_gateway(None, None, companion_endpoint, companion_token_file)?
        } else {
            return Err(ConfigError::ConfigMissing);
        };
        let data = args.data.clone().ok_or(ConfigError::DataMissing)?;
        prepare_data(&data)?;
        Ok((target, Settings { gateway, gateway_token, data, timing: Timing::default(), enabled_capabilities: None }))
    }
}

/// Validates a literal loopback IP and port for unencrypted local WebSocket serving.
pub fn listen_addr(s: &str) -> Result<SocketAddr, ConfigError> {
    let addr: SocketAddr = s.trim().parse().map_err(|_| ConfigError::ListenSyntax(s.to_string()))?;
    if !addr.ip().is_loopback() {
        return Err(ConfigError::ListenNotLoopback(addr));
    }
    Ok(addr)
}

/// Validates a bearer token using `steve-channel-wire`'s shared rule (16–4096 printable ASCII).
pub fn token_ok(t: &str) -> bool {
    is_valid_bearer_token(t)
}

fn validate_gateway_token(token: &str) -> Result<(), ConfigError> {
    if token.is_empty() || token.len() > MAX_GATEWAY_TOKEN_BYTES || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(ConfigError::ConfigKey { key: "gateway_token" });
    }
    Ok(())
}

pub fn read_token(path: &Path) -> Result<Zeroizing<String>, ConfigError> {
    let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        what: "the token file",
        path: path.to_path_buf(),
        source,
    })?;
    let token = raw.trim();
    if !token_ok(token) {
        return Err(ConfigError::Token(path.to_path_buf()));
    }
    Ok(Zeroizing::new(token.to_string()))
}

/// Reads a flat JSON config object (`gateway_url`, `gateway_token`) from a file or fd pipe.
pub fn read_gateway(path: &Path) -> Result<(Endpoints, Zeroizing<String>), ConfigError> {
    read_gateway_with_companion(path, None, None)
}

/// Reads a flat JSON config object from a file or fd pipe, falling back to Hub-injected companion
/// endpoint (`STEVE_PLUGIN_COMPANION_ENDPOINT`) when `gateway_url` is omitted or blank, and to
/// `STEVE_PLUGIN_COMPANION_TOKEN_FILE` only when using the companion endpoint with no explicit
/// `gateway_token`.
pub fn read_gateway_with_companion(
    path: &Path,
    companion_endpoint: Option<&str>,
    companion_token_file: Option<&Path>,
) -> Result<(Endpoints, Zeroizing<String>), ConfigError> {
    let raw = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        what: "the config file",
        path: path.to_path_buf(),
        source,
    })?;
    let map: HashMap<String, Value> =
        serde_json::from_str(&raw).map_err(|_| ConfigError::ConfigShape(path.to_path_buf()))?;
    let opt_str = |key: &'static str| -> Result<Option<&str>, ConfigError> {
        match map.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.as_str())),
            Some(_) => Err(ConfigError::ConfigKey { key }),
        }
    };
    let explicit_url = opt_str("gateway_url")?;
    let explicit_token = opt_str("gateway_token")?;
    resolve_gateway(explicit_url, explicit_token, companion_endpoint, companion_token_file)
}

fn resolve_gateway(
    explicit_url: Option<&str>,
    explicit_token: Option<&str>,
    companion_endpoint: Option<&str>,
    companion_token_file: Option<&Path>,
) -> Result<(Endpoints, Zeroizing<String>), ConfigError> {
    let explicit_url = explicit_url.map(str::trim).filter(|s| !s.is_empty());
    let (gateway, used_companion) = if let Some(url) = explicit_url {
        (endpoints(url)?, false)
    } else if let Some(ep) = companion_endpoint.map(str::trim).filter(|s| !s.is_empty()) {
        (companion_endpoints(ep)?, true)
    } else {
        return Err(ConfigError::GatewayEndpointMissing);
    };

    let explicit_token = explicit_token.map(str::trim).filter(|s| !s.is_empty());
    let token = if let Some(tok) = explicit_token {
        validate_gateway_token(tok)?;
        Zeroizing::new(tok.to_string())
    } else if used_companion && let Some(path) = companion_token_file.filter(|p| !p.as_os_str().is_empty()) {
        read_companion_token(path)?
    } else {
        return Err(ConfigError::ConfigKey { key: "gateway_token" });
    };

    Ok((gateway, token))
}

fn read_companion_token(path: &Path) -> Result<Zeroizing<String>, ConfigError> {
    use std::io::Read;
    let file = std::fs::File::open(path).map_err(|source| ConfigError::Read {
        what: "the companion token file",
        path: path.to_path_buf(),
        source,
    })?;
    let mut raw = String::new();
    let max_read = (MAX_GATEWAY_TOKEN_BYTES + 64) as u64;
    file.take(max_read).read_to_string(&mut raw).map_err(|source| ConfigError::Read {
        what: "the companion token file",
        path: path.to_path_buf(),
        source,
    })?;
    let token = raw.trim();
    validate_gateway_token(token)?;
    Ok(Zeroizing::new(token.to_string()))
}

fn is_loopback_host(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn companion_endpoints(raw: &str) -> Result<Endpoints, ConfigError> {
    let url = Url::parse(raw).map_err(|_| ConfigError::GatewayUrl("STEVE_PLUGIN_COMPANION_ENDPOINT is not a URL"))?;
    if url.scheme() == "unix" {
        return Err(ConfigError::GatewayUrl(
            "unix:// companion endpoints are not supported; configure an HTTP loopback companion endpoint",
        ));
    }
    let ep = endpoints(raw)?;
    if !is_loopback_host(&ep.agent) {
        return Err(ConfigError::GatewayUrl("STEVE_PLUGIN_COMPANION_ENDPOINT must be a loopback address"));
    }
    Ok(ep)
}

/// Derives the gateway's agent WebSocket URL and HTTP media base URL.
///
/// `ws://` and `http://` are accepted only for loopback / `localhost` so credentials never cross
/// the network in cleartext; `wss://` and `https://` are allowed for any host.
pub fn endpoints(raw: &str) -> Result<Endpoints, ConfigError> {
    let url = Url::parse(raw).map_err(|_| ConfigError::GatewayUrl("it is not a URL"))?;
    let secure = match url.scheme() {
        "ws" | "http" => false,
        "wss" | "https" => true,
        _ => return Err(ConfigError::GatewayUrl("the scheme must be ws, wss, http or https")),
    };
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ConfigError::GatewayUrl("it must not carry a user or password"));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(ConfigError::GatewayUrl("it must not carry a query or fragment"));
    }
    let local = match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        None => return Err(ConfigError::GatewayUrl("it has no host")),
    };
    if !secure && !local {
        return Err(ConfigError::GatewayUrl("without TLS only a gateway on this machine is accepted"));
    }
    let path = url.path().trim_end_matches('/');
    let prefix = path.strip_suffix("/v0/agent").unwrap_or(path).to_string();
    let mut agent = url.clone();
    let mut media = url.clone();
    let mut uploads = url;
    let schemes = if secure { ("wss", "https") } else { ("ws", "http") };
    agent.set_scheme(schemes.0).map_err(|()| ConfigError::GatewayUrl("it is not a URL"))?;
    media.set_scheme(schemes.1).map_err(|()| ConfigError::GatewayUrl("it is not a URL"))?;
    uploads.set_scheme(schemes.1).map_err(|()| ConfigError::GatewayUrl("it is not a URL"))?;
    agent.set_path(&format!("{prefix}/v0/agent"));
    media.set_path(&format!("{prefix}/v0/media/"));
    uploads.set_path(&format!("{prefix}/v0/uploads"));
    Ok(Endpoints { agent, media, uploads })
}

/// Ensures the data directory exists and is writable.
pub fn prepare_data(dir: &Path) -> Result<(), ConfigError> {
    let fail = |source| ConfigError::Data { path: dir.to_path_buf(), source };
    std::fs::create_dir_all(dir).map_err(fail)?;
    let probe = dir.join(".write-check");
    std::fs::write(&probe, b"").map_err(fail)?;
    std::fs::remove_file(&probe).map_err(fail)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn only_a_loopback_address_is_served() {
        assert!(listen_addr("127.0.0.1:7801").is_ok());
        assert!(listen_addr("[::1]:7801").is_ok());
        assert!(matches!(listen_addr("0.0.0.0:7801"), Err(ConfigError::ListenNotLoopback(_))));
        assert!(matches!(listen_addr("192.0.2.7:7801"), Err(ConfigError::ListenNotLoopback(_))));
        assert!(matches!(listen_addr("localhost:7801"), Err(ConfigError::ListenSyntax(_))));
        assert!(matches!(listen_addr("7801"), Err(ConfigError::ListenSyntax(_))));
    }

    #[test]
    fn tokens_are_printable_and_long_enough() {
        assert!(token_ok("0123456789abcdef"));
        assert!(!token_ok("short"));
        assert!(!token_ok("0123456789 abcdef"));
        assert!(!token_ok("0123456789abcdé"));
    }

    #[test]
    fn the_gateway_address_becomes_both_routes() {
        let e = endpoints("ws://127.0.0.1:7788").unwrap();
        assert_eq!(e.agent.as_str(), "ws://127.0.0.1:7788/v0/agent");
        assert_eq!(e.media.as_str(), "http://127.0.0.1:7788/v0/media/");
        assert_eq!(e.uploads.as_str(), "http://127.0.0.1:7788/v0/uploads");
        let e = endpoints("https://gateway.example.com/lark/v0/agent").unwrap();
        assert_eq!(e.agent.as_str(), "wss://gateway.example.com/lark/v0/agent");
        assert_eq!(e.media.as_str(), "https://gateway.example.com/lark/v0/media/");
        assert_eq!(e.uploads.as_str(), "https://gateway.example.com/lark/v0/uploads");
        assert_eq!(endpoints("http://localhost:1/").unwrap().agent.as_str(), "ws://localhost:1/v0/agent");
    }

    #[test]
    fn a_plain_gateway_address_must_be_local() {
        assert!(endpoints("ws://gateway.example.com:7788").is_err());
        assert!(endpoints("ws://192.0.2.7:7788").is_err());
        assert!(endpoints("wss://user:pw@gateway.example.com").is_err());
        assert!(endpoints("wss://gateway.example.com/?token=x").is_err());
        assert!(endpoints("ftp://127.0.0.1").is_err());
    }

    #[test]
    fn the_config_is_a_flat_object_of_strings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(&path, r#"{"gateway_url":"ws://127.0.0.1:9","gateway_token":"olk_example","other":"x"}"#)
            .unwrap();
        let (e, t) = read_gateway(&path).unwrap();
        assert_eq!(e.agent.as_str(), "ws://127.0.0.1:9/v0/agent");
        assert_eq!(t.as_str(), "olk_example");
        std::fs::write(&path, r#"{"gateway_url":"ws://127.0.0.1:9"}"#).unwrap();
        assert!(matches!(read_gateway(&path), Err(ConfigError::ConfigKey { key: "gateway_token" })));
        std::fs::write(&path, r#"{"gateway_url":7,"gateway_token":"x"}"#).unwrap();
        assert!(matches!(read_gateway(&path), Err(ConfigError::ConfigKey { key: "gateway_url" })));
        std::fs::write(&path, "[]").unwrap();
        assert!(matches!(read_gateway(&path), Err(ConfigError::ConfigShape(_))));
    }

    #[test]
    fn startup_bootstrap_keeps_secrets_in_memory_and_validates_v2() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = BTreeMap::new();
        config.insert("gateway_url".to_string(), "ws://127.0.0.1:7788".to_string());
        let mut secrets = BTreeMap::new();
        secrets.insert("gateway_token".to_string(), "olk_secret_123456".to_string());
        let bootstrap = StartupBootstrap {
            protocol_version: CHANNEL_PROTOCOL_VERSION,
            socket_path: dir.path().join("plugin.sock").display().to_string(),
            data_dir: dir.path().display().to_string(),
            config,
            secrets,
            enabled_capabilities: vec![CapabilityKey::History, CapabilityKey::Reactions],
        };
        let (target, settings) = Settings::from_bootstrap(bootstrap.clone()).unwrap();
        assert!(matches!(target, BindTarget::Unix(_)));
        assert_eq!(settings.gateway_token.as_str(), "olk_secret_123456");
        assert!(!format!("{settings:?}").contains("olk_secret_123456"));
        assert_eq!(settings.enabled_capabilities, Some(vec![CapabilityKey::History, CapabilityKey::Reactions]));

        let mut bad_v = bootstrap;
        bad_v.protocol_version = 1;
        assert!(matches!(Settings::from_bootstrap(bad_v), Err(ConfigError::Bootstrap(_))));
    }

    #[test]
    fn companion_endpoint_fallback_precedence_and_fail_closed_rules() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("config.json");
        let comp_tok = dir.path().join("companion.token");
        std::fs::write(&comp_tok, "olk_companion_internal_token_123456\n").unwrap();

        // 1. Omitted or blank `gateway_url` falls back to `STEVE_PLUGIN_COMPANION_ENDPOINT` with explicit `gateway_token`.
        std::fs::write(&cfg, r#"{"gateway_token":"olk_user_tok"}"#).unwrap();
        let (ep, tok) = read_gateway_with_companion(&cfg, Some("http://127.0.0.1:18765"), Some(&comp_tok)).unwrap();
        assert_eq!(ep.agent.as_str(), "ws://127.0.0.1:18765/v0/agent");
        assert_eq!(ep.media.as_str(), "http://127.0.0.1:18765/v0/media/");
        assert_eq!(ep.uploads.as_str(), "http://127.0.0.1:18765/v0/uploads");
        assert_eq!(tok.as_str(), "olk_user_tok", "explicit gateway_token must take precedence");

        std::fs::write(&cfg, r#"{"gateway_url":"   ","gateway_token":"olk_user_tok"}"#).unwrap();
        let (ep, tok) = read_gateway_with_companion(&cfg, Some("http://127.0.0.1:18766"), None).unwrap();
        assert_eq!(ep.agent.as_str(), "ws://127.0.0.1:18766/v0/agent");
        assert_eq!(tok.as_str(), "olk_user_tok");

        // 2. Empty config `{}` falls back to companion endpoint + companion token file.
        std::fs::write(&cfg, "{}").unwrap();
        let (ep, tok) = read_gateway_with_companion(&cfg, Some("http://127.0.0.1:18767"), Some(&comp_tok)).unwrap();
        assert_eq!(ep.agent.as_str(), "ws://127.0.0.1:18767/v0/agent");
        assert_eq!(tok.as_str(), "olk_companion_internal_token_123456");

        // 3. Explicit `gateway_url` ALWAYS overrides `STEVE_PLUGIN_COMPANION_ENDPOINT`.
        std::fs::write(&cfg, r#"{"gateway_url":"https://gw.example.test","gateway_token":"olk_ext_tok"}"#).unwrap();
        let (ep, tok) = read_gateway_with_companion(&cfg, Some("http://127.0.0.1:18765"), Some(&comp_tok)).unwrap();
        assert_eq!(ep.agent.as_str(), "wss://gw.example.test/v0/agent");
        assert_eq!(tok.as_str(), "olk_ext_tok");

        // 4. Security invariant: explicit `gateway_url` MUST NEVER fall back to `STEVE_PLUGIN_COMPANION_TOKEN_FILE`.
        std::fs::write(&cfg, r#"{"gateway_url":"https://gw.example.test"}"#).unwrap();
        assert!(matches!(
            read_gateway_with_companion(&cfg, Some("http://127.0.0.1:18765"), Some(&comp_tok)),
            Err(ConfigError::ConfigKey { key: "gateway_token" })
        ));

        // 5. Missing BOTH `gateway_url` and `STEVE_PLUGIN_COMPANION_ENDPOINT` fails closed explicitly.
        std::fs::write(&cfg, r#"{"gateway_token":"olk_user_tok"}"#).unwrap();
        let err = read_gateway_with_companion(&cfg, None, None).unwrap_err();
        assert!(matches!(err, ConfigError::GatewayEndpointMissing));
        assert!(err.to_string().contains(COMPANION_ENDPOINT_ENV));
        assert!(matches!(
            read_gateway_with_companion(&cfg, Some("   "), None),
            Err(ConfigError::GatewayEndpointMissing)
        ));

        // 6. Malformed `gateway_url` type in JSON is rejected instead of silently falling back.
        std::fs::write(&cfg, r#"{"gateway_url":123,"gateway_token":"olk_user_tok"}"#).unwrap();
        assert!(matches!(
            read_gateway_with_companion(&cfg, Some("http://127.0.0.1:18765"), None),
            Err(ConfigError::ConfigKey { key: "gateway_url" })
        ));

        // 7. `unix://` and non-loopback `STEVE_PLUGIN_COMPANION_ENDPOINT` are rejected explicitly.
        std::fs::write(&cfg, r#"{"gateway_token":"olk_user_tok"}"#).unwrap();
        assert!(matches!(
            read_gateway_with_companion(&cfg, Some("unix:///tmp/companion.sock"), None),
            Err(ConfigError::GatewayUrl(_))
        ));
        assert!(matches!(
            read_gateway_with_companion(&cfg, Some("https://remote.example.test"), None),
            Err(ConfigError::GatewayUrl(_))
        ));

        // 8. `StartupBootstrap` also supports companion fallback when `gateway_url` is omitted.
        let mut secrets = BTreeMap::new();
        secrets.insert("gateway_token".to_string(), "olk_boot_tok".to_string());
        let bootstrap = StartupBootstrap {
            protocol_version: CHANNEL_PROTOCOL_VERSION,
            socket_path: dir.path().join("boot.sock").display().to_string(),
            data_dir: dir.path().join("boot-data").display().to_string(),
            config: BTreeMap::new(),
            secrets,
            enabled_capabilities: Vec::new(),
        };
        let (_, settings) =
            Settings::from_bootstrap_with_companion(bootstrap.clone(), Some("http://127.0.0.1:18768"), None).unwrap();
        assert_eq!(settings.gateway.agent.as_str(), "ws://127.0.0.1:18768/v0/agent");
        assert_eq!(settings.gateway_token.as_str(), "olk_boot_tok");
        assert!(matches!(
            Settings::from_bootstrap_with_companion(bootstrap, None, None),
            Err(ConfigError::GatewayEndpointMissing)
        ));
    }
}
