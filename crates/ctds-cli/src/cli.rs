//! Command-line interface definitions (`clap` derive) for the single-binary `ctds` node.

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};

/// Default private runtime configuration path relative to workspace / working root.
pub const DEFAULT_CONFIG_REL_PATH: &str = "var/ctds-c01/config.json";

/// CTDS / StarMap — Community Trusted Data Space single-binary node & operator CLI.
#[derive(Debug, Parser)]
#[command(
    name = "ctds",
    version,
    about = "CTDS (StarMap) local-first environmental & bed microenvironment trusted node"
)]
pub struct Cli {
    /// Path to private `0600` JSON configuration file (default: `var/ctds-c01/config.json`).
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,

    /// Optional SQLite database path override.
    #[arg(long, global = true)]
    pub db_path: Option<PathBuf>,

    /// Enable verbose debug-level structured tracing (redacts all secrets).
    #[arg(short, long, global = true)]
    pub verbose: bool,

    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Commands,
}

/// Top-level operator and runtime subcommands.
#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Run northbound HTTP cockpit server and multi-source supervisor (aliases: `run`).
    #[command(visible_alias = "run")]
    Serve(ServeArgs),

    /// Execute one bounded read-only collection round (aliases: `collect-once`).
    #[command(visible_alias = "collect-once")]
    Collect(CollectArgs),

    /// Write a `0600` `SYNTHETIC` + `READY` template to `--config` if absent (never overwrites).
    InitConfig,

    /// Validate, normalize, and re-save `--config` atomically with `0600` permissions.
    MigrateConfig,

    /// Explicitly discover an AirGradient sensor on local LAN, update `config.json`, and collect once.
    AutoBind,

    /// Bind AirGradient ONE 8PSL local read-only MQTT mode (`listen` or `subscribe`).
    BindMqtt(BindMqttArgs),

    /// Configure or check AirGradient Cloud Public API v1 historical backfill (aliases: `bind-airgradient-cloud`).
    #[command(visible_alias = "bind-airgradient-cloud")]
    BindCloud(BindCloudArgs),

    /// Execute one resumable AirGradient Cloud historical backfill & gap-heal pass.
    SyncCloudHistory(SyncCloudArgs),

    /// Configure or check non-biometric bed microenvironment connector (`READY`, `SYNTHETIC`, or `LIVE`).
    BindEightSleep(BindEightSleepArgs),

    /// Print read-only ledger table counts, latest local attempt outcome, and cloud backfill state.
    Status,

    /// Manage detached background daemon lifecycle (`start`, `stop`, `restart`, `status`).
    Service(ServiceArgs),

    /// Cryptographically verify the append-only `evidence_chain` SHA-256 links (and optional Ed25519 signatures).
    VerifyLedger(VerifyLedgerArgs),

    /// Run full self-verification sandbox and prove `var/ctds-c01/ctds_c01.sqlite3` zero-byte invariance.
    SelfTest,

    /// Run redacted local connectivity & TLS diagnostics (`lan` or `eight-sleep`).
    Diag(DiagArgs),
}

/// Arguments for `ctds serve` / `ctds run`.
#[derive(Debug, Clone, Args)]
pub struct ServeArgs {
    /// Override HTTP bind host (default `127.0.0.1`, or `0.0.0.0` when `--lan` is active).
    #[arg(long)]
    pub host: Option<String>,

    /// Override HTTP bind port (defaults to `listen_port` in `config.json`).
    #[arg(long)]
    pub port: Option<u16>,

    /// Enable read-only LAN viewing on private network IPs (`/admin` writes remain loopback-only).
    #[arg(long, visible_alias = "share-lan")]
    pub lan: bool,

    /// Serve existing database read-only without running background collection loops.
    #[arg(long)]
    pub serve_only: bool,

    /// Optional runtime static UI directory override (`preview.html`, `preview.css`, `preview.js`, `admin.html`, `admin.js`).
    #[arg(long)]
    pub static_dir: Option<PathBuf>,

    /// Optional hex-encoded 32-byte Ed25519 signing seed (or set `CTDS_ED25519_SEED_HEX`) for signing new ledger entries.
    #[arg(long)]
    pub signing_key_file: Option<PathBuf>,
}

/// Arguments for `ctds collect`.
#[derive(Debug, Clone, Args)]
pub struct CollectArgs {
    /// Run a single collection pass and exit (`true` by default for `collect` / `collect-once`).
    #[arg(long, default_value_t = true)]
    pub once: bool,

    /// Optional bounded timeout override in seconds for `MQTT` single-frame wait.
    #[arg(long)]
    pub wait_seconds: Option<u16>,
}

/// Arguments for `ctds bind-mqtt`.
#[derive(Debug, Clone, Args)]
pub struct BindMqttArgs {
    /// MQTT reception topology (`listen` for embedded read-only sink, `subscribe` for external broker).
    #[arg(long, value_enum, default_value_t = MqttModeArg::Listen)]
    pub mqtt_mode: MqttModeArg,

    /// Bind host when `--mqtt-mode listen` (default `0.0.0.0`).
    #[arg(long, default_value = "0.0.0.0")]
    pub listen_host: String,

    /// Bind port when `--mqtt-mode listen` (default `1883`).
    #[arg(long, default_value_t = 1883)]
    pub listen_port: u16,

    /// External broker URL (`mqtt://host:port`) when `--mqtt-mode subscribe`.
    #[arg(long)]
    pub broker_url: Option<String>,

    /// Optional expected AirGradient sensor hex ID (`6..=16` hex chars) to pin topic acceptance.
    #[arg(long)]
    pub sensor_id: Option<String>,

    /// Optional MQTT username (when set, password is read via `--password-stdin` or hidden prompt).
    #[arg(long)]
    pub username: Option<String>,

    /// Read MQTT password from `stdin` instead of interactive terminal prompt.
    #[arg(long)]
    pub password_stdin: bool,
}

/// CLI enum for `--mqtt-mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MqttModeArg {
    /// Embedded zero-dependency read-only MQTT sink (`0.0.0.0:1883`).
    Listen,
    /// Read-only outbound subscriber to an existing LAN broker.
    Subscribe,
}

/// Arguments for `ctds bind-cloud`.
#[derive(Debug, Clone, Args)]
pub struct BindCloudArgs {
    /// Probe saved Cloud API credentials without modifying `config.json`.
    #[arg(long)]
    pub check: bool,

    /// Disable AirGradient Cloud historical backfill in `config.json`.
    #[arg(long, visible_alias = "disable")]
    pub disable_cloud: bool,

    /// Numeric AirGradient Cloud Location ID.
    #[arg(long)]
    pub location_id: Option<u32>,

    /// Read AirGradient Cloud API token from `stdin` instead of hidden prompt.
    #[arg(long)]
    pub token_stdin: bool,

    /// Optional earliest UTC ISO-8601 date (`YYYY-MM-DD` or RFC 3339Z) for backward archive pagination.
    #[arg(long)]
    pub earliest_date: Option<String>,

    /// Optional Cloud API base URL override (restricted to official domain unless `CTDS_TEST_SANDBOX=1`).
    #[arg(long)]
    pub cloud_base_url: Option<String>,
}

/// Arguments for `ctds sync-cloud-history`.
#[derive(Debug, Clone, Args)]
pub struct SyncCloudArgs {
    /// Optional cap on 9-day `/measures/past` archive windows scanned in this single pass.
    #[arg(long)]
    pub max_past_windows: Option<usize>,
}

/// Arguments for `ctds bind-eight-sleep`.
#[derive(Debug, Clone, Args)]
pub struct BindEightSleepArgs {
    /// Probe saved credentials without modifying `config.json`.
    #[arg(long)]
    pub check: bool,

    /// Target connector operating mode (`READY`, `SYNTHETIC`, or `LIVE`).
    #[arg(long, visible_alias = "es-mode", value_enum, default_value_t = BedModeArg::Live)]
    pub mode: BedModeArg,

    /// Timezone passed to `/trends` window query (default `Asia/Shanghai`).
    #[arg(long)]
    pub tz: Option<String>,

    /// Account email for `LIVE` binding.
    #[arg(long)]
    pub email: Option<String>,

    /// Read account password from `stdin` instead of hidden prompt.
    #[arg(long)]
    pub password_stdin: bool,

    /// OAuth `client_id` (no hardcoded third-party secret in source; stored in private `0600` config).
    #[arg(long)]
    pub client_id: Option<String>,

    /// Read OAuth `client_secret` from `stdin` instead of hidden prompt when configuring OAuth client identity.
    #[arg(long)]
    pub client_secret_stdin: bool,

    /// Optional client API base URL override (`https://*.8slp.net` unless `CTDS_TEST_SANDBOX=1`).
    #[arg(long)]
    pub base_url: Option<String>,

    /// Optional OAuth token URL override (`https://*.8slp.net` unless `CTDS_TEST_SANDBOX=1`).
    #[arg(long)]
    pub auth_url: Option<String>,
}

/// CLI enum for `bind-eight-sleep --mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BedModeArg {
    /// Disconnected placeholder (`READY_NOT_CONNECTED`).
    Ready,
    /// Deterministic non-biometric synthetic simulation.
    Synthetic,
    /// Live authenticated read-only non-biometric microenvironment polling (requires `--features eight-sleep`).
    Live,
}

impl BedModeArg {
    /// Canonical uppercase config literal.
    #[must_use]
    pub const fn as_config_str(self) -> &'static str {
        match self {
            Self::Ready => "READY",
            Self::Synthetic => "SYNTHETIC",
            Self::Live => "LIVE",
        }
    }
}

/// Arguments for `ctds service {start,stop,restart,status}`.
#[derive(Debug, Clone, Args)]
pub struct ServiceArgs {
    /// Lifecycle action (`start`, `stop`, `restart`, `status`).
    #[arg(value_enum, default_value_t = ServiceAction::Start)]
    pub action: ServiceAction,

    /// Share read-only cockpit viewing on local LAN when starting/restarting.
    #[arg(long)]
    pub lan: bool,

    /// Suppress automatic browser launch on `start` / `restart`.
    #[arg(long)]
    pub no_browser: bool,
}

/// Background service control actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ServiceAction {
    /// Ensure detached background daemon is running and ready.
    Start,
    /// Gracefully stop running background daemon via `SIGTERM`.
    Stop,
    /// Stop then start background daemon.
    Restart,
    /// Inspect PID, `/readyz`, and active collection summary.
    Status,
}

/// Arguments for `ctds verify-ledger`.
#[derive(Debug, Clone, Args)]
pub struct VerifyLedgerArgs {
    /// Optional 64-hex Ed25519 verifying (public) key to cryptographically verify signed entries.
    #[arg(long)]
    pub verifying_key_hex: Option<String>,
}

/// Arguments for `ctds diag {lan,eight-sleep}`.
#[derive(Debug, Clone, Args)]
pub struct DiagArgs {
    /// Diagnostic target domain.
    #[arg(value_enum)]
    pub target: DiagTarget,
}

/// Diagnostic probe domains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum DiagTarget {
    /// Local network interfaces, configured AirGradient endpoint/MQTT socket, and redacted daemon log tail.
    Lan,
    /// DNS + TCP:443 + pure-Rust `rustls` TLS handshake check for `*.8slp.net` and redacted daemon log tail.
    EightSleep,
}
