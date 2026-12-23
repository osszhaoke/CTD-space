//! Pure, zero-I/O runtime configuration model (`NodeConfig`) replacing `config.py`.
//!
//! Eliminates legacy circular imports (`config <-> eight_sleep`, `config -> cloud_backfill`) and
//! scattered `os.environ` reads by accepting an explicit `sandbox_mode: bool` parameter and storing
//! all credentials inside [`SecretString`] / [`CloudApiToken`].

use std::net::IpAddr;

use ctds_governance::canonical_ip;
use ctds_types::{
    is_allowed_ag_cloud_base_url, is_official_8slp_https_url, validate_ag_local_http_base_url,
    BindingRevision, CloudApiToken, CloudLocationId, DataProvenance, FiniteF64, RoomId,
    SafeLabelZh, SecretString, SensorHexId, SourceId, SpaceTree, UtcTimestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::CoreError;

const ALLOWED_TOP_KEYS: [&str; 11] = [
    "db_path",
    "eight_sleep",
    "listen_port",
    "max_backoff_s",
    "poll_interval_s",
    "retries",
    "room_id",
    "room_name_zh",
    "source",
    "stale_after_s",
    "timeout_s",
];

const ALLOWED_SOURCE_KEYS: [&str; 20] = [
    "base_url",
    "binding_revision",
    "cloud_api_base_url",
    "cloud_api_token",
    "cloud_backfill_enabled",
    "cloud_earliest_date",
    "cloud_gap_check_interval_s",
    "cloud_location_id",
    "mode",
    "mqtt_broker_url",
    "mqtt_dedup_window_s",
    "mqtt_expected_sensor_id",
    "mqtt_inactivity_s",
    "mqtt_listen_host",
    "mqtt_listen_port",
    "mqtt_mode",
    "mqtt_password",
    "mqtt_username",
    "protocol",
    "source_id",
];

const ALLOWED_ES_KEYS: [&str; 17] = [
    "auth_url",
    "base_url",
    "bearer_token",
    "binding_revision",
    "client_id",
    "client_secret",
    "device_id",
    "email",
    "mode",
    "password",
    "refresh_token",
    "side",
    "source_id",
    "stale_after_s",
    "timezone",
    "token_expires_at",
    "user_id",
];

/// Operating mode of the primary AirGradient ambient sensing source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SourceOperatingMode {
    /// Real hardware telemetry (`DataProvenance::Live`).
    Live,
    /// Deterministic synthetic signal (`DataProvenance::Synthetic`).
    Synthetic,
}

impl SourceOperatingMode {
    /// Maps operating mode to its strict data provenance partition.
    #[must_use]
    pub const fn provenance(self) -> DataProvenance {
        match self {
            Self::Live => DataProvenance::Live,
            Self::Synthetic => DataProvenance::Synthetic,
        }
    }
}

/// Southbound transport protocol for the primary AirGradient sensor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SouthboundProtocol {
    /// Local HTTP `GET /measures/current`.
    Http,
    /// Local read-only MQTT v3.1.1 / v5.0 telemetry.
    Mqtt,
}

/// Operating mode for read-only MQTT reception.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MqttReceiveMode {
    /// Embedded read-only TCP MQTT sink listening for direct sensor pushes (e.g. `:1883`).
    Listen,
    /// Outbound read-only subscriber connecting to an existing LAN MQTT broker.
    Subscribe,
}

/// Operating mode for the optional non-biometric bed microenvironment connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BedConnectorMode {
    /// Registered placeholder only (`READY_NOT_CONNECTED`; zero network calls, zero fake history).
    Ready,
    /// Deterministic synthetic microenvironment signal (`DataProvenance::Synthetic`).
    Synthetic,
    /// Live read-only bed microenvironment polling (`DataProvenance::Live`).
    Live,
}

impl BedConnectorMode {
    /// Returns the active [`DataProvenance`], or `None` when in `Ready` placeholder mode.
    #[must_use]
    pub const fn active_provenance(self) -> Option<DataProvenance> {
        match self {
            Self::Ready => None,
            Self::Synthetic => Some(DataProvenance::Synthetic),
            Self::Live => Some(DataProvenance::Live),
        }
    }

    /// Returns the wire mode string (`"READY"`, `"SYNTHETIC"`, `"LIVE"`).
    #[must_use]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Ready => "READY",
            Self::Synthetic => "SYNTHETIC",
            Self::Live => "LIVE",
        }
    }
}

/// Validated AirGradient Cloud v1 historical backfill configuration.
#[derive(Debug, Clone)]
pub struct CloudBackfillConfig {
    /// Whether background cloud backfill and `>=270s` gap healing are enabled.
    pub enabled: bool,
    /// Cloud API base URL (default `"https://api.airgradient.com"`).
    pub api_base_url: String,
    /// Bound numeric AirGradient Cloud location ID (`1..=999_999_999`).
    pub location_id: Option<CloudLocationId>,
    /// Redacted AirGradient Cloud API token (`8..=128` non-whitespace chars).
    pub api_token: Option<CloudApiToken>,
    /// Optional earliest historical backfill cutoff timestamp.
    pub earliest_date: Option<UtcTimestamp>,
    /// Periodic gap-check interval in seconds (`60..=86_400`, default `900`).
    pub gap_check_interval_s: u32,
}

impl Default for CloudBackfillConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_base_url: "https://api.airgradient.com".to_owned(),
            location_id: None,
            api_token: None,
            earliest_date: None,
            gap_check_interval_s: 900,
        }
    }
}

/// Validated primary AirGradient ambient space source configuration.
#[derive(Debug, Clone)]
pub struct AirGradientSourceConfig {
    /// Source identifier (default `"ag-room-01"`).
    pub source_id: SourceId,
    /// Operating mode (`Live` vs `Synthetic`).
    pub mode: SourceOperatingMode,
    /// Monotonic binding revision (`>= 1`).
    pub binding_revision: BindingRevision,
    /// Southbound protocol (`Http` vs `Mqtt`).
    pub protocol: SouthboundProtocol,
    /// Validated local HTTP base URL (`http://host[:port]`), required when `mode == Live && protocol == Http`.
    pub http_base_url: Option<String>,
    /// MQTT receive mode (`Listen` vs `Subscribe`).
    pub mqtt_mode: MqttReceiveMode,
    /// Local MQTT listener bind host (default `"0.0.0.0"`).
    pub mqtt_listen_host: String,
    /// Local MQTT listener bind port (default `1883`).
    pub mqtt_listen_port: u16,
    /// External MQTT broker URL (`mqtt://host[:port]`) for `Subscribe` mode.
    pub mqtt_broker_url: Option<String>,
    /// Optional expected 6..=16 hex sensor ID for strict MQTT topic binding.
    pub mqtt_expected_sensor_id: Option<SensorHexId>,
    /// Optional MQTT username.
    pub mqtt_username: Option<String>,
    /// Optional redacted MQTT password.
    pub mqtt_password: Option<SecretString>,
    /// MQTT inactivity disconnect threshold in seconds (`5..=86_400`, default `240`).
    pub mqtt_inactivity_s: u32,
    /// MQTT QoS 1 duplicate suppression window in seconds (`0.0..=300.0`, default `15.0`).
    pub mqtt_dedup_window_s: FiniteF64,
    /// Optional AirGradient Cloud v1 historical backfill sub-config.
    pub cloud_backfill: CloudBackfillConfig,
}

/// Validated bed microenvironment source configuration (credentials wrapped in [`SecretString`]).
#[derive(Debug, Clone)]
pub struct BedMicroenvSourceConfig {
    /// Source identifier (default `"pod-room-01"`).
    pub source_id: SourceId,
    /// Connector operating mode (`Ready`, `Synthetic`, `Live`).
    pub mode: BedConnectorMode,
    /// IANA timezone name for sleep trend date boundaries (default `"Asia/Shanghai"`).
    pub timezone: String,
    /// Monotonic binding revision (`>= 1`).
    pub binding_revision: BindingRevision,
    /// Freshness threshold in seconds (`30..=86_400`, default `360`).
    pub stale_after_s: u32,
    /// Optional client API base URL (`https://*.8slp.net`).
    pub base_url: Option<String>,
    /// Optional OAuth token URL (`https://*.8slp.net`).
    pub auth_url: Option<String>,
    /// Optional account email (redacted in memory/logs).
    pub email: Option<SecretString>,
    /// Optional account password (redacted in memory/logs).
    pub password: Option<SecretString>,
    /// Optional cached OAuth bearer token.
    pub bearer_token: Option<SecretString>,
    /// Optional cached OAuth refresh token.
    pub refresh_token: Option<SecretString>,
    /// Optional bound own-account user ID (strictly verified against device `leftUserId`/`rightUserId`).
    pub user_id: Option<SecretString>,
    /// Optional bound device ID.
    pub device_id: Option<SecretString>,
    /// Cached bearer token expiration Unix timestamp in seconds.
    pub token_expires_at: Option<i64>,
    /// Optional OAuth client ID override.
    pub client_id: Option<SecretString>,
    /// Optional OAuth client secret override.
    pub client_secret: Option<SecretString>,
}

/// Validated top-level CTDS node runtime configuration.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Monitored room identifier (default `"demo-room-01"`).
    pub room_id: RoomId,
    /// XSS-safe Chinese room label (default `"睡眠房"`).
    pub room_name_zh: SafeLabelZh,
    /// Relative or absolute SQLite ledger path (default `"var/ctds-c01/ctds_c01.sqlite3"`).
    pub db_path: String,
    /// Northbound HTTP listen port (`1024..=65535`, default `8765`).
    pub listen_port: u16,
    /// Primary HTTP polling interval in seconds (`10..=3600`, default `60`).
    pub poll_interval_s: u32,
    /// Southbound network socket timeout in seconds (`1..=30`, default `5`).
    pub timeout_s: u32,
    /// Bounded per-round transient retries (`0..=5`, default `2`).
    pub retries: u8,
    /// Maximum transient exponential backoff in seconds (`10..=3600`, default `300`).
    pub max_backoff_s: u32,
    /// Primary ambient freshness threshold in seconds (`30..=86_400`, default `180`).
    pub stale_after_s: u32,
    /// Primary AirGradient ambient sensing configuration.
    pub source: AirGradientSourceConfig,
    /// Bed microenvironment connector configuration.
    pub bed_microenv: BedMicroenvSourceConfig,
    /// Validated spatial hierarchy binding `source` and `bed_microenv` to `room_id`.
    pub space_tree: SpaceTree,
}

impl NodeConfig {
    /// Constructs the default zero-credential `SYNTHETIC` + `READY` node configuration (`config.DEFAULTS` parity).
    ///
    /// # Errors
    /// Returns [`CoreError`] only if static default constants fail validation (unreachable).
    pub fn default_synthetic() -> Result<Self, CoreError> {
        Self::from_json_value(&serde_json::json!({}), false)
    }

    /// Validates and hydrates a `NodeConfig` from a parsed `config.json` [`Value`] with strict
    /// unknown-key rejection and full range/URL/credential checks (`config.validate` parity).
    ///
    /// When `sandbox_mode` is `true`, loopback HTTP URLs are permitted for cloud/8slp test servers
    /// and ephemeral listen ports (`0`) are permitted for MQTT/HTTP test harnesses.
    ///
    /// # Errors
    /// Returns [`CoreError::ConfigInvalid`] or [`CoreError::Types`] on any schema or domain violation.
    pub fn from_json_value(doc: &Value, sandbox_mode: bool) -> Result<Self, CoreError> {
        let Some(root) = doc.as_object() else {
            return Err(cfg_err("config must be a JSON object"));
        };
        ensure_allowed_keys(root, &ALLOWED_TOP_KEYS, "top-level config")?;

        let room_id = RoomId::try_new(opt_str(root, "room_id")?.unwrap_or("demo-room-01"))?;
        let room_name_zh =
            SafeLabelZh::try_new(opt_str(root, "room_name_zh")?.unwrap_or("睡眠房"))?;
        let db_path = opt_str(root, "db_path")?
            .unwrap_or("var/ctds-c01/ctds_c01.sqlite3")
            .to_owned();
        if db_path.trim().is_empty() {
            return Err(cfg_err("db_path must not be empty"));
        }

        let min_listen_port = if sandbox_mode { 0 } else { 1024 };
        let listen_port = u16::try_from(opt_i64_range(
            root,
            "listen_port",
            8765,
            min_listen_port,
            65535,
        )?)
        .map_err(|_| cfg_err("listen_port out of u16 range"))?;
        let poll_interval_s = u32::try_from(opt_i64_range(root, "poll_interval_s", 60, 10, 3600)?)
            .map_err(|_| cfg_err("invalid poll_interval_s"))?;
        let timeout_s = u32::try_from(opt_i64_range(root, "timeout_s", 5, 1, 30)?)
            .map_err(|_| cfg_err("invalid timeout_s"))?;
        let retries = u8::try_from(opt_i64_range(root, "retries", 2, 0, 5)?)
            .map_err(|_| cfg_err("invalid retries"))?;
        let max_backoff_s = u32::try_from(opt_i64_range(root, "max_backoff_s", 300, 10, 3600)?)
            .map_err(|_| cfg_err("invalid max_backoff_s"))?;
        let stale_after_s = u32::try_from(opt_i64_range(root, "stale_after_s", 180, 30, 86_400)?)
            .map_err(|_| cfg_err("invalid stale_after_s"))?;

        let empty_map = Map::new();
        let src_map = match root.get("source") {
            None => &empty_map,
            Some(Value::Object(m)) => {
                ensure_allowed_keys(m, &ALLOWED_SOURCE_KEYS, "source")?;
                m
            }
            Some(_) => return Err(cfg_err("source must be an object")),
        };
        let source = parse_ag_source(src_map, sandbox_mode)?;

        let es_map = match root.get("eight_sleep") {
            None | Some(Value::Null) => &empty_map,
            Some(Value::Object(m)) => {
                ensure_allowed_keys(m, &ALLOWED_ES_KEYS, "eight_sleep")?;
                m
            }
            Some(_) => return Err(cfg_err("eight_sleep must be an object or null")),
        };
        let bed_microenv = parse_bed_microenv(es_map, sandbox_mode)?;

        if source.source_id == bed_microenv.source_id {
            return Err(cfg_err(
                "source.source_id and eight_sleep.source_id must be distinct",
            ));
        }

        let mut space_tree = SpaceTree::single_room_default(room_id.clone(), room_name_zh.clone())?;
        space_tree.bind_source(
            source.source_id.clone(),
            room_id.clone(),
            source.binding_revision,
        )?;
        space_tree.bind_source(
            bed_microenv.source_id.clone(),
            room_id.clone(),
            bed_microenv.binding_revision,
        )?;

        Ok(Self {
            room_id,
            room_name_zh,
            db_path,
            listen_port,
            poll_interval_s,
            timeout_s,
            retries,
            max_backoff_s,
            stale_after_s,
            source,
            bed_microenv,
            space_tree,
        })
    }
}

fn parse_ag_source(
    src: &Map<String, Value>,
    sandbox_mode: bool,
) -> Result<AirGradientSourceConfig, CoreError> {
    let source_id = SourceId::try_new(opt_str(src, "source_id")?.unwrap_or("ag-room-01"))?;
    let mode = match opt_str(src, "mode")?.unwrap_or("SYNTHETIC") {
        "LIVE" => SourceOperatingMode::Live,
        "SYNTHETIC" => SourceOperatingMode::Synthetic,
        _ => return Err(cfg_err("source.mode must be LIVE or SYNTHETIC")),
    };
    let rev_raw = u32::try_from(opt_i64_range(
        src,
        "binding_revision",
        1,
        1,
        i64::from(u32::MAX),
    )?)
    .map_err(|_| cfg_err("invalid source.binding_revision"))?;
    let binding_revision = BindingRevision::try_new(rev_raw)?;

    let protocol = match opt_str(src, "protocol")?.unwrap_or("http") {
        "http" => SouthboundProtocol::Http,
        "mqtt" => SouthboundProtocol::Mqtt,
        _ => return Err(cfg_err("source.protocol must be http or mqtt")),
    };

    let http_base_url = opt_str(src, "base_url")?.map(str::to_owned);
    if let Some(ref url) = http_base_url {
        validate_ag_local_http_base_url(url)?;
    }
    if mode == SourceOperatingMode::Live
        && protocol == SouthboundProtocol::Http
        && http_base_url.is_none()
    {
        return Err(cfg_err(
            "source.base_url is required when source.mode=LIVE and protocol=http",
        ));
    }

    let mqtt_mode = match opt_str(src, "mqtt_mode")?.unwrap_or("listen") {
        "listen" => MqttReceiveMode::Listen,
        "subscribe" => MqttReceiveMode::Subscribe,
        _ => return Err(cfg_err("source.mqtt_mode must be listen or subscribe")),
    };
    let mqtt_inactivity_s = u32::try_from(opt_i64_range(src, "mqtt_inactivity_s", 240, 5, 86_400)?)
        .map_err(|_| cfg_err("invalid mqtt_inactivity_s"))?;

    let mqtt_dedup_window_s = parse_dedup_window(src)?;
    let mqtt_expected_sensor_id = match opt_str(src, "mqtt_expected_sensor_id")? {
        Some(hex_raw) => Some(SensorHexId::parse(hex_raw)?),
        None => None,
    };
    let mqtt_username = opt_str(src, "mqtt_username")?.map(str::to_owned);
    let mqtt_password = match opt_str(src, "mqtt_password")? {
        Some(pw) => Some(SecretString::new(pw)?),
        None => None,
    };

    let mqtt_listen_host = opt_str(src, "mqtt_listen_host")?
        .unwrap_or("0.0.0.0")
        .to_owned();
    let min_mqtt_port = if sandbox_mode { 0 } else { 1024 };
    let mqtt_listen_port = u16::try_from(opt_i64_range(
        src,
        "mqtt_listen_port",
        1883,
        min_mqtt_port,
        65535,
    )?)
    .map_err(|_| cfg_err("invalid mqtt_listen_port"))?;
    let mqtt_broker_url = opt_str(src, "mqtt_broker_url")?.map(str::to_owned);

    if protocol == SouthboundProtocol::Mqtt && mode == SourceOperatingMode::Live {
        match mqtt_mode {
            MqttReceiveMode::Listen => validate_mqtt_listen_host(&mqtt_listen_host)?,
            MqttReceiveMode::Subscribe => {
                let Some(ref broker) = mqtt_broker_url else {
                    return Err(cfg_err(
                        "mqtt_broker_url is required for LIVE MQTT subscribe mode",
                    ));
                };
                validate_mqtt_broker_url(broker)?;
            }
        }
    }

    let cloud_backfill = parse_cloud_backfill(src, sandbox_mode)?;

    Ok(AirGradientSourceConfig {
        source_id,
        mode,
        binding_revision,
        protocol,
        http_base_url,
        mqtt_mode,
        mqtt_listen_host,
        mqtt_listen_port,
        mqtt_broker_url,
        mqtt_expected_sensor_id,
        mqtt_username,
        mqtt_password,
        mqtt_inactivity_s,
        mqtt_dedup_window_s,
        cloud_backfill,
    })
}

fn parse_cloud_backfill(
    src: &Map<String, Value>,
    sandbox_mode: bool,
) -> Result<CloudBackfillConfig, CoreError> {
    let enabled = match src.get("cloud_backfill_enabled") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(cfg_err("cloud_backfill_enabled must be boolean")),
    };
    let api_base_url = opt_str(src, "cloud_api_base_url")?
        .unwrap_or("https://api.airgradient.com")
        .trim_end_matches('/')
        .to_owned();
    if !is_allowed_ag_cloud_base_url(&api_base_url, sandbox_mode) {
        return Err(cfg_err(
            "cloud_api_base_url must be https://api.airgradient.com (or loopback in sandbox)",
        ));
    }

    let location_id = match src.get("cloud_location_id") {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => {
            let Some(u) = n.as_u64() else {
                return Err(cfg_err("cloud_location_id must be a positive integer"));
            };
            let u32_val =
                u32::try_from(u).map_err(|_| cfg_err("cloud_location_id out of range"))?;
            Some(CloudLocationId::try_new(u32_val)?)
        }
        Some(Value::String(s)) => Some(CloudLocationId::parse_decimal(s)?),
        Some(_) => {
            return Err(cfg_err(
                "cloud_location_id must be integer or numeric string",
            ))
        }
    };

    let api_token = match opt_str(src, "cloud_api_token")? {
        Some(tok) => Some(CloudApiToken::try_new(tok)?),
        None => None,
    };

    let earliest_date = match opt_str(src, "cloud_earliest_date")? {
        None => None,
        Some(ts_raw) => {
            let trimmed = ts_raw.trim();
            if trimmed.len() == 10
                && trimmed.as_bytes().get(4) == Some(&b'-')
                && trimmed.as_bytes().get(7) == Some(&b'-')
            {
                Some(UtcTimestamp::parse_rfc3339_strict(&format!(
                    "{trimmed}T00:00:00Z"
                ))?)
            } else {
                Some(UtcTimestamp::parse_rfc3339_strict(trimmed)?)
            }
        }
    };

    let gap_check_interval_s = u32::try_from(opt_i64_range(
        src,
        "cloud_gap_check_interval_s",
        900,
        60,
        86_400,
    )?)
    .map_err(|_| cfg_err("invalid cloud_gap_check_interval_s"))?;

    if enabled && (location_id.is_none() || api_token.is_none()) {
        return Err(cfg_err(
            "cloud_backfill_enabled requires cloud_location_id and cloud_api_token",
        ));
    }

    Ok(CloudBackfillConfig {
        enabled,
        api_base_url,
        location_id,
        api_token,
        earliest_date,
        gap_check_interval_s,
    })
}

fn parse_bed_microenv(
    es: &Map<String, Value>,
    sandbox_mode: bool,
) -> Result<BedMicroenvSourceConfig, CoreError> {
    let source_id = SourceId::try_new(opt_str(es, "source_id")?.unwrap_or("pod-room-01"))?;
    let mode = match opt_str(es, "mode")?.unwrap_or("READY") {
        "READY" => BedConnectorMode::Ready,
        "SYNTHETIC" => BedConnectorMode::Synthetic,
        "LIVE" => BedConnectorMode::Live,
        _ => {
            return Err(cfg_err(
                "eight_sleep.mode must be READY, SYNTHETIC, or LIVE",
            ))
        }
    };

    let side_raw = opt_str(es, "side")?.unwrap_or("solo").to_ascii_lowercase();
    if !matches!(side_raw.as_str(), "solo" | "auto" | "left" | "right") {
        return Err(cfg_err("eight_sleep.side must be solo"));
    }

    let timezone = opt_str(es, "timezone")?
        .unwrap_or("Asia/Shanghai")
        .to_owned();
    let rev_raw = u32::try_from(opt_i64_range(
        es,
        "binding_revision",
        1,
        1,
        i64::from(u32::MAX),
    )?)
    .map_err(|_| cfg_err("invalid eight_sleep.binding_revision"))?;
    let binding_revision = BindingRevision::try_new(rev_raw)?;
    let stale_after_s = u32::try_from(opt_i64_range(es, "stale_after_s", 360, 30, 86_400)?)
        .map_err(|_| cfg_err("invalid eight_sleep.stale_after_s"))?;

    let base_url = opt_str(es, "base_url")?.map(str::to_owned);
    let auth_url = opt_str(es, "auth_url")?.map(str::to_owned);
    if !sandbox_mode {
        if let Some(ref u) = base_url {
            if !is_official_8slp_https_url(u) {
                return Err(cfg_err("eight_sleep.base_url must be https://*.8slp.net"));
            }
        }
        if let Some(ref u) = auth_url {
            if !is_official_8slp_https_url(u) {
                return Err(cfg_err("eight_sleep.auth_url must be https://*.8slp.net"));
            }
        }
    }

    let token_expires_at = match es.get("token_expires_at") {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Some(Value::String(s)) if s.trim().is_empty() => None,
        Some(Value::String(s)) => {
            let ts = UtcTimestamp::parse_rfc3339_strict(s.trim())
                .map_err(|_| cfg_err("eight_sleep.token_expires_at string must be RFC3339 UTC"))?;
            Some(ts.as_unix_millis() / 1_000)
        }
        Some(_) => {
            return Err(cfg_err(
                "eight_sleep.token_expires_at must be RFC3339 string, numeric, or null",
            ))
        }
    };

    Ok(BedMicroenvSourceConfig {
        source_id,
        mode,
        timezone,
        binding_revision,
        stale_after_s,
        base_url,
        auth_url,
        email: opt_secret(es, "email")?,
        password: opt_secret(es, "password")?,
        bearer_token: opt_secret(es, "bearer_token")?,
        refresh_token: opt_secret(es, "refresh_token")?,
        user_id: opt_secret(es, "user_id")?,
        device_id: opt_secret(es, "device_id")?,
        token_expires_at,
        client_id: opt_secret(es, "client_id")?,
        client_secret: opt_secret(es, "client_secret")?,
    })
}

fn validate_mqtt_listen_host(host: &str) -> Result<(), CoreError> {
    if host == "0.0.0.0" || host == "::" {
        return Ok(());
    }
    let ip: IpAddr = host
        .parse()
        .map_err(|_| cfg_err("mqtt_listen_host must be 0.0.0.0, ::, loopback, or private IP"))?;
    let canon = canonical_ip(ip);
    let ok = match canon {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private(),
        IpAddr::V6(v6) => {
            let seg0 = v6.segments().first().copied().unwrap_or(0);
            v6.is_loopback() || (seg0 & 0xfe00) == 0xfc00
        }
    };
    if ok {
        Ok(())
    } else {
        Err(cfg_err("mqtt_listen_host must be loopback or private IP"))
    }
}

fn validate_mqtt_broker_url(url: &str) -> Result<(), CoreError> {
    if url
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '\\' | '%'))
    {
        return Err(cfg_err(
            "mqtt_broker_url must not contain whitespace, control, backslash, or percent characters",
        ));
    }
    let Some(rest) = url.strip_prefix("mqtt://") else {
        return Err(cfg_err("mqtt_broker_url must start with mqtt://"));
    };
    let clean = rest.strip_suffix('/').unwrap_or(rest);
    if clean.is_empty()
        || clean.contains('/')
        || clean.contains('?')
        || clean.contains('#')
        || clean.contains('@')
    {
        return Err(cfg_err(
            "mqtt_broker_url must be mqtt://host[:port] without path/query/credentials",
        ));
    }
    if let Some((host, port_str)) = clean.rsplit_once(':') {
        if !clean.starts_with('[') || clean.ends_with(']') {
            if host.is_empty() {
                return Err(cfg_err("mqtt_broker_url host is empty"));
            }
            let port: u16 = port_str
                .parse()
                .map_err(|_| cfg_err("invalid mqtt_broker_url port"))?;
            if port == 0 {
                return Err(cfg_err("mqtt_broker_url port must be in 1..=65535"));
            }
        }
    }
    Ok(())
}

fn parse_dedup_window(src: &Map<String, Value>) -> Result<FiniteF64, CoreError> {
    let raw = match src.get("mqtt_dedup_window_s") {
        None => 15.0,
        Some(Value::Number(n)) => n
            .as_f64()
            .ok_or_else(|| cfg_err("mqtt_dedup_window_s must be numeric"))?,
        Some(_) => return Err(cfg_err("mqtt_dedup_window_s must be numeric in [0, 300]")),
    };
    let fin = FiniteF64::try_new(raw)?;
    if !(0.0..=300.0).contains(&fin.get()) {
        return Err(cfg_err("mqtt_dedup_window_s must be in [0, 300]"));
    }
    Ok(fin)
}

fn ensure_allowed_keys(
    map: &Map<String, Value>,
    allowed_sorted: &[&str],
    ctx: &str,
) -> Result<(), CoreError> {
    for k in map.keys() {
        if allowed_sorted.binary_search(&k.as_str()).is_err() {
            return Err(cfg_err(format!("unknown key `{k}` in {ctx}")));
        }
    }
    Ok(())
}

fn opt_str<'a>(map: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, CoreError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(cfg_err(format!("`{key}` must be a string or null"))),
    }
}

fn opt_secret(map: &Map<String, Value>, key: &str) -> Result<Option<SecretString>, CoreError> {
    match opt_str(map, key)? {
        None => Ok(None),
        Some(s) if s.trim().is_empty() => Ok(None),
        Some(s) => Ok(Some(SecretString::new(s)?)),
    }
}

fn opt_i64_range(
    map: &Map<String, Value>,
    key: &str,
    default: i64,
    min: i64,
    max: i64,
) -> Result<i64, CoreError> {
    let val = match map.get(key) {
        None => default,
        Some(Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| cfg_err(format!("`{key}` must be an integer")))?,
        Some(_) => return Err(cfg_err(format!("`{key}` must be an integer"))),
    };
    if !(min..=max).contains(&val) {
        return Err(cfg_err(format!(
            "`{key}` must be an integer in [{min}, {max}]"
        )));
    }
    Ok(val)
}

fn cfg_err(detail: impl Into<String>) -> CoreError {
    CoreError::ConfigInvalid {
        detail: detail.into(),
    }
}
