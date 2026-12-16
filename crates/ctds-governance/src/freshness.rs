//! Pure freshness, connectivity, and Chinese diagnostic mapping rules (`projection.py` & WP `001–007` parity).

use ctds_types::{UtcTimestamp, ValueStatus};
use serde::{Deserialize, Serialize};

/// Northbound source connectivity status (`projection.CONNECTIVITY` parity).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConnectivityState {
    /// Latest ingestion attempt succeeded (`OK`, `MQTT_OK`, `MQTT_DUPLICATE`).
    Connected,
    /// Latest attempt timed out or failed connection (`TIMEOUT`, `NO_CONNECTION`, `MQTT_DISCONNECTED`).
    Disconnected,
    /// Source paused due to credential rejection (`AUTH_REJECTED`, `MQTT_AUTH_REJECTED`).
    AuthPaused,
    /// Protocol, payload, rate-limit, or endpoint error.
    Error,
    /// No ingestion attempts recorded yet.
    Unknown,
}

impl ConnectivityState {
    /// Returns the wire JSON literal (`"CONNECTED"`, `"DISCONNECTED"`, `"AUTH_PAUSED"`, `"ERROR"`, `"UNKNOWN"`).
    #[must_use]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Connected => "CONNECTED",
            Self::Disconnected => "DISCONNECTED",
            Self::AuthPaused => "AUTH_PAUSED",
            Self::Error => "ERROR",
            Self::Unknown => "UNKNOWN",
        }
    }
}

/// Maps a persisted `ingestion_attempt.outcome` string to its [`ConnectivityState`].
#[must_use]
pub fn outcome_connectivity(outcome: &str) -> ConnectivityState {
    match outcome {
        "OK" | "MQTT_OK" | "MQTT_DUPLICATE" => ConnectivityState::Connected,
        "TIMEOUT" | "NO_CONNECTION" | "MQTT_DISCONNECTED" => ConnectivityState::Disconnected,
        "AUTH_REJECTED" | "MQTT_AUTH_REJECTED" => ConnectivityState::AuthPaused,
        "NOT_FOUND"
        | "HTTP_ERROR"
        | "RATE_LIMITED"
        | "REDIRECT_REFUSED"
        | "TOO_LARGE"
        | "INVALID_PAYLOAD"
        | "MQTT_TOPIC_REJECTED"
        | "MQTT_SENSOR_MISMATCH"
        | "MQTT_TOO_LARGE" => ConnectivityState::Error,
        _ => ConnectivityState::Error,
    }
}

/// Maps a failure `ingestion_attempt.outcome` code to its localized Chinese operator diagnostic (`ERROR_ZH`).
#[must_use]
pub fn outcome_error_zh(outcome: &str) -> Option<&'static str> {
    match outcome {
        "OK" | "MQTT_OK" | "MQTT_DUPLICATE" => None,
        "TIMEOUT" => Some("设备响应超时"),
        "NO_CONNECTION" => Some("无法连接设备"),
        "AUTH_REJECTED" => Some("设备拒绝访问，已暂停读取"),
        "NOT_FOUND" => Some("设备接口不存在（固件或地址需核对）"),
        "HTTP_ERROR" => Some("设备返回错误"),
        "RATE_LIMITED" => Some("请求过于频繁"),
        "REDIRECT_REFUSED" => Some("设备返回重定向，已拒绝"),
        "TOO_LARGE" => Some("设备响应过大，已拒绝"),
        "INVALID_PAYLOAD" => Some("设备数据格式无效"),
        "MQTT_DISCONNECTED" => Some("MQTT 设备超时未上报"),
        "MQTT_AUTH_REJECTED" => Some("MQTT 认证被拒绝，已暂停接收"),
        "MQTT_TOPIC_REJECTED" => Some("拒绝非只读测量 Topic"),
        "MQTT_SENSOR_MISMATCH" => Some("MQTT 设备标识与绑定不匹配"),
        "MQTT_TOO_LARGE" => Some("MQTT 消息过大，已拒绝"),
        _ => Some("采集发生未知错误"),
    }
}

/// Per-metric cockpit card display status (`projection.STATUS_ZH` parity).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MetricDisplayStatus {
    /// Latest observation is `OBSERVED` and `age_secs <= stale_after_secs`.
    Current,
    /// Latest valid observation is older than `stale_after_secs`, or latest attempt was `NO_OBSERVATION` with older good data.
    Stale,
    /// No observation has ever been recorded for this metric.
    NoData,
    /// Latest payload omitted this field (`NOT_PROVIDED`).
    NotProvided,
    /// Latest payload explicitly sent `null` (`EXPLICIT_NULL`).
    ExplicitNull,
    /// Latest payload sent an invalid/out-of-range value (`INVALID`).
    Invalid,
}

impl MetricDisplayStatus {
    /// Returns the wire JSON status code (`"CURRENT"`, `"STALE"`, `"NO_DATA"`, ...).
    #[must_use]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Current => "CURRENT",
            Self::Stale => "STALE",
            Self::NoData => "NO_DATA",
            Self::NotProvided => "NOT_PROVIDED",
            Self::ExplicitNull => "EXPLICIT_NULL",
            Self::Invalid => "INVALID",
        }
    }

    /// Returns the localized Chinese card badge text (`projection.STATUS_ZH`).
    #[must_use]
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::Current => "实时",
            Self::Stale => "已过期",
            Self::NoData => "暂无数据",
            Self::NotProvided => "设备未提供",
            Self::ExplicitNull => "设备返回空值",
            Self::Invalid => "数值无效",
        }
    }
}

/// Pure evaluator computing `(MetricDisplayStatus, Option<u64> /* age_s */)` for a cockpit metric card,
/// matching `projection._metric_view` lines 88–99.
#[must_use]
pub fn evaluate_card_status(
    latest_status: Option<ValueStatus>,
    last_good_effective_at: Option<UtcTimestamp>,
    reference_now: UtcTimestamp,
    stale_after_secs: u64,
) -> (MetricDisplayStatus, Option<u64>) {
    let age_s = last_good_effective_at.map(|eff| {
        let diff = reference_now.signed_secs_since(eff);
        if diff <= 0 {
            0_u64
        } else {
            u64::try_from(diff).unwrap_or(u64::MAX)
        }
    });

    let status = match (latest_status, age_s) {
        (Some(ValueStatus::NotProvided), _) => MetricDisplayStatus::NotProvided,
        (Some(ValueStatus::ExplicitNull), _) => MetricDisplayStatus::ExplicitNull,
        (Some(ValueStatus::Invalid), _) => MetricDisplayStatus::Invalid,
        (Some(ValueStatus::NoObservation), _) => {
            // Note: in legacy projection.py, `NO_OBSERVATION` is never stored as an observation row
            // unless probe failed; if a good reading exists, surface CURRENT/STALE by its age, else NO_DATA.
            match age_s {
                Some(a) if a <= stale_after_secs => MetricDisplayStatus::Current,
                Some(_) => MetricDisplayStatus::Stale,
                None => MetricDisplayStatus::NoData,
            }
        }
        (_, Some(a)) => {
            if a <= stale_after_secs {
                MetricDisplayStatus::Current
            } else {
                MetricDisplayStatus::Stale
            }
        }
        (_, None) => MetricDisplayStatus::NoData,
    };

    (status, age_s)
}

/// Snapshot vs review-clock freshness verdict absorbing WP `001–007` (`freshness_at_snapshot` vs `--at` review).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FreshnessVerdict {
    /// Observation occurred at or before `reference_at` within `stale_after_secs`.
    Fresh {
        /// Age in seconds (`0..=stale_after_secs`).
        age_secs: u64,
    },
    /// Observation is older than `stale_after_secs` relative to `reference_at`.
    Stale {
        /// Age in seconds (`> stale_after_secs`).
        age_secs: u64,
    },
    /// Observation timestamp lies ahead of `reference_at` (clock skew or historical `--at` before event).
    FutureSkew {
        /// Positive forward skew in seconds.
        skew_secs: u64,
    },
    /// No valid observation available.
    NoObservation,
}

/// Evaluates [`FreshnessVerdict`] of `effective_at` against an explicit `reference_at` clock.
#[must_use]
pub fn evaluate_freshness(
    effective_at: Option<UtcTimestamp>,
    reference_at: UtcTimestamp,
    stale_after_secs: u64,
) -> FreshnessVerdict {
    let Some(obs_at) = effective_at else {
        return FreshnessVerdict::NoObservation;
    };
    let delta = reference_at.signed_secs_since(obs_at);
    if delta < 0 {
        let skew_secs = u64::try_from(delta.saturating_neg()).unwrap_or(u64::MAX);
        return FreshnessVerdict::FutureSkew { skew_secs };
    }
    let age_secs = u64::try_from(delta).unwrap_or(u64::MAX);
    if age_secs <= stale_after_secs {
        FreshnessVerdict::Fresh { age_secs }
    } else {
        FreshnessVerdict::Stale { age_secs }
    }
}
