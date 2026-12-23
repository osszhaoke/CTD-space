//! PTDS P0 cross-space read-only interop contract: `GET /api/v1/environment/window`
//! (`ctds.env-window/0.1-draft` absorbed from `origin/main` per `[AMBIGUITY-01] = A`).
//!
//! ## Window Invariants
//! 1. Half-open UTC interval `[start_at, end_at)` (`effective_at >= start_at && effective_at < end_at`).
//! 2. `start_at < end_at` strictly (`400 INVALID_PARAMS` otherwise).
//! 3. Maximum window duration `<= 2 hours` (`7_200_000 ms`; `422 WINDOW_TOO_LARGE` otherwise).
//! 4. `end_at <= now + 5_000 ms` clock-skew tolerance (`422 WINDOW_IN_FUTURE` otherwise).
//! 5. Minimum sample count `min_samples = 2`: `0` -> `"NO_DATA"`, `1` -> `"INSUFFICIENT_DATA"`,
//!    `>= 2` -> `"STALE"` if leading/trailing gap exceeds `stale_after_s`, else `"CURRENT"`.

use ctds_types::{
    MetricId, SourceId, TimeBasis, UtcTimestamp, AG_LOCAL_MAPPING_VERSION, AG_MQTT_MAPPING_VERSION,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::config_model::{NodeConfig, SouthboundProtocol};
use crate::error::CoreError;
use crate::ports::ReadOnlyStore;

/// Contract version literal for PTDS cross-space environment window payloads.
pub const ENV_WINDOW_CONTRACT_VERSION: &str = "ctds.env-window/0.1-draft";

/// Maximum allowed window duration in milliseconds (`2 hours = 7,200,000 ms`).
pub const ENV_WINDOW_MAX_SPAN_MS: i64 = 2 * 3_600 * 1_000;

/// Permitted forward clock-skew tolerance on `end_at` in milliseconds (`5 seconds = 5,000 ms`).
pub const ENV_WINDOW_FUTURE_SKEW_TOLERANCE_MS: i64 = 5_000;

/// Minimum `OBSERVED` sample count required to emit a rounded window arithmetic `mean`.
pub const ENV_WINDOW_MIN_SAMPLES: usize = 2;

/// The 4 ambient environmental metrics exposed over the PTDS cross-space interop contract.
pub const PTDS_WINDOW_METRICS: [MetricId; 4] = [
    MetricId::Temperature,
    MetricId::Humidity,
    MetricId::Co2,
    MetricId::Pm25,
];

/// Raw query parameters for `GET /api/v1/environment/window`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EnvWindowQuery {
    /// Optional source identifier (`None` or `"airgradient"` aliases to `cfg.source.source_id`).
    pub source_id: Option<String>,
    /// Required inclusive window start timestamp in RFC 3339 UTC.
    pub start_at: Option<String>,
    /// Required exclusive window end timestamp in RFC 3339 UTC.
    pub end_at: Option<String>,
}

/// Collection summary block inside [`EnvWindowDto`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvWindowCollectionDto {
    /// `"CONNECTED"` when `samples_total > 0`, else `"NO_DATA"`.
    pub state: &'static str,
    /// Distinct sample timestamps observed across the window.
    pub samples_total: usize,
}

/// Per-metric summary entry inside [`EnvWindowDto::metrics`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnvWindowMetricSummaryDto {
    /// Physical unit (`"℃"`, `"%RH"`, `"ppm"`, `"µg/m³"`).
    pub unit: &'static str,
    /// Raw AirGradient provider JSON key (`"atmp"`, `"rhum"`, `"rco2"`, `"pm02"`).
    pub provider_field: &'static str,
    /// Arithmetic mean rounded to 2 decimal places when `sample_count >= 2`, else `None`.
    pub mean: Option<f64>,
    /// Count of valid finite `OBSERVED` readings in `[start_at, end_at)`.
    pub sample_count: usize,
    /// Count of non-`OBSERVED` rows (`EXPLICIT_NULL`, `NOT_PROVIDED`, `INVALID`, `NO_OBSERVATION`) in `[start_at, end_at)`.
    pub excluded_count: usize,
    /// Earliest `OBSERVED` effective timestamp in `[start_at, end_at)`.
    pub first_sample_at: Option<String>,
    /// Latest `OBSERVED` effective timestamp in `[start_at, end_at)`.
    pub last_sample_at: Option<String>,
    /// `"CURRENT"`, `"STALE"`, `"INSUFFICIENT_DATA"`, or `"NO_DATA"`.
    pub status: &'static str,
}

/// Complete `ctds.env-window/0.1-draft` response DTO.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvWindowDto {
    /// `"ctds.env-window/0.1-draft"`.
    pub contract_version: &'static str,
    /// Server evaluation UTC timestamp.
    pub server_time: String,
    /// Queried source identifier.
    pub source_id: String,
    /// `"airgradient"`.
    pub source_type: &'static str,
    /// Active source `binding_revision`.
    pub binding_revision: u32,
    /// Active source data provenance (`"LIVE"` or `"SYNTHETIC"`).
    pub data_mode: &'static str,
    /// Effective time basis (`"PROVIDER_OBSERVED"` if any sample used provider clock, else `"RECEIPT_ONLY"`).
    pub time_basis: &'static str,
    /// Active mapping contract version.
    pub mapping_version: &'static str,
    /// Normalized inclusive window start UTC timestamp.
    pub start_at: String,
    /// Normalized exclusive window end UTC timestamp.
    pub end_at: String,
    /// Always `"[start_at,end_at)"`.
    pub interval: &'static str,
    /// Configured polling interval in seconds.
    pub poll_interval_s: u32,
    /// Configured freshness threshold in seconds.
    pub stale_after_s: u32,
    /// Minimum required samples (`2`).
    pub min_samples: usize,
    /// Collection state summary.
    pub collection: EnvWindowCollectionDto,
    /// Ordered map of the 4 PTDS metrics (`temperature`, `humidity`, `co2`, `pm2_5`).
    pub metrics: Map<String, Value>,
}

/// Evaluates `GET /api/v1/environment/window` over `store` in half-open interval `[start_at, end_at)`.
///
/// # Errors
/// - [`CoreError::InvalidWindowParams`] (`HTTP 400`) if `start_at`/`end_at` are missing, invalid RFC 3339, or `start_at >= end_at`.
/// - [`CoreError::WindowTooLarge`] (`HTTP 422`) if `end_at - start_at > 2 hours`.
/// - [`CoreError::WindowInFuture`] (`HTTP 422`) if `end_at > now + 5s`.
/// - [`CoreError::Storage`] (`HTTP 500`) on store failure.
pub fn build_environment_window(
    store: &dyn ReadOnlyStore,
    cfg: &NodeConfig,
    query: EnvWindowQuery,
    now: UtcTimestamp,
) -> Result<EnvWindowDto, CoreError> {
    let Some(start_raw) = query.start_at.as_deref().filter(|s| !s.trim().is_empty()) else {
        return Err(CoreError::InvalidWindowParams {
            detail: "start_at and end_at query parameters are required.".to_owned(),
        });
    };
    let Some(end_raw) = query.end_at.as_deref().filter(|s| !s.trim().is_empty()) else {
        return Err(CoreError::InvalidWindowParams {
            detail: "start_at and end_at query parameters are required.".to_owned(),
        });
    };

    let start_ts = UtcTimestamp::parse_rfc3339_strict(start_raw).map_err(|_| {
        CoreError::InvalidWindowParams {
            detail: "start_at must be strictly before end_at and formatted in ISO-8601 UTC."
                .to_owned(),
        }
    })?;
    let end_ts = UtcTimestamp::parse_rfc3339_strict(end_raw).map_err(|_| {
        CoreError::InvalidWindowParams {
            detail: "start_at must be strictly before end_at and formatted in ISO-8601 UTC."
                .to_owned(),
        }
    })?;

    if start_ts >= end_ts {
        return Err(CoreError::InvalidWindowParams {
            detail: "start_at must be strictly before end_at and formatted in ISO-8601 UTC."
                .to_owned(),
        });
    }

    let span_ms = end_ts.signed_millis_since(start_ts);
    if span_ms > ENV_WINDOW_MAX_SPAN_MS {
        return Err(CoreError::WindowTooLarge);
    }

    if end_ts.signed_millis_since(now) > ENV_WINDOW_FUTURE_SKEW_TOLERANCE_MS {
        return Err(CoreError::WindowInFuture);
    }

    let requested_source_label = query
        .source_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(cfg.source.source_id.as_str())
        .to_owned();

    // Alias "airgradient" or exact configured `cfg.source.source_id` to the active AirGradient source.
    let target_source: Option<&SourceId> = if requested_source_label == "airgradient"
        || requested_source_label == cfg.source.source_id.as_str()
    {
        Some(&cfg.source.source_id)
    } else {
        None
    };

    let provenance = cfg.source.mode.provenance();
    let stale_after_ms = i64::from(cfg.stale_after_s) * 1_000;
    let mut metrics_map = Map::with_capacity(PTDS_WINDOW_METRICS.len());
    let mut distinct_observed_ts = std::collections::BTreeSet::new();
    let mut any_provider_observed = false;

    for mid in PTDS_WINDOW_METRICS {
        let spec = mid.spec();
        let rows = match target_source {
            Some(src_id) => store.window_observations(
                &cfg.room_id,
                src_id,
                mid,
                start_ts,
                end_ts,
                provenance,
            )?,
            None => Vec::new(),
        };

        let mut observed_vals: Vec<(UtcTimestamp, f64)> = Vec::new();
        let mut excluded_count = 0usize;
        for row in &rows {
            if row.time.time_basis() == TimeBasis::ProviderObserved {
                any_provider_observed = true;
            }
            match row.reading.observed_value() {
                Some(fin) => {
                    let eff = row.time.effective_at();
                    distinct_observed_ts.insert(eff);
                    observed_vals.push((eff, fin.get()));
                }
                None => excluded_count = excluded_count.saturating_add(1),
            }
        }

        let sample_count = observed_vals.len();
        let first_ts = observed_vals.first().map(|(t, _)| *t);
        let last_ts = observed_vals.last().map(|(t, _)| *t);

        let (mean, status) = if sample_count >= ENV_WINDOW_MIN_SAMPLES {
            let sum: f64 = observed_vals.iter().map(|(_, v)| *v).sum();
            let avg = ((sum / (sample_count as f64)) * 100.0).round() / 100.0;
            let first_gap_ms = first_ts.map_or(i64::MAX, |f| f.signed_millis_since(start_ts));
            let last_gap_ms = last_ts.map_or(i64::MAX, |l| end_ts.signed_millis_since(l));
            let st = if first_gap_ms > stale_after_ms || last_gap_ms > stale_after_ms {
                "STALE"
            } else {
                "CURRENT"
            };
            (Some(avg), st)
        } else if sample_count == 1 {
            (None, "INSUFFICIENT_DATA")
        } else {
            (None, "NO_DATA")
        };

        let summary = EnvWindowMetricSummaryDto {
            unit: spec.unit,
            provider_field: spec.provider_field.unwrap_or(spec.wire_id),
            mean,
            sample_count,
            excluded_count,
            first_sample_at: first_ts.map(UtcTimestamp::to_rfc3339_millis_z),
            last_sample_at: last_ts.map(UtcTimestamp::to_rfc3339_millis_z),
            status,
        };
        metrics_map.insert(
            spec.wire_id.to_owned(),
            serde_json::to_value(summary).map_err(|e| CoreError::Storage(e.to_string()))?,
        );
    }

    let mapping_version = match cfg.source.protocol {
        SouthboundProtocol::Http => AG_LOCAL_MAPPING_VERSION,
        SouthboundProtocol::Mqtt => AG_MQTT_MAPPING_VERSION,
    };

    let observed_total = distinct_observed_ts.len();

    Ok(EnvWindowDto {
        contract_version: ENV_WINDOW_CONTRACT_VERSION,
        server_time: now.to_rfc3339_millis_z(),
        source_id: requested_source_label,
        source_type: "airgradient",
        binding_revision: cfg.source.binding_revision.get(),
        data_mode: provenance.as_sql_str(),
        time_basis: if any_provider_observed {
            "PROVIDER_OBSERVED"
        } else {
            "RECEIPT_ONLY"
        },
        mapping_version,
        start_at: start_ts.to_rfc3339_millis_z(),
        end_at: end_ts.to_rfc3339_millis_z(),
        interval: "[start_at,end_at)",
        poll_interval_s: cfg.poll_interval_s,
        stale_after_s: cfg.stale_after_s,
        min_samples: ENV_WINDOW_MIN_SAMPLES,
        collection: EnvWindowCollectionDto {
            state: if observed_total > 0 {
                "CONNECTED"
            } else {
                "NO_DATA"
            },
            samples_total: observed_total,
        },
        metrics: metrics_map,
    })
}
