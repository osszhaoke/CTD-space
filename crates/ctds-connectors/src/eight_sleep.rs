//! Read-only non-biometric bed microenvironment normalizer, synthetic bundle generator,
//! and feature-gated (`#[cfg(feature = "eight-sleep")]`) live API connector.
//!
//! ## Five Key Engineering Fixes (`[AMBIGUITY-03] = A`)
//! 1. **Zero Personal Biometrics**: `heartRate`, `hrv`, and `respiratoryRate` are scrubbed at ingress
//!    and absent from [`ALL_BED_MICROENV_METRICS`]; only the 14 thermal & adjustable-base posture
//!    metrics are normalized.
//! 2. **OAuth `HTTP 400` -> `AuthPaused`**: Token endpoint `HTTP 400` (`invalid_grant`/`invalid_client`),
//!    `401`, and `403` map directly to [`ConnectorError::AuthRejected`], eliminating the historical
//!    `400 -> 5m -> 429 -> 60m` infinite retry storm.
//! 3. **Strict Own-Side `userId` Match**: Never falls back to `"left"` when `user_id` fails to match
//!    `leftUserId` or `rightUserId` on a shared device.
//! 4. **Natural-Key Idempotency & Honest Timestamps**: Trend points (`tempRoomC`) and session summaries
//!    (`mean(tempBedC)`) derive deterministic `ProviderTimestamped` / `SessionWindow` natural keys
//!    with `ObservationTime::ProviderObserved`, preventing 60-second duplicate row inflation.
//! 5. **Zero Hardcoded OAuth Secrets**: Third-party OAuth `client_id` / `client_secret` constants
//!    are never embedded in source code; live OAuth exchange requires operator-supplied credentials
//!    or an active `bearer_token` in private `0600` `config.json`.

use ctds_core::{AppendReceipt, Clock, LedgerWriter, NodeConfig};
use ctds_governance::{assert_no_forbidden_fields, sanitize_provider_value};
use ctds_ledger::{derive_event_id, hash_jcs_value, NaturalEventKey, ScopeHash12, Sha256Digest};
use ctds_types::{
    heating_level_to_celsius, DataProvenance, FiniteF64, IngestionAttemptRecord, InvalidReason,
    MetricId, ObservationRecord, ObservationTime, RoomId, SourceId, UtcTimestamp, ValueReading,
    ALL_BED_MICROENV_METRICS, BED_MICROENV_MAPPING_VERSION,
};
use serde_json::{json, Value};

use crate::ag_http::next_attempt_id;
use crate::error::ConnectorError;

/// Raw API bundle carrying the 4 read-only bed microenvironment JSON documents.
#[derive(Debug, Clone)]
pub struct BedRawBundle {
    /// `/users/{uid}/trends` document.
    pub trends_doc: Value,
    /// `/users/{uid}/temperature` document (`app-api`).
    pub temp_doc: Value,
    /// `/devices/{did}` document (`client-api`).
    pub device_doc: Value,
    /// Optional `/users/{uid}/base` document (`None` if pod has no adjustable base).
    pub base_doc: Option<Value>,
    /// Bound own-account `userId` for strict single-side resolution (`None` if unconfigured).
    pub own_user_id: Option<String>,
}

/// Sanitized, normalized 14-metric bed microenvironment batch.
#[derive(Debug, Clone)]
pub struct NormalizedBedBatch {
    /// 14 non-biometric `ObservationRecord`s with deterministic 64-hex `EventId`s.
    pub observations: Vec<ObservationRecord>,
    /// JCS SHA-256 digest of the privacy-sanitized bundle.
    pub sanitized_jcs_hash: Sha256Digest,
}

/// Generates a deterministic `SYNTHETIC` non-biometric bed microenvironment bundle for `now`.
#[must_use]
pub fn generate_synthetic_bed_bundle(now: UtcTimestamp, step_idx: u32) -> BedRawBundle {
    let base_ts = now.checked_add_secs(-600).unwrap_or(now);
    let mut rt_series = Vec::with_capacity(11);
    let mut bed_series = Vec::with_capacity(11);

    for i in 0_i64..11_i64 {
        let pt_ts = base_ts.checked_add_secs(i * 60).unwrap_or(now);
        let iso = pt_ts.to_rfc3339_millis_z();
        let rt = ((22.4 + ((i % 3) as f64) * 0.1) * 10.0).round() / 10.0;
        let bt = ((26.0 + (((i + i64::from(step_idx)) % 4) as f64) * 0.2) * 10.0).round() / 10.0;
        rt_series.push(json!([iso, rt]));
        bed_series.push(json!([iso, bt]));
    }

    let day_str = now
        .to_rfc3339_millis_z()
        .get(..10)
        .unwrap_or("2026-11-08")
        .to_owned();

    BedRawBundle {
        trends_doc: json!({
            "days": [{
                "day": day_str,
                "sessions": [{
                    "timeseries": {
                        "tempRoomC": rt_series,
                        "tempBedC": bed_series
                    }
                }]
            }]
        }),
        temp_doc: json!({
            "currentDeviceLevel": -17,
            "currentLevel": -17
        }),
        device_doc: json!({
            "result": {
                "leftUserId": "synthetic-user",
                "leftHeatingLevel": -17,
                "leftTargetHeatingLevel": -17,
                "leftNowHeating": true,
                "rightHeatingLevel": -42,
                "rightTargetHeatingLevel": -33,
                "rightNowHeating": false
            }
        }),
        base_doc: Some(json!({
            "left": {"torso": {"currentAngle": 10}, "leg": {"currentAngle": 5}},
            "right": {"torso": {"currentAngle": 0}, "leg": {"currentAngle": 0}}
        })),
        own_user_id: Some("synthetic-user".to_owned()),
    }
}

/// Sanitizes (stripping any biometric/forbidden fields) and normalizes a [`BedRawBundle`] into
/// 14 non-biometric [`ObservationRecord`]s.
///
/// # Errors
/// Returns [`ConnectorError`] if sanitization verification or JCS hashing fails.
pub fn normalize_bed_microenv_bundle(
    mut bundle: BedRawBundle,
    source_id: &SourceId,
    room_id: &RoomId,
    received_at: UtcTimestamp,
    provenance: DataProvenance,
) -> Result<NormalizedBedBatch, ConnectorError> {
    sanitize_provider_value(&mut bundle.trends_doc);
    sanitize_provider_value(&mut bundle.temp_doc);
    sanitize_provider_value(&mut bundle.device_doc);
    if let Some(ref mut b) = bundle.base_doc {
        sanitize_provider_value(b);
    }

    let mut combined = json!({
        "trends": &bundle.trends_doc,
        "temp": &bundle.temp_doc,
        "device": &bundle.device_doc,
        "base": &bundle.base_doc,
    });
    sanitize_provider_value(&mut combined);
    assert_no_forbidden_fields(&combined)?;
    let sanitized_jcs_hash = hash_jcs_value(&combined)?;

    let scope = ScopeHash12::derive(
        "bed-microenv",
        bundle.own_user_id.as_deref().unwrap_or(source_id.as_str()),
    );
    // Minute-bucketed local receipt key for device-level readings lacking provider timestamps
    let minute_bucket_ms = (received_at.as_unix_secs().div_euclid(60)) * 60_000;
    let device_nat_key = NaturalEventKey::LocalReceipt {
        protocol_tag: "bed-device",
        receipt_ms: minute_bucket_ms,
    };
    let receipt_time = ObservationTime::ReceiptOnly {
        gateway_received_at: received_at,
    };

    let dev_res = bundle
        .device_doc
        .get("result")
        .and_then(Value::as_object)
        .or_else(|| bundle.device_doc.as_object());
    let own_side = resolve_own_bed_side(dev_res, bundle.own_user_id.as_deref());

    let cur_dev_lvl = extract_level(&bundle.temp_doc, "currentDeviceLevel").or_else(|| {
        own_side
            .and_then(|sd| dev_res.and_then(|d| extract_map_level(d, &format!("{sd}HeatingLevel"))))
    });
    let tgt_dev_lvl = own_side
        .and_then(|sd| {
            dev_res.and_then(|d| extract_map_level(d, &format!("{sd}TargetHeatingLevel")))
        })
        .or_else(|| dev_res.and_then(|d| extract_map_level(d, "targetHeatingLevel")))
        .or_else(|| extract_level(&bundle.temp_doc, "currentLevel"));

    let sessions = latest_day_sessions(&bundle.trends_doc);
    let room_temp_pt = last_timeseries_point(sessions, "tempRoomC");
    let night_bed_pt = session_timeseries_mean(sessions, "tempBedC");

    let mut observations = Vec::with_capacity(ALL_BED_MICROENV_METRICS.len());
    for mid in ALL_BED_MICROENV_METRICS {
        let (reading, nat_key, obs_time) = match mid {
            MetricId::PodBedTempLevelC => (
                level_opt_to_reading(cur_dev_lvl, mid),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodTargetBedTempLevelC => (
                level_opt_to_reading(tgt_dev_lvl, mid),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodRoomTempC => match room_temp_pt {
                Some((ts, val)) => (
                    ValueReading::classify_numeric(val, mid),
                    NaturalEventKey::ProviderTimestamped {
                        scope: scope.clone(),
                        observed_at: ts,
                    },
                    ObservationTime::ProviderObserved {
                        provider_observed_at: ts,
                        gateway_received_at: received_at,
                    },
                ),
                None => (
                    ValueReading::NotProvided,
                    device_nat_key.clone(),
                    receipt_time,
                ),
            },
            MetricId::PodLeftBedTempLevelC => (
                level_opt_to_reading(
                    dev_res.and_then(|d| extract_map_level(d, "leftHeatingLevel")),
                    mid,
                ),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodLeftTargetTempLevelC => (
                level_opt_to_reading(
                    dev_res.and_then(|d| extract_map_level(d, "leftTargetHeatingLevel")),
                    mid,
                ),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodRightBedTempLevelC => (
                level_opt_to_reading(
                    dev_res.and_then(|d| extract_map_level(d, "rightHeatingLevel")),
                    mid,
                ),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodRightTargetTempLevelC => (
                level_opt_to_reading(
                    dev_res.and_then(|d| extract_map_level(d, "rightTargetHeatingLevel")),
                    mid,
                ),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodLeftHeatingActive => (
                extract_bool_flag_reading(dev_res, "leftNowHeating"),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodRightHeatingActive => (
                extract_bool_flag_reading(dev_res, "rightNowHeating"),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodNightMeasuredBedTempMeanC => match night_bed_pt {
                Some((win_end, mean_c)) => (
                    ValueReading::classify_numeric(mean_c, mid),
                    NaturalEventKey::SessionWindow {
                        scope: scope.clone(),
                        window_end: win_end,
                    },
                    ObservationTime::ProviderObserved {
                        provider_observed_at: win_end,
                        gateway_received_at: received_at,
                    },
                ),
                None => (
                    ValueReading::NotProvided,
                    device_nat_key.clone(),
                    receipt_time,
                ),
            },
            MetricId::PodLeftTorsoAngleDeg => (
                extract_base_angle_reading(bundle.base_doc.as_ref(), "left", "torso", mid),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodLeftLegAngleDeg => (
                extract_base_angle_reading(bundle.base_doc.as_ref(), "left", "leg", mid),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodRightTorsoAngleDeg => (
                extract_base_angle_reading(bundle.base_doc.as_ref(), "right", "torso", mid),
                device_nat_key.clone(),
                receipt_time,
            ),
            MetricId::PodRightLegAngleDeg => (
                extract_base_angle_reading(bundle.base_doc.as_ref(), "right", "leg", mid),
                device_nat_key.clone(),
                receipt_time,
            ),
            _ => continue,
        };

        let (event_id, identity) = derive_event_id(source_id, &nat_key, mid);
        observations.push(ObservationRecord {
            event_id,
            source_id: source_id.clone(),
            room_id: room_id.clone(),
            metric_id: mid,
            reading,
            unit: mid.spec().unit.to_owned(),
            time: obs_time,
            mapping_version: BED_MICROENV_MAPPING_VERSION.to_owned(),
            data_provenance: provenance,
            source_event_identity: Some(identity),
            revision: 1,
        });
    }

    Ok(NormalizedBedBatch {
        observations,
        sanitized_jcs_hash,
    })
}

/// Generates, normalizes, and persists one `SYNTHETIC` non-biometric bed microenvironment batch.
///
/// # Errors
/// Returns [`ConnectorError`] if normalization or `LedgerWriter` commit fails.
pub fn ingest_synthetic_bed_once(
    cfg: &NodeConfig,
    writer: &dyn LedgerWriter,
    clock: &dyn Clock,
    step_idx: u32,
) -> Result<AppendReceipt, ConnectorError> {
    let now = clock.now_utc();
    let bundle = generate_synthetic_bed_bundle(now, step_idx);
    let batch = normalize_bed_microenv_bundle(
        bundle,
        &cfg.bed_microenv.source_id,
        &cfg.room_id,
        now,
        DataProvenance::Synthetic,
    )?;
    let attempt_id = next_attempt_id("bed-syn", now)?;
    let attempt = IngestionAttemptRecord {
        attempt_id,
        source_id: cfg.bed_microenv.source_id.clone(),
        request_started_at: now,
        response_received_at: Some(now),
        outcome: "OK".to_owned(),
        http_status: Some(200),
        payload_sha256: Some(batch.sanitized_jcs_hash.to_hex()),
        data_provenance: DataProvenance::Synthetic,
        observations_written: u32::try_from(batch.observations.len()).unwrap_or(0),
    };
    Ok(writer.append_attempt_batch(attempt, batch.observations, Some(batch.sanitized_jcs_hash))?)
}

/// Strict own-side resolution: never guesses `"left"` when `own_user_id` fails to match
/// `leftUserId` or `rightUserId` on a device bound to other user IDs!
fn resolve_own_bed_side(
    dev_res: Option<&serde_json::Map<String, Value>>,
    own_user_id: Option<&str>,
) -> Option<&'static str> {
    let map = dev_res?;
    let left_uid = map.get("leftUserId").and_then(Value::as_str);
    let right_uid = map.get("rightUserId").and_then(Value::as_str);

    if let Some(uid) = own_user_id {
        if left_uid == Some(uid) {
            return Some("left");
        }
        if right_uid == Some(uid) {
            return Some("right");
        }
        // If either side has a userId and neither matched `own_user_id`, refuse to read partner's side!
        if left_uid.is_some() || right_uid.is_some() {
            return None;
        }
    }

    // Solo single-zone device lacking explicit per-side userIds
    if left_uid.is_none()
        && right_uid.is_none()
        && (map.contains_key("leftHeatingLevel") || map.contains_key("leftTargetHeatingLevel"))
    {
        return Some("left");
    }
    None
}

fn extract_level(doc: &Value, key: &str) -> Option<FiniteF64> {
    doc.as_object().and_then(|m| extract_map_level(m, key))
}

fn extract_map_level(map: &serde_json::Map<String, Value>, key: &str) -> Option<FiniteF64> {
    let v = map.get(key)?;
    if v.is_boolean() {
        return None;
    }
    let f = v.as_f64()?;
    FiniteF64::try_new(f).ok()
}

fn level_opt_to_reading(level: Option<FiniteF64>, metric: MetricId) -> ValueReading {
    match level {
        None => ValueReading::NotProvided,
        Some(lvl) => {
            let celsius = heating_level_to_celsius(lvl);
            ValueReading::classify_numeric(celsius.get(), metric)
        }
    }
}

fn extract_bool_flag_reading(
    dev_res: Option<&serde_json::Map<String, Value>>,
    key: &str,
) -> ValueReading {
    let Some(map) = dev_res else {
        return ValueReading::NotProvided;
    };
    match map.get(key) {
        None | Some(Value::Null) => ValueReading::NotProvided,
        Some(Value::Bool(true)) => {
            ValueReading::Observed(FiniteF64::try_new(1.0).unwrap_or(FiniteF64::ZERO))
        }
        Some(Value::Bool(false)) => ValueReading::Observed(FiniteF64::ZERO),
        Some(_) => ValueReading::Invalid(InvalidReason::NonNumericOrBool),
    }
}

fn extract_base_angle_reading(
    base_doc: Option<&Value>,
    side: &str,
    part: &str,
    metric: MetricId,
) -> ValueReading {
    let Some(base) = base_doc else {
        return ValueReading::NotProvided;
    };
    let val_opt = base
        .get(side)
        .and_then(|s| s.get(part))
        .and_then(|p| p.get("currentAngle"));
    match val_opt {
        None | Some(Value::Null) => ValueReading::NotProvided,
        Some(Value::Number(n)) => match n.as_f64() {
            Some(f) => ValueReading::classify_numeric(f, metric),
            None => ValueReading::Invalid(InvalidReason::NonFinite),
        },
        Some(_) => ValueReading::Invalid(InvalidReason::NonNumericOrBool),
    }
}

fn latest_day_sessions(trends_doc: &Value) -> &[Value] {
    trends_doc
        .get("days")
        .and_then(Value::as_array)
        .and_then(|days| days.iter().rev().find(|d| d.is_object()))
        .and_then(|day| day.get("sessions"))
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn last_timeseries_point(sessions: &[Value], key: &str) -> Option<(UtcTimestamp, f64)> {
    for sess in sessions.iter().rev() {
        let Some(seq) = sess
            .get("timeseries")
            .and_then(|t| t.get(key))
            .and_then(Value::as_array)
        else {
            continue;
        };
        let mut last_valid: Option<(UtcTimestamp, f64)> = None;
        for item in seq {
            let Some(pair) = item.as_array() else {
                continue;
            };
            let Some(ts_str) = pair.first().and_then(Value::as_str) else {
                continue;
            };
            let Some(val_num) = pair.get(1).and_then(Value::as_f64) else {
                continue;
            };
            if let Ok(ts) = UtcTimestamp::parse_rfc3339_strict(ts_str) {
                if val_num.is_finite() {
                    let rounded = (val_num * 10.0).round() / 10.0;
                    last_valid = Some((ts, rounded));
                }
            }
        }
        if last_valid.is_some() {
            return last_valid;
        }
    }
    None
}

fn session_timeseries_mean(sessions: &[Value], key: &str) -> Option<(UtcTimestamp, f64)> {
    for sess in sessions.iter().rev() {
        let Some(seq) = sess
            .get("timeseries")
            .and_then(|t| t.get(key))
            .and_then(Value::as_array)
        else {
            continue;
        };
        let mut sum = 0.0_f64;
        let mut count = 0_usize;
        let mut last_ts: Option<UtcTimestamp> = None;
        for item in seq {
            let Some(pair) = item.as_array() else {
                continue;
            };
            let Some(ts_str) = pair.first().and_then(Value::as_str) else {
                continue;
            };
            let Some(val_num) = pair.get(1).and_then(Value::as_f64) else {
                continue;
            };
            if let Ok(ts) = UtcTimestamp::parse_rfc3339_strict(ts_str) {
                if val_num.is_finite() {
                    sum += val_num;
                    count += 1;
                    last_ts = Some(ts);
                }
            }
        }
        if count > 0 {
            if let Some(end_ts) = last_ts {
                let mean = ((sum / (count as f64)) * 10.0).round() / 10.0;
                return Some((end_ts, mean));
            }
        }
    }
    None
}

// ================================================================================================
// Feature-gated Live Read-Only Bed Microenvironment Client (`--features eight-sleep`)
// ================================================================================================

/// Live read-only bed microenvironment client & OAuth session manager (compiled only under `eight-sleep`).
#[cfg(feature = "eight-sleep")]
pub mod live {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use ctds_core::{BedMicroenvSourceConfig, Clock, LedgerWriter, NodeConfig};
    use ctds_ledger::parse_strict_json;
    use ctds_types::{
        is_official_8slp_https_url, DataProvenance, IngestionAttemptRecord, SecretString,
        SourceDbStatus, UtcTimestamp,
    };
    use reqwest::Client;
    use serde_json::{json, Value};

    use super::{normalize_bed_microenv_bundle, BedRawBundle};
    use crate::ag_http::next_attempt_id;
    use crate::error::ConnectorError;
    use crate::tls::{
        classify_reqwest_error, parse_retry_after_header, read_bounded_body, BoundedBodyOutcome,
    };

    /// Default official client API base URL (`https://client-api.8slp.net/v1`).
    pub const DEFAULT_BED_CLIENT_API_URL: &str = "https://client-api.8slp.net/v1";
    /// Default official OAuth token endpoint (`https://auth-api.8slp.net/v1/tokens`).
    pub const DEFAULT_BED_AUTH_URL: &str = "https://auth-api.8slp.net/v1/tokens";
    /// Default official app API base URL (`https://app-api.8slp.net/v1`).
    pub const DEFAULT_BED_APP_API_URL: &str = "https://app-api.8slp.net/v1";
    /// Maximum response body size per bed microenvironment endpoint (`2 MiB`).
    pub const MAX_BED_API_BYTES: usize = 2 * 1024 * 1024;

    const DEVICE_FILTER_FIELDS: &str = "leftUserId,rightUserId,leftHeatingLevel,rightHeatingLevel,leftTargetHeatingLevel,rightTargetHeatingLevel,leftNowHeating,rightNowHeating";

    /// Mutable in-memory OAuth session state (always synchronized in memory before optional disk callback!).
    #[derive(Debug, Clone)]
    pub struct BedAuthSession {
        /// Active OAuth bearer token.
        pub bearer_token: Option<SecretString>,
        /// Active OAuth refresh token.
        pub refresh_token: Option<SecretString>,
        /// Token expiration Unix epoch seconds.
        pub token_expires_at: Option<i64>,
        /// Discovered or configured own-account `userId`.
        pub user_id: Option<SecretString>,
        /// Discovered or configured `deviceId`.
        pub device_id: Option<SecretString>,
    }

    /// Optional callback persisting refreshed OAuth tokens to private `0600` `config.json`.
    pub trait BedAuthStatePersister: Send + Sync {
        /// Persists updated `session` fields without blocking or panicking on failure.
        fn persist_auth_session(&self, session: &BedAuthSession);
    }

    /// Live read-only HTTP client for non-biometric bed microenvironment endpoints.
    pub struct BedMicroenvClient {
        http: Client,
        client_api_url: String,
        app_api_url: String,
        auth_url: String,
        timezone: String,
        email: Option<SecretString>,
        password: Option<SecretString>,
        client_id: Option<SecretString>,
        client_secret: Option<SecretString>,
        session: Mutex<BedAuthSession>,
        persister: Option<Arc<dyn BedAuthStatePersister>>,
    }

    impl std::fmt::Debug for BedMicroenvClient {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("BedMicroenvClient")
                .field("client_api_url", &self.client_api_url)
                .field("auth_url", &self.auth_url)
                .field("credentials", &"[REDACTED]")
                .finish()
        }
    }

    impl BedMicroenvClient {
        /// Constructs a validated `BedMicroenvClient` from [`BedMicroenvSourceConfig`].
        ///
        /// Enforces `https://*.8slp.net` domain restrictions unless `sandbox_mode` is `true`.
        ///
        /// # Errors
        /// Returns [`ConnectorError::InvalidConfig`] if any endpoint URL violates `*.8slp.net` HTTPS guards.
        pub fn from_config(
            http: Client,
            cfg: &BedMicroenvSourceConfig,
            app_api_override: Option<String>,
            persister: Option<Arc<dyn BedAuthStatePersister>>,
            sandbox_mode: bool,
        ) -> Result<Self, ConnectorError> {
            let client_api_url = cfg
                .base_url
                .as_deref()
                .unwrap_or(DEFAULT_BED_CLIENT_API_URL)
                .trim_end_matches('/')
                .to_owned();
            let auth_url = cfg
                .auth_url
                .as_deref()
                .unwrap_or(DEFAULT_BED_AUTH_URL)
                .to_owned();
            let app_api_url = app_api_override
                .as_deref()
                .or(cfg.base_url.as_deref())
                .unwrap_or(DEFAULT_BED_APP_API_URL)
                .trim_end_matches('/')
                .to_owned();

            if !sandbox_mode {
                for url in [&client_api_url, &auth_url, &app_api_url] {
                    if !is_official_8slp_https_url(url) {
                        return Err(ConnectorError::InvalidConfig {
                            reason: "bed microenvironment endpoints must use https://*.8slp.net",
                        });
                    }
                    let parsed =
                        reqwest::Url::parse(url).map_err(|_| ConnectorError::InvalidConfig {
                            reason: "bed microenvironment endpoint failed URL parsing",
                        })?;
                    let host_ok = parsed.host_str().is_some_and(|h| {
                        h.eq_ignore_ascii_case("8slp.net")
                            || h.to_ascii_lowercase().ends_with(".8slp.net")
                    });
                    if parsed.scheme() != "https"
                        || !parsed.username().is_empty()
                        || parsed.password().is_some()
                        || parsed.port().is_some()
                        || !host_ok
                        || parsed.as_str().contains('\\')
                    {
                        return Err(ConnectorError::InvalidConfig {
                            reason: "bed microenvironment endpoints must strictly target https://*.8slp.net",
                        });
                    }
                }
            }

            let session = BedAuthSession {
                bearer_token: cfg.bearer_token.clone(),
                refresh_token: cfg.refresh_token.clone(),
                token_expires_at: cfg.token_expires_at,
                user_id: cfg.user_id.clone(),
                device_id: cfg.device_id.clone(),
            };

            Ok(Self {
                http,
                client_api_url,
                app_api_url,
                auth_url,
                timezone: cfg.timezone.clone(),
                email: cfg.email.clone(),
                password: cfg.password.clone(),
                client_id: cfg.client_id.clone(),
                client_secret: cfg.client_secret.clone(),
                session: Mutex::new(session),
                persister,
            })
        }

        /// Returns a snapshot of the current in-memory [`BedAuthSession`].
        #[must_use]
        pub fn session_snapshot(&self) -> Option<BedAuthSession> {
            self.session.lock().ok().map(|g| g.clone())
        }

        /// Refreshes or acquires an OAuth bearer token, updating in-memory state immediately!
        ///
        /// **Critical Bug Fix**: OAuth `HTTP 400` (`invalid_grant`/`invalid_client`), `401`, and `403`
        /// immediately return [`ConnectorError::AuthRejected`] (`FailureAction::PauseSourceAuth`).
        ///
        /// # Errors
        /// Returns [`ConnectorError::AuthRejected`], [`ConnectorError::RateLimited`], or [`ConnectorError::Transport`].
        pub async fn refresh_or_authenticate(
            &self,
            now: UtcTimestamp,
        ) -> Result<SecretString, ConnectorError> {
            let (Some(ref cid), Some(ref csec)) = (&self.client_id, &self.client_secret) else {
                return Err(ConnectorError::AuthRejected {
                    reason:
                        "missing client_id/client_secret in private config for OAuth token exchange",
                });
            };

            let cur_refresh = self
                .session
                .lock()
                .ok()
                .and_then(|g| g.refresh_token.clone());

            // 1. Attempt `grant_type = refresh_token` if available
            if let Some(ref rtok) = cur_refresh {
                let body = json!({
                    "client_id": cid.expose_secret(),
                    "client_secret": csec.expose_secret(),
                    "grant_type": "refresh_token",
                    "refresh_token": rtok.expose_secret(),
                });
                match self.post_oauth_token(&body, now).await {
                    Ok(tok) => return Ok(tok),
                    Err(ConnectorError::RateLimited { retry_after }) => {
                        return Err(ConnectorError::RateLimited { retry_after });
                    }
                    Err(ConnectorError::Transport {
                        outcome_code,
                        detail,
                    }) => {
                        return Err(ConnectorError::Transport {
                            outcome_code,
                            detail,
                        });
                    }
                    Err(ConnectorError::AuthRejected { .. }) => {
                        // Refresh token rejected (400/401/403): fall through to password grant ONLY if email+password exist;
                        // if email+password are absent, fail immediately as AuthRejected!
                    }
                    Err(other) => return Err(other),
                }
            }

            // 2. Attempt `grant_type = password` if operator configured email + password
            let (Some(ref email), Some(ref pw)) = (&self.email, &self.password) else {
                return Err(ConnectorError::AuthRejected {
                    reason: "refresh_token rejected and email/password not configured",
                });
            };
            let body = json!({
                "client_id": cid.expose_secret(),
                "client_secret": csec.expose_secret(),
                "grant_type": "password",
                "username": email.expose_secret(),
                "password": pw.expose_secret(),
            });
            self.post_oauth_token(&body, now).await
        }

        async fn post_oauth_token(
            &self,
            payload: &Value,
            now: UtcTimestamp,
        ) -> Result<SecretString, ConnectorError> {
            let body_bytes =
                serde_json::to_vec(payload).map_err(|_| ConnectorError::InvalidPayload {
                    reason: "failed to serialize OAuth request JSON".to_owned(),
                })?;
            let resp = self
                .http
                .post(&self.auth_url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .header(reqwest::header::ACCEPT, "application/json")
                .body(body_bytes)
                .send()
                .await
                .map_err(classify_reqwest_error)?;

            let status = resp.status().as_u16();
            let retry_after = parse_retry_after_header(resp.headers());
            if matches!(status, 400 | 401 | 403) {
                return Err(ConnectorError::AuthRejected {
                    reason: "OAuth token endpoint rejected credentials (HTTP 400/401/403)",
                });
            }
            if status == 429 {
                return Err(ConnectorError::RateLimited { retry_after });
            }
            if status != 200 {
                return Err(ConnectorError::HttpStatus {
                    status,
                    is_oauth_token_endpoint: true,
                    is_optional_sub_endpoint: false,
                });
            }

            let bytes = match read_bounded_body(resp, MAX_BED_API_BYTES).await? {
                BoundedBodyOutcome::Bytes(b) => b,
                BoundedBodyOutcome::TooLarge => {
                    return Err(ConnectorError::PayloadTooLarge {
                        outcome_code: "TOO_LARGE",
                        max_bytes: MAX_BED_API_BYTES,
                    });
                }
            };
            let data = parse_strict_json(&bytes, MAX_BED_API_BYTES)?;
            let sess_obj = data.get("session");
            let tok_str = data
                .get("access_token")
                .or_else(|| data.get("token"))
                .or_else(|| sess_obj.and_then(|s| s.get("token")))
                .and_then(Value::as_str)
                .ok_or(ConnectorError::AuthRejected {
                    reason: "OAuth response lacked access_token",
                })?;
            let new_bearer = SecretString::new(tok_str)?;

            let new_refresh = data
                .get("refresh_token")
                .or_else(|| sess_obj.and_then(|s| s.get("refreshToken")))
                .and_then(Value::as_str)
                .and_then(|s| SecretString::new(s).ok());
            let expires_at = data
                .get("expires_in")
                .and_then(Value::as_i64)
                .map(|secs| now.as_unix_secs().saturating_add(secs));
            let uid = data
                .get("userId")
                .or_else(|| sess_obj.and_then(|s| s.get("userId")))
                .or_else(|| data.get("user_id"))
                .and_then(Value::as_str)
                .and_then(|s| SecretString::new(s).ok());

            let updated_snapshot = if let Ok(mut guard) = self.session.lock() {
                guard.bearer_token = Some(new_bearer.clone());
                if let Some(r) = new_refresh {
                    guard.refresh_token = Some(r);
                }
                if let Some(exp) = expires_at {
                    guard.token_expires_at = Some(exp);
                }
                if let Some(u) = uid {
                    guard.user_id = Some(u);
                }
                Some(guard.clone())
            } else {
                None
            };

            if let (Some(ref p), Some(ref snap)) = (&self.persister, &updated_snapshot) {
                p.persist_auth_session(snap);
            }
            Ok(new_bearer)
        }

        async fn get_authorized_json(
            &self,
            url: &str,
            now: UtcTimestamp,
            optional_endpoint: bool,
        ) -> Result<Value, ConnectorError> {
            let existing_tok = self
                .session
                .lock()
                .ok()
                .and_then(|g| g.bearer_token.clone());
            let bearer = match existing_tok {
                Some(t) => t,
                None => self.refresh_or_authenticate(now).await?,
            };

            match self.send_single_get(url, &bearer, optional_endpoint).await {
                Err(ConnectorError::AuthRejected { .. }) => {
                    // Single automatic refresh retry on 401 expiry
                    let refreshed = self.refresh_or_authenticate(now).await?;
                    self.send_single_get(url, &refreshed, optional_endpoint)
                        .await
                }
                other => other,
            }
        }

        async fn send_single_get(
            &self,
            url: &str,
            bearer: &SecretString,
            optional_endpoint: bool,
        ) -> Result<Value, ConnectorError> {
            let resp = self
                .http
                .get(url)
                .header(
                    reqwest::header::AUTHORIZATION,
                    format!("Bearer {}", bearer.expose_secret()),
                )
                .header(reqwest::header::ACCEPT, "application/json")
                .send()
                .await
                .map_err(classify_reqwest_error)?;

            let status = resp.status().as_u16();
            let retry_after = parse_retry_after_header(resp.headers());
            if status == 401 {
                return Err(ConnectorError::AuthRejected {
                    reason: "HTTP 401 Unauthorized",
                });
            }
            if status == 403 && !optional_endpoint {
                return Err(ConnectorError::AuthRejected {
                    reason: "HTTP 403 Forbidden",
                });
            }
            if status == 429 {
                return Err(ConnectorError::RateLimited { retry_after });
            }
            if status != 200 {
                return Err(ConnectorError::HttpStatus {
                    status,
                    is_oauth_token_endpoint: false,
                    is_optional_sub_endpoint: optional_endpoint,
                });
            }

            let raw = match read_bounded_body(resp, MAX_BED_API_BYTES).await? {
                BoundedBodyOutcome::Bytes(b) => b,
                BoundedBodyOutcome::TooLarge => {
                    return Err(ConnectorError::PayloadTooLarge {
                        outcome_code: "TOO_LARGE",
                        max_bytes: MAX_BED_API_BYTES,
                    });
                }
            };
            Ok(parse_strict_json(&raw, MAX_BED_API_BYTES)?)
        }

        /// Discovers or verifies the authenticated account's `(userId, deviceId)` via `/users/me`.
        ///
        /// # Errors
        /// Returns [`ConnectorError`] if authentication fails or `/users/me` lacks device metadata.
        pub async fn discover_ids(
            &self,
            now: UtcTimestamp,
        ) -> Result<(String, String), ConnectorError> {
            self.ensure_ids(now).await
        }

        async fn ensure_ids(&self, now: UtcTimestamp) -> Result<(String, String), ConnectorError> {
            let (cur_uid, cur_did) = self
                .session
                .lock()
                .ok()
                .map(|g| {
                    (
                        g.user_id.as_ref().map(|s| s.expose_secret().to_owned()),
                        g.device_id.as_ref().map(|s| s.expose_secret().to_owned()),
                    )
                })
                .unwrap_or((None, None));
            if let (Some(u), Some(d)) = (cur_uid.clone(), cur_did) {
                return Ok((u, d));
            }

            let me_url = format!("{}/users/me", self.client_api_url);
            let me_doc = self.get_authorized_json(&me_url, now, false).await?;
            let user_obj = me_doc.get("user").unwrap_or(&me_doc);
            let uid = match cur_uid {
                Some(u) => u,
                None => user_obj
                    .get("userId")
                    .or_else(|| user_obj.get("id"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| ConnectorError::InvalidPayload {
                        reason: "/users/me lacked userId".to_owned(),
                    })?
                    .to_owned(),
            };
            let did = user_obj
                .get("currentDeviceId")
                .and_then(Value::as_str)
                .or_else(|| {
                    user_obj
                        .get("devices")
                        .and_then(Value::as_array)
                        .and_then(|arr| arr.first())
                        .and_then(Value::as_str)
                })
                .ok_or_else(|| ConnectorError::InvalidPayload {
                    reason: "/users/me lacked currentDeviceId/devices".to_owned(),
                })?
                .to_owned();

            let snap = if let Ok(mut g) = self.session.lock() {
                g.user_id = SecretString::new(uid.clone()).ok();
                g.device_id = SecretString::new(did.clone()).ok();
                Some(g.clone())
            } else {
                None
            };
            if let (Some(ref p), Some(ref s)) = (&self.persister, &snap) {
                p.persist_auth_session(s);
            }
            Ok((uid, did))
        }

        /// Fetches the 4 read-only bed microenvironment endpoints (`trends`, `temperature`, `device`, optional `base`).
        ///
        /// # Errors
        /// Returns [`ConnectorError`] on auth failure, rate limit (`429`), transport error, or invalid payload.
        pub async fn fetch_raw_bundle(
            &self,
            now: UtcTimestamp,
        ) -> Result<BedRawBundle, ConnectorError> {
            let (uid, did) = self.ensure_ids(now).await?;
            let to_day = now
                .to_rfc3339_millis_z()
                .get(..10)
                .unwrap_or("2026-11-08")
                .to_owned();
            let from_ts = now.checked_add_secs(-3 * 86_400).unwrap_or(now);
            let from_day = from_ts
                .to_rfc3339_millis_z()
                .get(..10)
                .unwrap_or("2026-11-05")
                .to_owned();

            let trends_url = format!(
                "{}/users/{uid}/trends?tz={}&from={from_day}&to={to_day}&include-main=false&include-all-sessions=true&model-version=v2",
                self.client_api_url, self.timezone
            );
            let temp_url = format!("{}/users/{uid}/temperature", self.app_api_url);
            let dev_url = format!(
                "{}/devices/{did}?filter={DEVICE_FILTER_FIELDS}",
                self.client_api_url
            );
            let base_url = format!("{}/users/{uid}/base", self.app_api_url);

            let trends_doc = self.get_authorized_json(&trends_url, now, false).await?;
            let temp_doc = self.get_authorized_json(&temp_url, now, false).await?;
            let device_doc = self.get_authorized_json(&dev_url, now, false).await?;

            // Adjustable base is optional (pods without base return 404/403 -> degrade gracefully without failing poll!)
            let base_doc = match self.get_authorized_json(&base_url, now, true).await {
                Ok(doc) => Some(doc),
                Err(ConnectorError::AuthRejected { reason }) => {
                    return Err(ConnectorError::AuthRejected { reason });
                }
                Err(ConnectorError::RateLimited { retry_after }) => {
                    return Err(ConnectorError::RateLimited { retry_after });
                }
                Err(_) => None,
            };

            Ok(BedRawBundle {
                trends_doc,
                temp_doc,
                device_doc,
                base_doc,
                own_user_id: Some(uid),
            })
        }
    }

    /// Summary result of one live bed microenvironment poll round.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct BedPollResult {
        /// Outcome literal (`"OK"`, `"AUTH_REJECTED"`, `"RATE_LIMITED"`, `"HTTP_ERROR"`, `"NO_CONNECTION"`, `"TIMEOUT"`).
        pub outcome: &'static str,
        /// Optional HTTP status code.
        pub http_status: Option<u16>,
        /// Optional `Retry-After` duration on `HTTP 429`.
        pub retry_after: Option<Duration>,
        /// Newly inserted non-biometric observation rows.
        pub observations_inserted: u32,
    }

    /// Executes one live read-only bed microenvironment poll, updating `SourceDbStatus::AuthPaused`
    /// on `AUTH_REJECTED` (including OAuth `HTTP 400`).
    ///
    /// # Errors
    /// Returns [`ConnectorError`] only if `LedgerWriter` persistence fails.
    pub async fn poll_bed_microenv_live_once(
        client: &BedMicroenvClient,
        cfg: &NodeConfig,
        writer: &dyn LedgerWriter,
        clock: &dyn Clock,
    ) -> Result<BedPollResult, ConnectorError> {
        let started_at = clock.now_utc();
        let attempt_id = next_attempt_id("bed-live", started_at)?;

        match client.fetch_raw_bundle(started_at).await {
            Ok(bundle) => {
                let received_at = clock.now_utc();
                let batch = normalize_bed_microenv_bundle(
                    bundle,
                    &cfg.bed_microenv.source_id,
                    &cfg.room_id,
                    received_at,
                    DataProvenance::Live,
                )?;
                let attempt = IngestionAttemptRecord {
                    attempt_id,
                    source_id: cfg.bed_microenv.source_id.clone(),
                    request_started_at: started_at,
                    response_received_at: Some(received_at),
                    outcome: "OK".to_owned(),
                    http_status: Some(200),
                    payload_sha256: Some(batch.sanitized_jcs_hash.to_hex()),
                    data_provenance: DataProvenance::Live,
                    observations_written: u32::try_from(batch.observations.len()).unwrap_or(0),
                };
                let receipt = writer.append_attempt_batch(
                    attempt,
                    batch.observations,
                    Some(batch.sanitized_jcs_hash),
                )?;
                Ok(BedPollResult {
                    outcome: "OK",
                    http_status: Some(200),
                    retry_after: None,
                    observations_inserted: receipt.observations_inserted,
                })
            }
            Err(err) => {
                let received_at = clock.now_utc();
                let (outcome, http_status, retry_after) = match err {
                    ConnectorError::AuthRejected { .. } => ("AUTH_REJECTED", Some(401), None),
                    ConnectorError::RateLimited { retry_after } => {
                        ("RATE_LIMITED", Some(429), retry_after)
                    }
                    ConnectorError::HttpStatus { status, .. } => ("HTTP_ERROR", Some(status), None),
                    ConnectorError::PayloadTooLarge { .. } => ("TOO_LARGE", Some(200), None),
                    ConnectorError::Transport { outcome_code, .. } => (outcome_code, None, None),
                    _ => ("INVALID_PAYLOAD", Some(200), None),
                };
                let attempt = IngestionAttemptRecord {
                    attempt_id,
                    source_id: cfg.bed_microenv.source_id.clone(),
                    request_started_at: started_at,
                    response_received_at: Some(received_at),
                    outcome: outcome.to_owned(),
                    http_status,
                    payload_sha256: None,
                    data_provenance: DataProvenance::Live,
                    observations_written: 0,
                };
                writer.append_attempt_batch(attempt, Vec::new(), None)?;
                if outcome == "AUTH_REJECTED" {
                    writer.set_source_status(
                        &cfg.bed_microenv.source_id,
                        SourceDbStatus::AuthPaused,
                        received_at,
                    )?;
                }
                Ok(BedPollResult {
                    outcome,
                    http_status,
                    retry_after,
                    observations_inserted: 0,
                })
            }
        }
    }
}
