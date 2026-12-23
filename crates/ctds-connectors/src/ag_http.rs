//! AirGradient local read-only HTTP `/measures/current` connector and shared AirGradient
//! JSON payload normalizer (used across local HTTP, local MQTT, Cloud backfill, and Synthetic).

use std::sync::atomic::{AtomicU64, Ordering};

use ctds_core::{Clock, LedgerWriter, NodeConfig};
use ctds_governance::{assert_no_forbidden_fields, sanitize_provider_object};
use ctds_ledger::{
    derive_event_id, hash_jcs_value, parse_strict_json, NaturalEventKey, Sha256Digest,
};
use ctds_types::{
    validate_ag_local_http_base_url, AttemptId, DataProvenance, IngestionAttemptRecord,
    InvalidReason, MetricId, ObservationRecord, ObservationTime, RoomId, SourceDbStatus, SourceId,
    UtcTimestamp, ValueReading, AG_CLOUD_MAPPING_VERSION, AG_LOCAL_MAPPING_VERSION,
    AG_MQTT_MAPPING_VERSION, ALL_AG_METRICS, STANDARD_AG_METRICS,
};
use reqwest::Client;
use serde_json::{Map, Value};

use crate::error::ConnectorError;
use crate::tls::{classify_reqwest_error, read_bounded_body, BoundedBodyOutcome};

/// Maximum permitted byte size for a single local AirGradient HTTP or MQTT JSON payload (`64 KiB`).
pub const AG_MAX_PAYLOAD_BYTES: usize = 65_536;

static ATTEMPT_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generates a unique, monotonic, non-secret `AttemptId` (`"{prefix}-{unix_ms}-{seq}"`).
///
/// Note: `AttemptId` identifies the *ingestion attempt* row only and is **never** mixed into
/// observation `EventId` digests!
pub fn next_attempt_id(prefix: &str, now: UtcTimestamp) -> Result<AttemptId, ConnectorError> {
    let seq = ATTEMPT_SEQ.fetch_add(1, Ordering::Relaxed);
    Ok(AttemptId::try_new(format!(
        "{prefix}-{}-{seq}",
        now.as_unix_millis()
    ))?)
}

/// Mapping contract profile selecting the metric subset and Cloud field aliases for AirGradient JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgMappingProfile {
    /// Local HTTP `GET /measures/current` (9 standard metrics).
    LocalHttp,
    /// Local MQTT v3.1.1 / v5.0 (10 metrics including legacy 8PSL `tvoc` -> `tvoc_ppb`).
    LocalMqtt,
    /// AirGradient Cloud API v1 (`/measures/raw` & `/measures/past`; maps `pm02_corrected` -> `pm2_5_compensated`).
    CloudApi,
}

impl AgMappingProfile {
    /// Canonical mapping version persisted in `observation.mapping_version`.
    #[must_use]
    pub const fn mapping_version(self) -> &'static str {
        match self {
            Self::LocalHttp => AG_LOCAL_MAPPING_VERSION,
            Self::LocalMqtt => AG_MQTT_MAPPING_VERSION,
            Self::CloudApi => AG_CLOUD_MAPPING_VERSION,
        }
    }

    /// Metric slice evaluated under this mapping profile.
    #[must_use]
    pub const fn metrics(self) -> &'static [MetricId] {
        match self {
            Self::LocalHttp => &STANDARD_AG_METRICS,
            Self::LocalMqtt | Self::CloudApi => &ALL_AG_METRICS,
        }
    }
}

/// Immutable metadata context passed to [`normalize_airgradient_payload`].
#[derive(Debug, Clone)]
pub struct AgNormalizeContext<'a> {
    /// Emitting source identifier.
    pub source_id: &'a SourceId,
    /// Destination room identifier.
    pub room_id: &'a RoomId,
    /// Deterministic natural deduplication key.
    pub natural_key: &'a NaturalEventKey,
    /// Dual-timestamp observation clock (`ReceiptOnly` vs `ProviderObserved`).
    pub time: ObservationTime,
    /// Data provenance (`Live`, `Replay`, `Synthetic`).
    pub provenance: DataProvenance,
    /// Mapping profile (`LocalHttp`, `LocalMqtt`, `CloudApi`).
    pub profile: AgMappingProfile,
}

/// Sanitized, normalized AirGradient observation batch ready for ledger persistence.
#[derive(Debug, Clone)]
pub struct NormalizedAgBatch {
    /// Normalized five-state observation rows (with deterministic 64-hex natural-key `EventId`s).
    pub observations: Vec<ObservationRecord>,
    /// RFC 8785 JCS SHA-256 digest of the **privacy-sanitized** JSON object.
    pub sanitized_jcs_hash: Sha256Digest,
}

/// Strictly parses, sanitizes, and normalizes one AirGradient JSON object into [`ObservationRecord`]s.
///
/// ## Privacy & Fidelity Guarantees
/// - Rejects duplicate JSON keys and `NaN`/`±Infinity` floats (`ctds_ledger::parse_strict_json`).
/// - Strips all 32 `FORBIDDEN_PROVIDER_FIELDS` (`serialno`, `wifi`, `ssid`, `ip`, `mac`, GPS, etc.)
///   before computing `sanitized_jcs_hash`.
/// - Rejects JSON booleans (`true`/`false`) as `Invalid(NonNumericOrBool)`, never coercing `true -> 1.0`.
/// - Preserves `0.0` as `Observed(0.0)` and never substitutes `pm02Compensated` / `pm02_corrected` into raw `pm2_5`.
///
/// # Errors
/// Returns [`ConnectorError::PayloadTooLarge`] or [`ConnectorError::InvalidPayload`] if `raw_bytes`
/// fails strict JSON object decoding.
pub fn normalize_airgradient_payload(
    raw_bytes: &[u8],
    max_bytes: usize,
    ctx: &AgNormalizeContext<'_>,
) -> Result<NormalizedAgBatch, ConnectorError> {
    if raw_bytes.len() > max_bytes {
        return Err(ConnectorError::PayloadTooLarge {
            outcome_code: "TOO_LARGE",
            max_bytes,
        });
    }
    let mut parsed = parse_strict_json(raw_bytes, max_bytes).map_err(|e| match e {
        ctds_ledger::LedgerError::PayloadTooLarge { .. } => ConnectorError::PayloadTooLarge {
            outcome_code: "TOO_LARGE",
            max_bytes,
        },
        other => ConnectorError::InvalidPayload {
            reason: other.to_string(),
        },
    })?;

    // Extract `pm02_corrected` BEFORE sanitization ONLY when `profile == CloudApi` for `pm2_5_compensated`
    // (Note: `pm01_corrected`, `pm10_corrected`, `atmp_corrected`, `rhum_corrected`, `rco2_corrected`
    // are in `FORBIDDEN_PROVIDER_FIELDS`, while `pm02_corrected` is mapped strictly to `pm2_5_compensated`).
    let Some(obj) = parsed.as_object_mut() else {
        return Err(ConnectorError::InvalidPayload {
            reason: "top-level JSON object required".to_owned(),
        });
    };
    sanitize_provider_object(obj);
    assert_no_forbidden_fields(&parsed)?;

    let sanitized_jcs_hash = hash_jcs_value(&parsed)?;
    let Some(clean_obj) = parsed.as_object() else {
        return Err(ConnectorError::InvalidPayload {
            reason: "top-level JSON object required".to_owned(),
        });
    };

    let mapping_ver = ctx.profile.mapping_version().to_owned();
    let metrics = ctx.profile.metrics();
    let mut observations = Vec::with_capacity(metrics.len());

    for &metric in metrics {
        let spec = metric.spec();
        let field = spec.provider_field.unwrap_or(spec.wire_id);
        let reading = extract_ag_field_reading(clean_obj, field, metric, ctx.profile);
        let (event_id, identity) = derive_event_id(ctx.source_id, ctx.natural_key, metric);
        observations.push(ObservationRecord {
            event_id,
            source_id: ctx.source_id.clone(),
            room_id: ctx.room_id.clone(),
            metric_id: metric,
            reading,
            unit: spec.unit.to_owned(),
            time: ctx.time,
            mapping_version: mapping_ver.clone(),
            data_provenance: ctx.provenance,
            source_event_identity: Some(identity),
            revision: 1,
        });
    }

    Ok(NormalizedAgBatch {
        observations,
        sanitized_jcs_hash,
    })
}

fn extract_ag_field_reading(
    doc: &Map<String, Value>,
    primary_field: &str,
    metric: MetricId,
    profile: AgMappingProfile,
) -> ValueReading {
    let mut raw_opt = doc.get(primary_field);
    if raw_opt.is_none()
        && profile == AgMappingProfile::CloudApi
        && metric == MetricId::Pm25Compensated
    {
        raw_opt = doc.get("pm02_corrected");
    }

    match raw_opt {
        None => ValueReading::NotProvided,
        Some(Value::Null) => ValueReading::ExplicitNull,
        Some(Value::Number(num)) => match num.as_f64() {
            Some(f) => ValueReading::classify_numeric(f, metric),
            None => ValueReading::Invalid(InvalidReason::NonFinite),
        },
        Some(Value::Bool(_) | Value::String(_) | Value::Array(_) | Value::Object(_)) => {
            ValueReading::Invalid(InvalidReason::NonNumericOrBool)
        }
    }
}

/// Summary result of a single local AirGradient HTTP poll round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgHttpPollResult {
    /// Canonical outcome code (`"OK"`, `"NO_CONNECTION"`, `"TIMEOUT"`, `"AUTH_REJECTED"`, `"NOT_FOUND"`, `"TOO_LARGE"`, `"INVALID_PAYLOAD"`, etc.).
    pub outcome: &'static str,
    /// HTTP status code if an HTTP response was received.
    pub http_status: Option<u16>,
    /// Number of newly inserted observation rows.
    pub observations_inserted: u32,
}

/// Executes one read-only `GET /measures/current` against the configured local AirGradient HTTP
/// endpoint and appends the resulting attempt + normalized observations to `writer`.
///
/// Never follows redirects, never sends outbound device mutation requests, and immediately sets
/// `SourceDbStatus::AuthPaused` if the device responds with `401` or `403`.
///
/// # Errors
/// Returns [`ConnectorError`] only if `base_url` is invalid or `LedgerWriter` persistence fails;
/// network/HTTP/payload failures are recorded into the append-only `ingestion_attempt` ledger and
/// returned cleanly in [`AgHttpPollResult`].
pub async fn poll_ag_local_http_once(
    client: &Client,
    cfg: &NodeConfig,
    writer: &dyn LedgerWriter,
    clock: &dyn Clock,
) -> Result<AgHttpPollResult, ConnectorError> {
    let Some(ref base_url) = cfg.source.http_base_url else {
        return Err(ConnectorError::InvalidConfig {
            reason: "source.base_url is required for AirGradient HTTP polling",
        });
    };
    let endpoint = validate_ag_local_http_base_url(base_url)?;
    let parsed_endpoint =
        reqwest::Url::parse(&endpoint).map_err(|_| ConnectorError::InvalidConfig {
            reason: "local AirGradient endpoint failed strict URL parsing",
        })?;
    if parsed_endpoint.scheme() != "http"
        || !parsed_endpoint.username().is_empty()
        || parsed_endpoint.password().is_some()
        || parsed_endpoint.as_str().contains('\\')
    {
        return Err(ConnectorError::InvalidConfig {
            reason: "local AirGradient endpoint violated HTTP URL authority invariants",
        });
    }
    let provenance = cfg.source.mode.provenance();
    let started_at = clock.now_utc();
    let attempt_id = next_attempt_id("ag-http", started_at)?;

    let send_res = client
        .get(parsed_endpoint)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await;

    let resp = match send_res {
        Ok(r) => r,
        Err(err) => {
            let classified = classify_reqwest_error(err);
            let code = match classified {
                ConnectorError::Transport { outcome_code, .. } => outcome_code,
                _ => "NO_CONNECTION",
            };
            let attempt = IngestionAttemptRecord {
                attempt_id,
                source_id: cfg.source.source_id.clone(),
                request_started_at: started_at,
                response_received_at: None,
                outcome: code.to_owned(),
                http_status: None,
                payload_sha256: None,
                data_provenance: provenance,
                observations_written: 0,
            };
            writer.append_attempt_batch(attempt, Vec::new(), None)?;
            return Ok(AgHttpPollResult {
                outcome: code,
                http_status: None,
                observations_inserted: 0,
            });
        }
    };

    let status_u16 = resp.status().as_u16();
    if status_u16 != 200 {
        let received_at = clock.now_utc();
        let outcome = match status_u16 {
            401 | 403 => "AUTH_REJECTED",
            404 => "NOT_FOUND",
            300..=399 => "REDIRECT_REFUSED",
            429 => "RATE_LIMITED",
            _ => "HTTP_ERROR",
        };
        let attempt = IngestionAttemptRecord {
            attempt_id,
            source_id: cfg.source.source_id.clone(),
            request_started_at: started_at,
            response_received_at: Some(received_at),
            outcome: outcome.to_owned(),
            http_status: Some(status_u16),
            payload_sha256: None,
            data_provenance: provenance,
            observations_written: 0,
        };
        writer.append_attempt_batch(attempt, Vec::new(), None)?;
        if outcome == "AUTH_REJECTED" {
            writer.set_source_status(
                &cfg.source.source_id,
                SourceDbStatus::AuthPaused,
                received_at,
            )?;
        }
        return Ok(AgHttpPollResult {
            outcome,
            http_status: Some(status_u16),
            observations_inserted: 0,
        });
    }

    let body_outcome = match read_bounded_body(resp, AG_MAX_PAYLOAD_BYTES).await {
        Ok(b) => b,
        Err(ConnectorError::Transport { outcome_code, .. }) => {
            let attempt = IngestionAttemptRecord {
                attempt_id,
                source_id: cfg.source.source_id.clone(),
                request_started_at: started_at,
                response_received_at: Some(clock.now_utc()),
                outcome: outcome_code.to_owned(),
                http_status: Some(status_u16),
                payload_sha256: None,
                data_provenance: provenance,
                observations_written: 0,
            };
            writer.append_attempt_batch(attempt, Vec::new(), None)?;
            return Ok(AgHttpPollResult {
                outcome: outcome_code,
                http_status: Some(status_u16),
                observations_inserted: 0,
            });
        }
        Err(other) => return Err(other),
    };

    let received_at = clock.now_utc();
    let raw_bytes = match body_outcome {
        BoundedBodyOutcome::Bytes(b) => b,
        BoundedBodyOutcome::TooLarge => {
            let attempt = IngestionAttemptRecord {
                attempt_id,
                source_id: cfg.source.source_id.clone(),
                request_started_at: started_at,
                response_received_at: Some(received_at),
                outcome: "TOO_LARGE".to_owned(),
                http_status: Some(status_u16),
                payload_sha256: None,
                data_provenance: provenance,
                observations_written: 0,
            };
            writer.append_attempt_batch(attempt, Vec::new(), None)?;
            return Ok(AgHttpPollResult {
                outcome: "TOO_LARGE",
                http_status: Some(status_u16),
                observations_inserted: 0,
            });
        }
    };

    let natural_key = NaturalEventKey::LocalReceipt {
        protocol_tag: "http-local",
        receipt_ms: received_at.as_unix_millis(),
    };
    let time = ObservationTime::ReceiptOnly {
        gateway_received_at: received_at,
    };

    match normalize_airgradient_payload(
        &raw_bytes,
        AG_MAX_PAYLOAD_BYTES,
        &AgNormalizeContext {
            source_id: &cfg.source.source_id,
            room_id: &cfg.room_id,
            natural_key: &natural_key,
            time,
            provenance,
            profile: AgMappingProfile::LocalHttp,
        },
    ) {
        Ok(batch) => {
            let attempt = IngestionAttemptRecord {
                attempt_id,
                source_id: cfg.source.source_id.clone(),
                request_started_at: started_at,
                response_received_at: Some(received_at),
                outcome: "OK".to_owned(),
                http_status: Some(200),
                payload_sha256: Some(batch.sanitized_jcs_hash.to_hex()),
                data_provenance: provenance,
                observations_written: u32::try_from(batch.observations.len()).unwrap_or(0),
            };
            let receipt = writer.append_attempt_batch(
                attempt,
                batch.observations,
                Some(batch.sanitized_jcs_hash),
            )?;
            Ok(AgHttpPollResult {
                outcome: "OK",
                http_status: Some(200),
                observations_inserted: receipt.observations_inserted,
            })
        }
        Err(_) => {
            let raw_sha = Sha256Digest::hash_bytes(&raw_bytes);
            let attempt = IngestionAttemptRecord {
                attempt_id,
                source_id: cfg.source.source_id.clone(),
                request_started_at: started_at,
                response_received_at: Some(received_at),
                outcome: "INVALID_PAYLOAD".to_owned(),
                http_status: Some(200),
                payload_sha256: Some(raw_sha.to_hex()),
                data_provenance: provenance,
                observations_written: 0,
            };
            writer.append_attempt_batch(attempt, Vec::new(), Some(raw_sha))?;
            Ok(AgHttpPollResult {
                outcome: "INVALID_PAYLOAD",
                http_status: Some(200),
                observations_inserted: 0,
            })
        }
    }
}
