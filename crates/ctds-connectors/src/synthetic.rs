//! Deterministic synthetic AirGradient signal generator (`synthetic.py` parity).
//!
//! Compile-time provenance lock: every observation emitted by [`ingest_synthetic_ag_once`] is
//! unconditionally tagged [`DataProvenance::Synthetic`] and can never enter `LIVE` projections.

use ctds_core::{AppendReceipt, Clock, LedgerWriter, NodeConfig};
use ctds_ledger::NaturalEventKey;
use ctds_types::{DataProvenance, IngestionAttemptRecord, ObservationTime, UtcTimestamp};
use serde_json::{json, Value};

use crate::ag_http::{
    next_attempt_id, normalize_airgradient_payload, AgMappingProfile, AgNormalizeContext,
    AG_MAX_PAYLOAD_BYTES,
};
use crate::error::ConnectorError;

/// Test and demo signal scenarios matching `synthetic.body_at(t, case=...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyntheticCase {
    /// Normal sinusoidal indoor environmental readings.
    #[default]
    Observed,
    /// `pm02` set to exact `0` (verifies `Observed(0.0)` never collapses to null/missing).
    ZeroPm25,
    /// `pm02` set to explicit JSON `null` (`ExplicitNull`).
    NullPm25,
    /// `pm02` key omitted (`NotProvided`).
    AbsentPm25,
    /// `pm02` set to string `"high"` (`Invalid(NonNumericOrBool)`).
    InvalidPm25,
}

/// Generates deterministic AirGradient-shaped UTF-8 JSON bytes for timestamp `at` (`synthetic.body_at` parity).
///
/// Intentionally includes `"serialno"` and `"wifi"` so synthetic ingestion continuously exercises
/// the forbidden-field stripping boundary.
#[must_use]
pub fn generate_synthetic_ag_payload(at: UtcTimestamp, case: SyntheticCase) -> Vec<u8> {
    let s = (at.as_unix_millis() as f64) / 1_000.0;
    let round1 = |x: f64| (x * 10.0).round() / 10.0;
    let round2 = |x: f64| (x * 100.0).round() / 100.0;

    let mut doc = json!({
        "pm01": round1(4.0 + 2.0 * (s / 900.0).sin()),
        "pm02": round1(9.0 + 4.0 * (s / 1_200.0).sin()),
        "pm10": round1(12.0 + 5.0 * (s / 1_500.0).sin()),
        "pm02Compensated": round1(8.0 + 3.0 * (s / 1_200.0).sin()),
        "rco2": (620.0 + 180.0 * (s / 1_800.0).sin()) as i64,
        "atmp": round2(25.5 + 1.5 * (s / 3_600.0).sin()),
        "rhum": round1(55.0 + 8.0 * (s / 2_700.0).sin()),
        "tvocIndex": (100.0 + 30.0 * (s / 2_000.0).sin()) as i64,
        "noxIndex": 1,
        "serialno": "synthetic-not-a-device",
        "wifi": -50
    });

    if let Some(obj) = doc.as_object_mut() {
        match case {
            SyntheticCase::Observed => {}
            SyntheticCase::ZeroPm25 => {
                obj.insert("pm02".to_owned(), Value::from(0));
            }
            SyntheticCase::NullPm25 => {
                obj.insert("pm02".to_owned(), Value::Null);
            }
            SyntheticCase::AbsentPm25 => {
                obj.remove("pm02");
            }
            SyntheticCase::InvalidPm25 => {
                obj.insert("pm02".to_owned(), Value::from("high"));
            }
        }
    }

    serde_json::to_vec(&doc).unwrap_or_else(|_| b"{}".to_vec())
}

/// Generates, sanitizes, normalizes, and persists one `SYNTHETIC` AirGradient observation batch.
///
/// # Errors
/// Returns [`ConnectorError`] if normalization or `LedgerWriter` commit fails.
pub fn ingest_synthetic_ag_once(
    cfg: &NodeConfig,
    writer: &dyn LedgerWriter,
    clock: &dyn Clock,
    case: SyntheticCase,
) -> Result<AppendReceipt, ConnectorError> {
    let started_at = clock.now_utc();
    let payload = generate_synthetic_ag_payload(started_at, case);
    let received_at = clock.now_utc();
    let attempt_id = next_attempt_id("ag-syn", started_at)?;

    let natural_key = NaturalEventKey::LocalReceipt {
        protocol_tag: "synthetic",
        receipt_ms: received_at.as_unix_millis(),
    };
    let time = ObservationTime::ReceiptOnly {
        gateway_received_at: received_at,
    };

    let batch = normalize_airgradient_payload(
        &payload,
        AG_MAX_PAYLOAD_BYTES,
        &AgNormalizeContext {
            source_id: &cfg.source.source_id,
            room_id: &cfg.room_id,
            natural_key: &natural_key,
            time,
            provenance: DataProvenance::Synthetic,
            profile: AgMappingProfile::LocalHttp,
        },
    )?;

    let attempt = IngestionAttemptRecord {
        attempt_id,
        source_id: cfg.source.source_id.clone(),
        request_started_at: started_at,
        response_received_at: Some(received_at),
        outcome: "OK".to_owned(),
        http_status: Some(200),
        payload_sha256: Some(batch.sanitized_jcs_hash.to_hex()),
        data_provenance: DataProvenance::Synthetic,
        observations_written: u32::try_from(batch.observations.len()).unwrap_or(0),
    };

    Ok(writer.append_attempt_batch(attempt, batch.observations, Some(batch.sanitized_jcs_hash))?)
}
