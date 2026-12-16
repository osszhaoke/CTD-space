//! # `ctds-ledger` (Tier 1 — Deterministic Canonical Serialization & Evidence Chain)
//!
//! Cryptographic determinism, strict JSON parsing, natural-key `EventId` derivation,
//! and hash-chained evidence verification for **CTDS**.
//!
//! ## Domain Invariants
//! 1. **Canonical Determinism (RFC 8785 JCS)**: Every ledger hash and signature input is
//!    produced via deterministic UTF-16 code-unit key ordering and ECMAScript number
//!    formatting; unordered map iteration (`HashMap`) is never hashed directly.
//! 2. **Strict Ingress JSON**: Duplicate object keys and non-finite numbers (`NaN`,
//!    `Infinity`, `-Infinity`) are rejected prior to deserialization.
//! 3. **Natural-Key Idempotency**: Observation `EventId` digests derive strictly from
//!    `(source_id, natural_key, metric_wire_id)` without random attempt nonces.

#![deny(unsafe_code)]

pub mod chain;
pub mod error;
pub mod jcs;
pub mod natural_key;
pub mod signer;
pub mod strict_json;

pub use chain::{
    compute_observations_root_hash, verify_evidence_chain, EvidenceChainEntry,
    EVIDENCE_CHAIN_SCHEMA,
};
pub use error::LedgerError;
pub use jcs::{
    canonicalize_jcs, canonicalize_jcs_value, hash_jcs_value, parse_strict_and_canonicalize_jcs,
};
pub use natural_key::{derive_event_id, NaturalEventKey, ScopeHash12, Sha256Digest};
pub use signer::{
    verify_ed25519_digest, Ed25519MemorySigner, EvidenceSigner, EVIDENCE_SIGNATURE_DOMAIN,
};
pub use strict_json::{parse_strict_json, parse_strict_json_with_depth, DEFAULT_MAX_JSON_DEPTH};

/// Architectural DAG tier of `ctds-ledger`.
pub const DAG_TIER: u8 = 1;

/// All-zero 64-hex genesis hash anchor for `evidence_chain` sequence 1.
pub const GENESIS_PREV_HASH_HEX: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// Verifies at runtime that `ctds-ledger` sits strictly above `ctds-types` in the DAG.
#[must_use]
pub const fn verify_dag_order() -> bool {
    DAG_TIER > ctds_types::DAG_TIER
}

#[cfg(test)]
mod tests {
    use ctds_types::{
        AttemptId, DataProvenance, FiniteF64, IngestionAttemptRecord, MetricId, ObservationRecord,
        ObservationTime, RoomId, SourceId, UtcTimestamp, ValueReading, AG_LOCAL_MAPPING_VERSION,
    };
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    #[test]
    fn ledger_tier_and_genesis_anchor_are_valid() {
        assert_eq!(DAG_TIER, 1);
        assert!(verify_dag_order());
        assert_eq!(GENESIS_PREV_HASH_HEX, Sha256Digest::GENESIS.to_hex());
    }

    #[test]
    fn strict_json_rejects_duplicate_keys_non_finite_oversized_and_trailing() {
        // Top-level duplicate key rejected
        let dup_top = br#"{"pm02": 12, "rco2": 450, "pm02": 99}"#;
        assert_eq!(
            parse_strict_json(dup_top, 1024),
            Err(LedgerError::DuplicateJsonKey {
                key: "pm02".to_owned()
            })
        );

        // Nested duplicate key inside array/object rejected
        let dup_nested = br#"{"items": [{"a": 1, "a": 2}]}"#;
        assert_eq!(
            parse_strict_json(dup_nested, 1024),
            Err(LedgerError::DuplicateJsonKey {
                key: "a".to_owned()
            })
        );

        // Non-finite constants rejected
        assert!(parse_strict_json(br#"{"pm02": NaN}"#, 1024).is_err());
        assert!(parse_strict_json(br#"{"pm02": Infinity}"#, 1024).is_err());
        assert!(parse_strict_json(br#"{"pm02": -Infinity}"#, 1024).is_err());

        // Oversized payload rejected before parsing
        assert_eq!(
            parse_strict_json(br#"{"pm02": 1}"#, 5),
            Err(LedgerError::PayloadTooLarge {
                actual: 11,
                limit: 5
            })
        );

        // Trailing garbage rejected
        assert!(parse_strict_json(br#"{"pm02": 1} {"extra": 2}"#, 1024).is_err());
    }

    #[test]
    fn rfc8785_jcs_number_and_utf16_key_order_vectors_match_spec() -> Result<(), LedgerError> {
        // RFC 8785 Appendix B raw JSON number formatting vectors
        let raw_numbers = br#"[0.0, -0.0, 4.50, 2e-3, 1e-6, 1e-7, 1e20, 1e21, 1E30, 333333333.33333329, 0.000000000000000000000000001]"#;
        let (_, jcs_bytes, _) = parse_strict_and_canonicalize_jcs(raw_numbers, 1024)?;
        let jcs =
            String::from_utf8(jcs_bytes).map_err(|e| LedgerError::InvalidJson(e.to_string()))?;
        assert_eq!(
            jcs,
            "[0,0,4.5,0.002,0.000001,1e-7,100000000000000000000,1e+21,1e+30,333333333.3333333,1e-27]"
        );

        // RFC 8785 §3.2.3 critical UTF-16 vs UTF-8 sorting proof:
        // U+10000 (UTF-16: 0xD800 0xDC00) MUST sort BEFORE U+E000 (UTF-16: 0xE000),
        // even though in UTF-8 bytes U+E000 (0xEE...) < U+10000 (0xF0...)!
        let utf16_obj = json!({
            "\u{E000}": "bmp-private",
            "\u{10000}": "supplementary",
            "\r": "cr",
            "a": 1
        });
        let jcs_obj = String::from_utf8(canonicalize_jcs_value(&utf16_obj)?)
            .map_err(|e| LedgerError::InvalidJson(e.to_string()))?;
        assert_eq!(
            jcs_obj,
            "{\"\\r\":\"cr\",\"a\":1,\"\u{10000}\":\"supplementary\",\"\u{E000}\":\"bmp-private\"}"
        );
        Ok(())
    }

    #[test]
    fn natural_key_event_id_is_deterministic_and_attempt_independent() -> Result<(), LedgerError> {
        let src = SourceId::try_new("ag-room-01")?;
        let ts = UtcTimestamp::parse_rfc3339_strict("2026-11-08T06:00:00Z")?;
        let scope = ScopeHash12::derive("ag-cloud", "987654");
        let key = NaturalEventKey::ProviderTimestamped {
            scope,
            observed_at: ts,
        };

        let (id1, ident1) = derive_event_id(&src, &key, MetricId::Pm25);
        let (id2, ident2) = derive_event_id(&src, &key, MetricId::Pm25);
        let (id_co2, _) = derive_event_id(&src, &key, MetricId::Co2);

        assert_eq!(id1, id2);
        assert_eq!(ident1, ident2);
        assert!(!id1.is_legacy_short_digest());
        assert_eq!(id1.as_str().len(), 64);
        assert_ne!(id1, id_co2);
        Ok(())
    }

    #[test]
    fn evidence_chain_verifies_ed25519_and_detects_any_mutation() -> Result<(), LedgerError> {
        let signer = Ed25519MemorySigner::from_seed_bytes(&[7u8; 32]);
        let pk = signer.public_key_bytes();
        let src = SourceId::try_new("ag-room-01")?;
        let room = RoomId::try_new("demo-room-01")?;
        let t1 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T08:00:00Z")?;
        let t2 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T08:01:00Z")?;

        let key1 = NaturalEventKey::LocalReceipt {
            protocol_tag: "http-local",
            receipt_ms: t1.as_unix_millis(),
        };
        let (ev_pm, ident_pm) = derive_event_id(&src, &key1, MetricId::Pm25);
        let (ev_co2, ident_co2) = derive_event_id(&src, &key1, MetricId::Co2);

        let obs_pm = ObservationRecord {
            event_id: ev_pm,
            source_id: src.clone(),
            room_id: room.clone(),
            metric_id: MetricId::Pm25,
            reading: ValueReading::Observed(FiniteF64::try_new(11.5)?),
            unit: MetricId::Pm25.spec().unit.to_owned(),
            time: ObservationTime::ReceiptOnly {
                gateway_received_at: t1,
            },
            mapping_version: AG_LOCAL_MAPPING_VERSION.to_owned(),
            data_provenance: DataProvenance::Live,
            source_event_identity: Some(ident_pm),
            revision: 1,
        };
        let obs_co2 = ObservationRecord {
            event_id: ev_co2,
            source_id: src.clone(),
            room_id: room,
            metric_id: MetricId::Co2,
            reading: ValueReading::Observed(FiniteF64::try_new(512.0)?),
            unit: MetricId::Co2.spec().unit.to_owned(),
            time: ObservationTime::ReceiptOnly {
                gateway_received_at: t1,
            },
            mapping_version: AG_LOCAL_MAPPING_VERSION.to_owned(),
            data_provenance: DataProvenance::Live,
            source_event_identity: Some(ident_co2),
            revision: 1,
        };

        // Order independence of observations_root_hash
        let root_ab = compute_observations_root_hash(&[obs_pm.clone(), obs_co2.clone()])?;
        let root_ba = compute_observations_root_hash(&[obs_co2.clone(), obs_pm.clone()])?;
        assert_eq!(root_ab, root_ba);

        let att1 = IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-0001")?,
            source_id: src.clone(),
            request_started_at: t1,
            response_received_at: Some(t1),
            outcome: "OK".to_owned(),
            http_status: Some(200),
            payload_sha256: None,
            data_provenance: DataProvenance::Live,
            observations_written: 2,
        };
        let att2 = IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-0002")?,
            source_id: src,
            request_started_at: t2,
            response_received_at: None,
            outcome: "NO_CONNECTION".to_owned(),
            http_status: None,
            payload_sha256: None,
            data_provenance: DataProvenance::Live,
            observations_written: 0,
        };

        let e1 = EvidenceChainEntry::build_next(
            0,
            Sha256Digest::GENESIS,
            &att1,
            &[obs_pm, obs_co2],
            Some(Sha256Digest::hash_bytes(b"{\"pm02\":11.5}")),
            t1,
            Some(&signer),
        )?;
        let e2 = EvidenceChainEntry::build_next(
            e1.seq,
            e1.entry_hash,
            &att2,
            &[],
            None,
            t2,
            Some(&signer),
        )?;

        let chain = vec![e1, e2];
        verify_evidence_chain(&chain, Some(&pk))?;

        // Tamper outcome on seq 1 -> EntryHashMismatch
        let mut tampered_outcome = chain.clone();
        if let Some(first) = tampered_outcome.first_mut() {
            first.outcome = "TAMPERED".to_owned();
        }
        assert!(matches!(
            verify_evidence_chain(&tampered_outcome, Some(&pk)),
            Err(LedgerError::EntryHashMismatch { seq: 1, .. })
        ));

        // Flip 1 bit of signature on seq 2 -> InvalidSignature
        let mut tampered_sig = chain;
        if let Some(second) = tampered_sig.get_mut(1) {
            if let Some(ref mut sig) = second.ed25519_signature {
                if let Some(b0) = sig.first_mut() {
                    *b0 ^= 0x01;
                }
            }
        }
        assert!(matches!(
            verify_evidence_chain(&tampered_sig, Some(&pk)),
            Err(LedgerError::InvalidSignature { seq: 2, .. })
        ));
        Ok(())
    }

    proptest! {
        #[test]
        fn prop_jcs_hash_is_key_insertion_order_invariant(
            entries in proptest::collection::btree_map("[a-zA-Z0-9_]{1,12}", -1_000_000_i64..1_000_000_i64, 1..20)
        ) {
            let mut forward = serde_json::Map::new();
            for (k, v) in &entries {
                forward.insert(k.clone(), serde_json::Value::from(*v));
            }
            let mut reverse = serde_json::Map::new();
            for (k, v) in entries.iter().rev() {
                reverse.insert(k.clone(), serde_json::Value::from(*v));
            }

            let bytes_fwd = canonicalize_jcs_value(&serde_json::Value::Object(forward))
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let bytes_rev = canonicalize_jcs_value(&serde_json::Value::Object(reverse))
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(&bytes_fwd, &bytes_rev);

            // Output of JCS must itself parse cleanly under strict_json and re-canonicalize identically
            let (_, roundtrip_bytes, _) = parse_strict_and_canonicalize_jcs(&bytes_fwd, 65536)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(bytes_fwd, roundtrip_bytes);
        }

        #[test]
        fn prop_jcs_finite_float_roundtrips_strict_json(x in proptest::num::f64::NORMAL) {
            let num = serde_json::Number::from_f64(x)
                .ok_or_else(|| TestCaseError::fail("expected finite f64"))?;
            let jcs = canonicalize_jcs_value(&serde_json::Value::Number(num))
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let reparsed = parse_strict_json(&jcs, 256)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let back = reparsed.as_f64().ok_or_else(|| TestCaseError::fail("expected number"))?;
            prop_assert_eq!(back.to_bits(), if x.to_bits() == (-0.0_f64).to_bits() { 0.0_f64.to_bits() } else { x.to_bits() });
        }
    }
}
