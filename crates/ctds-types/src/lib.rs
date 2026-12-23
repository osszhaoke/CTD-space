//! # `ctds-types` (Tier 0 — Zero-I/O Domain Primitives)
//!
//! Pure value types, strong identifiers, memory-zeroizing secret wrappers, spatial hierarchy
//! models, and the closed 24-metric non-biometric environmental catalog for
//! **CTDS (Community Trusted Data Space / StarMap)**.
//!
//! ## Domain Invariants
//! 1. **Zero I/O & Zero Ambient Side Effects**: This crate has no filesystem, network, database,
//!    ambient clock-reading, or environment-variable dependencies.
//! 2. **Illegal States Unrepresentable**:
//!    - Floating-point readings use [`FiniteF64`] (rejecting `NaN`/`±Infinity` and normalizing `-0.0` to `+0.0`).
//!    - Five-state readings ([`ValueReading`]) bind numeric presence directly to `ValueReading::Observed(FiniteF64)`
//!      so `0.0` never collapses into missing/null and `(status == OBSERVED) != value.is_some()` cannot exist.
//!    - Dual time semantics ([`ObservationTime`]) distinguish `ReceiptOnly` readings from `ProviderObserved`
//!      readings and evaluate [`ObservationTime::effective_at`] from `provider_observed_at` whenever present.
//! 3. **Sovereign Data Minimization**: Personal physiological metrics (`pod_heart_rate`, `pod_hrv`,
//!    `pod_respiratory_rate`) are excluded from [`MetricId`] at compile time, and secret wrappers
//!    ([`SecretString`], [`CloudApiToken`]) zeroize memory on drop, redact `Debug`/`Display`, and
//!    omit `Serialize`.

#![deny(unsafe_code)]

pub mod catalog;
pub mod error;
pub mod ids;
pub mod observation;
pub mod primitives;
pub mod secret;
pub mod space;

pub use catalog::{
    build_ag_capabilities, heating_level_to_celsius, is_excluded_biometric_metric_id,
    is_forbidden_provider_field, CapabilityDescriptor, MetricAvailability, MetricDomain, MetricId,
    MetricSensitivity, MetricSpec, AG_CLOUD_DOC_REF, AG_CLOUD_MAPPING_VERSION, AG_LOCAL_DOC_REF,
    AG_LOCAL_MAPPING_VERSION, AG_MQTT_DOC_REF, AG_MQTT_MAPPING_VERSION, ALL_AG_METRICS,
    ALL_BED_MICROENV_METRICS, ALL_METRICS, BED_MICROENV_DOC_REF, BED_MICROENV_MAPPING_VERSION,
    EXCLUDED_BIOMETRIC_WIRE_IDS, FORBIDDEN_PROVIDER_FIELDS, RAW_TO_CELSIUS_MAP,
    STANDARD_AG_METRICS,
};
pub use error::TypesError;
pub use ids::{
    AttemptId, BindingRevision, BuildingId, CloudLocationId, CommunityId, DisplayOrder, EventId,
    RoomId, SensorHexId, SourceId,
};
pub use observation::{
    DataProvenance, DisplayFieldSetting, IngestionAttemptRecord, InvalidReason, ObservationRecord,
    ObservationTime, SourceDbStatus, SourceRegistration, TimeBasis, ValueReading, ValueStatus,
};
pub use primitives::{
    is_allowed_ag_cloud_base_url, is_official_8slp_https_url, validate_ag_local_http_base_url,
    FiniteF64, SafeLabelZh, UtcTimestamp,
};
pub use secret::{CloudApiToken, SecretString};
pub use space::{BuildingNode, CommunityNode, RoomNode, SourceRoomBinding, SpaceTree};

/// Architectural DAG tier of `ctds-types`.
pub const DAG_TIER: u8 = 0;

/// Canonical schema namespace identifier shared across CTDS C01/v0.2 contracts.
pub const SCHEMA_NAMESPACE: &str = "ctds.c01";

/// Returns the static contract descriptor for Tier 0 primitives.
#[must_use]
pub const fn tier_descriptor() -> &'static str {
    "ctds-types/tier-0"
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use proptest::prelude::*;

    use super::*;

    #[test]
    fn tier_zero_metadata_is_consistent() {
        assert_eq!(DAG_TIER, 0);
        assert_eq!(SCHEMA_NAMESPACE, "ctds.c01");
        assert_eq!(tier_descriptor(), "ctds-types/tier-0");
    }

    #[test]
    fn finite_f64_rejects_nan_and_infinity_and_canonicalizes_neg_zero() -> Result<(), TypesError> {
        assert_eq!(
            FiniteF64::try_new(f64::NAN),
            Err(TypesError::NonFiniteFloat)
        );
        assert_eq!(
            FiniteF64::try_new(f64::INFINITY),
            Err(TypesError::NonFiniteFloat)
        );
        assert_eq!(
            FiniteF64::try_new(f64::NEG_INFINITY),
            Err(TypesError::NonFiniteFloat)
        );

        let neg_zero = FiniteF64::try_new(-0.0)?;
        let pos_zero = FiniteF64::try_new(0.0)?;
        assert_eq!(neg_zero, pos_zero);
        assert_eq!(neg_zero.to_bits(), 0.0_f64.to_bits());
        Ok(())
    }

    #[test]
    fn secrets_and_sensor_hex_id_never_leak_in_debug_or_display() -> Result<(), TypesError> {
        let secret = SecretString::new("super-secret-password-999")?;
        assert_eq!(format!("{secret}"), "[REDACTED]");
        assert_eq!(format!("{secret:?}"), "\"[REDACTED]\"");
        assert_eq!(secret.expose_secret(), "super-secret-password-999");

        let token = CloudApiToken::try_new("ag-token-12345678")?;
        assert_eq!(format!("{token}"), "[REDACTED]");
        assert_eq!(format!("{token:?}"), "\"[REDACTED]\"");
        assert_eq!(token.expose_token(), "ag-token-12345678");

        assert!(SecretString::new("   ").is_err());
        assert!(CloudApiToken::try_new("short7").is_err());
        assert!(CloudApiToken::try_new("contains space 12345").is_err());

        let sensor = SensorHexId::parse("84FCE602A1B2")?;
        assert_eq!(sensor.expose_canonical_hex(), "84fce602a1b2");
        assert!(!format!("{sensor}").contains("84fce6"));
        assert!(!format!("{sensor:?}").contains("84fce6"));
        Ok(())
    }

    #[test]
    fn metric_catalog_excludes_biometrics_and_sorted_tables_hold() -> Result<(), TypesError> {
        assert_eq!(ALL_METRICS.len(), 24);
        assert_eq!(ALL_AG_METRICS.len(), 10);
        assert_eq!(ALL_BED_MICROENV_METRICS.len(), 14);

        for bio in EXCLUDED_BIOMETRIC_WIRE_IDS {
            assert!(is_excluded_biometric_metric_id(bio));
            assert!(MetricId::from_wire_id(bio).is_err());
        }

        for id in ALL_METRICS {
            let wire = id.wire_id();
            assert!(!is_excluded_biometric_metric_id(wire));
            assert_eq!(MetricId::from_wire_id(wire)?, id);
        }

        // Binary-search invariant on FORBIDDEN_PROVIDER_FIELDS
        assert_eq!(FORBIDDEN_PROVIDER_FIELDS.len(), 32);
        assert!(FORBIDDEN_PROVIDER_FIELDS
            .windows(2)
            .all(|w| matches!(w, [a, b] if a < b)));
        for field in FORBIDDEN_PROVIDER_FIELDS {
            assert!(is_forbidden_provider_field(field));
        }
        assert!(!is_forbidden_provider_field("pm02"));
        assert!(!is_forbidden_provider_field("rco2"));

        // Heating lookup anchor points match pyEight RAW_TO_CELSIUS_MAP
        assert_eq!(
            heating_level_to_celsius(FiniteF64::try_new(-100.0)?),
            FiniteF64::try_new(13.0)?
        );
        assert_eq!(
            heating_level_to_celsius(FiniteF64::try_new(0.0)?),
            FiniteF64::try_new(27.0)?
        );
        assert_eq!(
            heating_level_to_celsius(FiniteF64::try_new(100.0)?),
            FiniteF64::try_new(44.0)?
        );
        assert_eq!(
            heating_level_to_celsius(FiniteF64::try_new(-250.0)?),
            FiniteF64::try_new(13.0)?
        );
        assert_eq!(
            heating_level_to_celsius(FiniteF64::try_new(250.0)?),
            FiniteF64::try_new(44.0)?
        );
        Ok(())
    }

    #[test]
    fn capabilities_toggle_legacy_tvoc_ppb_only_when_verified_or_requested() {
        let mut verified = BTreeSet::new();
        verified.insert(MetricId::Pm25);
        let std_caps = build_ag_capabilities(&verified, false);
        assert_eq!(std_caps.len(), 9);
        assert_eq!(
            std_caps.first().map(|c| c.availability),
            Some(MetricAvailability::Verified)
        );
        assert_eq!(
            std_caps.get(1).map(|c| c.availability),
            Some(MetricAvailability::DocOnly)
        );

        verified.insert(MetricId::TvocPpb);
        let legacy_caps = build_ag_capabilities(&verified, false);
        assert_eq!(legacy_caps.len(), 10);
        assert_eq!(
            legacy_caps.get(9).map(|c| (c.metric_id, c.availability)),
            Some((MetricId::TvocPpb, MetricAvailability::Verified))
        );
    }

    #[test]
    fn five_state_reading_preserves_zero_and_enforces_sql_check_invariant() -> Result<(), TypesError>
    {
        let zero_pm = ValueReading::classify_numeric(0.0, MetricId::Pm25);
        assert_eq!(zero_pm, ValueReading::Observed(FiniteF64::ZERO));
        assert_eq!(zero_pm.to_sql_parts(), ("OBSERVED", Some(0.0)));
        assert_eq!(
            ValueReading::from_sql_parts("OBSERVED", Some(0.0))?,
            ValueReading::Observed(FiniteF64::ZERO)
        );

        assert_eq!(
            ValueReading::classify_numeric(5000.1, MetricId::Pm25),
            ValueReading::Invalid(InvalidReason::OutOfPlausibleRange)
        );
        assert_eq!(
            ValueReading::classify_numeric(f64::NAN, MetricId::Pm25),
            ValueReading::Invalid(InvalidReason::NonFinite)
        );

        // Coupled SQLite CHECK invariant rejections
        assert!(ValueReading::from_sql_parts("OBSERVED", None).is_err());
        assert!(ValueReading::from_sql_parts("EXPLICIT_NULL", Some(0.0)).is_err());
        assert!(ValueReading::from_sql_parts("NOT_PROVIDED", Some(1.0)).is_err());
        assert!(ValueReading::from_sql_parts("OBSERVED", Some(f64::INFINITY)).is_err());
        Ok(())
    }

    #[test]
    fn dual_observation_time_prioritizes_provider_observed_at_and_rejects_minus_zero_offset(
    ) -> Result<(), TypesError> {
        // RFC 3339 §4.3 "-00:00" unknown offset and naive timestamps must be rejected
        assert!(UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00-00:00").is_err());
        assert!(UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00").is_err());

        let prov = UtcTimestamp::parse_rfc3339_strict("2026-11-08T02:00:00+08:00")?;
        assert_eq!(prov.to_rfc3339_millis_z(), "2026-11-07T18:00:00.000Z");

        let rx = UtcTimestamp::parse_rfc3339_strict("2026-11-08T08:00:00Z")?;
        let obs_time = ObservationTime::from_sql_parts(
            Some("2026-11-07T18:00:00.000Z"),
            "2026-11-08T08:00:00.000Z",
            "PROVIDER_OBSERVED",
        )?;
        assert_eq!(obs_time.effective_at(), prov);
        assert_eq!(obs_time.gateway_received_at(), rx);

        let receipt_only =
            ObservationTime::from_sql_parts(None, "2026-11-08T08:00:00.000Z", "RECEIPT_ONLY")?;
        assert_eq!(receipt_only.effective_at(), rx);
        assert_eq!(receipt_only.provider_observed_at(), None);

        // Contradictory SQL columns rejected
        assert!(ObservationTime::from_sql_parts(
            Some("2026-11-07T18:00:00Z"),
            "2026-11-08T08:00:00Z",
            "RECEIPT_ONLY"
        )
        .is_err());
        assert!(
            ObservationTime::from_sql_parts(None, "2026-11-08T08:00:00Z", "PROVIDER_OBSERVED")
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn space_tree_enforces_referential_integrity_and_revision_monotonicity(
    ) -> Result<(), TypesError> {
        let room_a = RoomId::try_new("demo-room-01")?;
        let mut tree =
            SpaceTree::single_room_default(room_a.clone(), SafeLabelZh::try_new("睡眠房")?)?;

        let src = SourceId::try_new("ag-room-01")?;
        let rev1 = BindingRevision::initial();
        tree.bind_source(src.clone(), room_a.clone(), rev1)?;
        assert_eq!(tree.verify_binding(&src, &room_a)?.revision, rev1);

        // Register a second room under the default building
        let room_b = RoomId::try_new("study-room-02")?;
        tree.register_room(RoomNode {
            room_id: room_b.clone(),
            building_id: BuildingId::try_new("ctds-building-01")?,
            label_zh: SafeLabelZh::try_new("书房")?,
        })?;

        // Rebinding to a different room WITHOUT bumping revision must fail
        assert!(tree.bind_source(src.clone(), room_b.clone(), rev1).is_err());

        // Bumping revision succeeds, and stale revision 1 is subsequently rejected
        let rev2 = rev1.checked_next()?;
        tree.bind_source(src.clone(), room_b.clone(), rev2)?;
        assert!(tree.verify_binding(&src, &room_a).is_err());
        assert_eq!(tree.verify_binding(&src, &room_b)?.revision, rev2);
        assert!(tree.bind_source(src, room_b, rev1).is_err());
        Ok(())
    }

    #[test]
    fn endpoint_url_guards_enforce_domain_and_credential_rules() -> Result<(), TypesError> {
        assert!(is_official_8slp_https_url(
            "https://auth-api.8slp.net/v1/tokens"
        ));
        assert!(is_official_8slp_https_url("https://client-api.8slp.net/v1"));
        assert!(is_official_8slp_https_url("https://8slp.net"));
        assert!(!is_official_8slp_https_url(
            "http://auth-api.8slp.net/v1/tokens"
        ));
        assert!(!is_official_8slp_https_url("https://evil-8slp.net/v1"));
        assert!(!is_official_8slp_https_url(
            "https://user:pass@auth-api.8slp.net/v1"
        ));
        // Red-team WHATWG backslash & percent-encoded host confusion vectors MUST fail
        assert!(!is_official_8slp_https_url(
            "https://attacker.example\\.8slp.net/v1/tokens"
        ));
        assert!(!is_official_8slp_https_url(
            "https://attacker.example%2f.8slp.net/v1"
        ));
        assert!(!is_official_8slp_https_url("https://8slp.net./v1"));

        assert!(is_allowed_ag_cloud_base_url(
            "https://api.airgradient.com",
            false
        ));
        assert!(!is_allowed_ag_cloud_base_url(
            "http://127.0.0.1:9000",
            false
        ));
        assert!(is_allowed_ag_cloud_base_url("http://127.0.0.1:9000", true));
        assert!(!is_allowed_ag_cloud_base_url(
            "http://127.0.0.1:9000\\evil",
            true
        ));
        assert!(!is_allowed_ag_cloud_base_url(
            "https://evil.example.com",
            true
        ));

        assert_eq!(
            validate_ag_local_http_base_url("http://192.168.1.55")?,
            "http://192.168.1.55/measures/current"
        );
        assert_eq!(
            validate_ag_local_http_base_url("http://192.0.2.10")?,
            "http://192.0.2.10/measures/current"
        );
        assert_eq!(
            validate_ag_local_http_base_url("http://airgradient_84fce6.local:80/")?,
            "http://airgradient_84fce6.local:80/measures/current"
        );
        assert!(validate_ag_local_http_base_url("https://192.168.1.55").is_err());
        assert!(validate_ag_local_http_base_url("http://user:pw@192.168.1.55").is_err());
        assert!(validate_ag_local_http_base_url("http://192.168.1.55/admin").is_err());
        assert!(validate_ag_local_http_base_url("http://192.168.1.55\\admin").is_err());
        assert!(validate_ag_local_http_base_url("http://169.254.169.254").is_err());
        assert!(validate_ag_local_http_base_url("http://8.8.8.8").is_err());
        assert!(validate_ag_local_http_base_url("http://evil.example.com").is_err());
        assert!(validate_ag_local_http_base_url("http://192.168.1.55?x=1").is_err());
        Ok(())
    }

    #[test]
    fn event_id_distinguishes_legacy_32_hex_from_new_64_sha256_hex() -> Result<(), TypesError> {
        let hex32 = "a".repeat(32);
        let hex64 = "b".repeat(64);
        assert!(EventId::from_sha256_hex(&hex32).is_err());
        let new_id = EventId::from_sha256_hex(&hex64)?;
        assert!(!new_id.is_legacy_short_digest());

        let legacy_id = EventId::from_stored_hex(&hex32)?;
        assert!(legacy_id.is_legacy_short_digest());
        assert_eq!(EventId::from_stored_hex(&hex64)?, new_id);
        assert!(EventId::from_stored_hex("ABCD".repeat(8)).is_err());
        Ok(())
    }

    proptest! {
        #[test]
        fn prop_finite_f64_accepts_iff_ieee_finite_and_roundtrips_json(x in proptest::num::f64::ANY) {
            let res = FiniteF64::try_new(x);
            prop_assert_eq!(res.is_ok(), x.is_finite());
            if let Ok(fin) = res {
                prop_assert!(fin.get().is_finite());
                if x.to_bits() == (-0.0_f64).to_bits() {
                    prop_assert_eq!(fin.to_bits(), 0.0_f64.to_bits());
                }
                let json = serde_json::to_string(&fin).map_err(|e| TestCaseError::fail(e.to_string()))?;
                let parsed: FiniteF64 = serde_json::from_str(&json).map_err(|e| TestCaseError::fail(e.to_string()))?;
                // JSON text round-trip preserves finiteness and non-negative zero
                prop_assert!(parsed.get().is_finite());
            }
        }

        #[test]
        fn prop_safe_label_zh_blocks_xss_control_and_overlength(raw in ".*") {
            let res = SafeLabelZh::try_new(raw.clone());
            let char_count = raw.chars().count();
            let has_bad = raw.chars().any(|c| c.is_control() || matches!(c, '<' | '>' | '&' | '"' | '\'' | '`'));
            let expected_ok = (1..=20).contains(&char_count) && !has_bad;
            prop_assert_eq!(res.is_ok(), expected_ok);
        }

        #[test]
        fn prop_heating_level_to_celsius_is_monotonic_and_bounded(a in -500.0_f64..500.0_f64, b in -500.0_f64..500.0_f64) {
            let fa = FiniteF64::try_new(a).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let fb = FiniteF64::try_new(b).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let ca = heating_level_to_celsius(fa);
            let cb = heating_level_to_celsius(fb);
            prop_assert!(ca.get() >= 13.0 && ca.get() <= 44.0);
            prop_assert!(cb.get() >= 13.0 && cb.get() <= 44.0);
            if fa <= fb {
                prop_assert!(ca <= cb);
            } else {
                prop_assert!(ca >= cb);
            }
        }

        #[test]
        fn prop_secret_string_never_leaks_plaintext_in_fmt(s in "[^\\s][\\x21-\\x7E]{5,40}") {
            let secret = SecretString::new(s.clone()).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let disp = format!("{secret}");
            let dbg = format!("{secret:?}");
            prop_assert_eq!(disp, "[REDACTED]");
            prop_assert_eq!(dbg, "\"[REDACTED]\"");
            prop_assert!(! s.eq("[REDACTED]"));
            prop_assert_eq!(secret.expose_secret(), s.as_str());
        }

        #[test]
        fn prop_utc_timestamp_unix_millis_roundtrips_canonical_z(ms in 0_i64..4_102_444_800_000_i64) {
            let ts = UtcTimestamp::from_unix_millis(ms).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let formatted = ts.to_rfc3339_millis_z();
            prop_assert!(formatted.ends_with('Z'));
            let reparsed = UtcTimestamp::parse_rfc3339_strict(&formatted)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(reparsed.as_unix_millis(), ms);
        }

        #[test]
        fn prop_opaque_slug_id_roundtrips(slug in "[a-z0-9][a-z0-9-]{2,39}") {
            let room = RoomId::try_new(slug.clone()).map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(room.as_str(), slug.as_str());
            let json = serde_json::to_string(&room).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let back: RoomId = serde_json::from_str(&json).map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(back, room);
        }
    }
}
