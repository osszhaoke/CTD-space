//! # `ctds-governance` (Tier 1 — Sovereignty Boundaries, Capabilities & Pure Policy)
//!
//! Compile-time capability tokens, read-only protocol proofs, ingress payload sanitization,
//! diagnostic log redaction, and pure source-lifecycle state machines for **CTDS**.
//!
//! ## Domain Invariants
//! 1. **Explicit Capability Tokens**: Cross-boundary read queries require [`ReadAccessCap`];
//!    administrative display mutations require [`LoopbackAdminCap`], which cannot be forged
//!    outside this crate and rejects LAN peers even under `--lan` sharing.
//! 2. **Structural Read-Only Southbound Protocol**: [`ReadOnlyMqttOutbound`] physically omits
//!    any `PUBLISH` (`0x30..=0x3F`) variant.
//! 3. **Pure Deterministic Lifecycle**: Authentication rejections (`401`/`403` and OAuth `400`)
//!    transition immediately to `AuthPaused` with zero blind retries until `binding_revision`
//!    strictly increments; `HTTP 429` enforces `900s..=3600s` cooldown honoring `Retry-After`.

#![deny(unsafe_code)]

pub mod access;
pub mod capability;
pub mod error;
pub mod freshness;
pub mod lifecycle;
pub mod redact;
pub mod sanitize;

pub use access::{
    authorize_loopback_admin, authorize_read_access, validate_display_fields_patch,
    HttpAccessPolicy, IpCidr,
};
pub use capability::{
    canonical_ip, is_allowed_mqtt_peer_ip, validate_airgradient_readings_topic,
    verify_constant_time_secret, LoopbackAdminCap, ReadAccessCap, ReadOnlyMqttOutbound,
};
pub use error::GovernanceError;
pub use freshness::{
    evaluate_card_status, evaluate_freshness, outcome_connectivity, outcome_error_zh,
    ConnectivityState, FreshnessVerdict, MetricDisplayStatus,
};
pub use lifecycle::{
    classify_http_status, is_poll_due, lifecycle_db_status, step_source_lifecycle, BackoffPolicy,
    ClassifyFailure, FailureAction, SourceEvent, SourceLifecycleState,
};
pub use redact::{mask_email, mask_identifier, redact_diagnostic_line, redact_mqtt_topic};
pub use sanitize::{
    assert_no_forbidden_fields, is_biometric_provider_key, sanitize_provider_object,
    sanitize_provider_value, SanitizationReport,
};

/// Architectural DAG tier of `ctds-governance`.
pub const DAG_TIER: u8 = 1;

/// Verifies that `ctds-governance` depends strictly on lower-tier `ctds-types`.
#[must_use]
pub const fn verify_dag_order() -> bool {
    DAG_TIER > ctds_types::DAG_TIER
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::time::Duration;

    use ctds_types::{
        BindingRevision, DisplayFieldSetting, DisplayOrder, MetricId, SafeLabelZh, SecretString,
        SensorHexId, SourceDbStatus, UtcTimestamp, ValueStatus,
    };
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    #[test]
    fn governance_tier_is_strictly_above_types() {
        assert_eq!(DAG_TIER, 1);
        assert!(verify_dag_order());
    }

    #[test]
    fn http_capabilities_enforce_loopback_admin_even_under_lan_read_sharing(
    ) -> Result<(), GovernanceError> {
        let mut policy = HttpAccessPolicy::loopback_only(8765);
        policy.allow_lan_read = true;
        policy.bind_wildcard = true;

        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let lan_peer = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 42));
        let public_peer = IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8));

        // LAN peer can obtain ReadAccessCap under allow_lan_read, while public WAN IP is 403
        assert!(authorize_read_access(&policy, lan_peer, Some("192.168.1.10:8765")).is_ok());
        assert_eq!(
            authorize_read_access(&policy, public_peer, Some("127.0.0.1:8765")),
            Err(GovernanceError::LoopbackOnly { peer: public_peer })
        );

        // DNS rebinding Host header is rejected with 421 HostNotAllowed
        assert_eq!(
            authorize_read_access(&policy, loopback, Some("evil.attacker.com:8765")),
            Err(GovernanceError::HostNotAllowed)
        );

        // LAN peer MUST NEVER obtain LoopbackAdminCap even when allow_lan_read = true!
        assert_eq!(
            authorize_loopback_admin(
                &policy,
                lan_peer,
                Some("192.168.1.10:8765"),
                Some("http://192.168.1.10:8765")
            ),
            Err(GovernanceError::LoopbackOnly { peer: lan_peer })
        );

        // Loopback peer with malicious cross-site Origin is rejected with 403 OriginNotAllowed
        assert_eq!(
            authorize_loopback_admin(
                &policy,
                loopback,
                Some("127.0.0.1:8765"),
                Some("https://evil.example")
            ),
            Err(GovernanceError::OriginNotAllowed)
        );

        // Loopback peer with valid local Host + Origin mints LoopbackAdminCap
        let _admin_cap = authorize_loopback_admin(
            &policy,
            loopback,
            Some("127.0.0.1:8765"),
            Some("http://127.0.0.1:8765"),
        )?;

        // RT-03a regression: `extra_allowed_networks` grants ReadAccessCap ONLY, NEVER LoopbackAdminCap!
        let mut subnet_policy = HttpAccessPolicy::loopback_only(8765);
        subnet_policy
            .extra_allowed_networks
            .push(IpCidr::parse("10.0.0.0/8")?);
        let vlan_peer = IpAddr::V4(Ipv4Addr::new(10, 20, 30, 40));
        assert!(authorize_read_access(&subnet_policy, vlan_peer, Some("127.0.0.1:8765")).is_ok());
        assert_eq!(
            authorize_loopback_admin(&subnet_policy, vlan_peer, Some("127.0.0.1:8765"), None),
            Err(GovernanceError::LoopbackOnly { peer: vlan_peer })
        );

        // RT-03a regression: Container bridge `172.17.0.1` is denied LoopbackAdminCap when `--lan` is active
        let docker_bridge_peer = IpAddr::V4(Ipv4Addr::new(172, 17, 0, 1));
        let mut container_lan = HttpAccessPolicy::loopback_only(8765);
        container_lan.in_container = true;
        container_lan.allow_lan_read = true;
        container_lan.bind_wildcard = true;
        assert!(authorize_read_access(
            &container_lan,
            docker_bridge_peer,
            Some("192.168.1.10:8765")
        )
        .is_ok());
        assert_eq!(
            authorize_loopback_admin(
                &container_lan,
                docker_bridge_peer,
                Some("127.0.0.1:8765"),
                None
            ),
            Err(GovernanceError::LoopbackOnly {
                peer: docker_bridge_peer
            })
        );
        Ok(())
    }

    #[test]
    fn outbound_mqtt_enum_physically_excludes_publish_packets() -> Result<(), GovernanceError> {
        let samples = [
            ReadOnlyMqttOutbound::SubscriberConnect {
                proto_level: 4,
                client_id: "ctds-ro".to_owned(),
                keep_alive_secs: 60,
            },
            ReadOnlyMqttOutbound::ConnAck {
                proto_level: 4,
                reason_code: 0,
            },
            ReadOnlyMqttOutbound::PubAck {
                proto_level: 4,
                packet_id: 1,
            },
            ReadOnlyMqttOutbound::PubRec {
                proto_level: 4,
                packet_id: 1,
            },
            ReadOnlyMqttOutbound::PubComp {
                proto_level: 4,
                packet_id: 1,
            },
            ReadOnlyMqttOutbound::SubscribeReadings {
                proto_level: 4,
                packet_id: 2,
                readings_topic_filter: "airgradient/readings/+".to_owned(),
            },
            ReadOnlyMqttOutbound::SubAckRefused {
                proto_level: 4,
                packet_id: 2,
            },
            ReadOnlyMqttOutbound::PingReq,
            ReadOnlyMqttOutbound::PingResp,
            ReadOnlyMqttOutbound::Disconnect,
        ];
        for pkt in &samples {
            assert!(pkt.is_guaranteed_non_publish());
            assert_ne!(pkt.fixed_header_first_byte() & 0xF0, 0x30);
        }

        // Topic guard accepts only read-only readings topic and enforces sensor hex binding
        let expected = SensorHexId::parse("84fce6123456")?;
        let ok = validate_airgradient_readings_topic(
            "airgradient/readings/84FCE6123456",
            Some(&expected),
        )?;
        assert_eq!(ok, expected);
        assert_eq!(
            validate_airgradient_readings_topic(
                "airgradient/readings/999999999999",
                Some(&expected)
            ),
            Err(GovernanceError::MqttSensorMismatch)
        );
        assert_eq!(
            validate_airgradient_readings_topic("airgradient/cmd/reboot", None),
            Err(GovernanceError::MqttTopicRejected)
        );

        // MQTT peer guard allows loopback/RFC1918/ULA/link-local and rejects WAN/unspecified/multicast
        assert!(is_allowed_mqtt_peer_ip(IpAddr::V4(Ipv4Addr::new(
            192, 168, 31, 90
        ))));
        assert!(is_allowed_mqtt_peer_ip(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(!is_allowed_mqtt_peer_ip(IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
        assert!(!is_allowed_mqtt_peer_ip(IpAddr::V4(Ipv4Addr::new(
            1, 1, 1, 1
        ))));

        // Constant-time secret check
        let secret = SecretString::new("mqtt-s3cr3t-pw")?;
        assert!(verify_constant_time_secret(&secret, b"mqtt-s3cr3t-pw"));
        assert!(!verify_constant_time_secret(&secret, b"mqtt-s3cr3t-px"));
        assert!(!verify_constant_time_secret(&secret, b"short"));
        Ok(())
    }

    #[test]
    fn sanitizer_and_redactor_strip_all_forbidden_biometric_and_secret_artifacts(
    ) -> Result<(), GovernanceError> {
        let mut payload = json!({
            "pm02": 14,
            "rco2": 620,
            "serialno": "84fce6001122",
            "wifi": -52,
            "ssid": "HomeWiFi",
            "latitude": 31.2304,
            "longitude": 121.4737,
            "nested": {
                "heartRate": [[1700000000, 58]],
                "hrv": {"current": 64.2},
                "respiratoryRate": 14.5,
                "tempRoomC": [[1700000000, 21.5]],
                "pod_heart_rate": 58
            }
        });
        assert!(assert_no_forbidden_fields(&payload).is_err());
        let report = sanitize_provider_value(&mut payload);
        assert_eq!(report.stripped_forbidden_count, 5);
        assert_eq!(report.stripped_biometric_count, 4);
        assert_no_forbidden_fields(&payload)?;
        assert_eq!(payload.get("pm02"), Some(&json!(14)));

        let dirty_log = "GET https://api.airgradient.com/public/api/v1/locations/123456/measures/raw?token=ag_secret_999&password=form_pw_777 Authorization: Bearer abcd12/base64+slash/secret9999== short: Bearer tok88888 user=alice@example.org id=550e8400-e29b-41d4-a716-446655440000 topic=airgradient/readings/84fce6123456 {\"password\": \"my_pass_123\"}";
        let clean_log = redact_diagnostic_line(dirty_log);
        assert!(!clean_log.contains("123456"));
        assert!(!clean_log.contains("ag_secret_999"));
        assert!(!clean_log.contains("form_pw_777"));
        assert!(!clean_log.contains("abcd12"));
        assert!(!clean_log.contains("secret9999"));
        assert!(!clean_log.contains("tok88888"));
        assert!(!clean_log.contains("alice@"));
        assert!(clean_log.contains("a***@example.org"));
        assert!(!clean_log.contains("446655440000"));
        assert!(!clean_log.contains("84fce6123456"));
        assert!(!clean_log.contains("my_pass_123"));
        Ok(())
    }

    #[test]
    fn oauth_http_400_immediately_pauses_auth_and_rate_limit_honors_900_to_3600s_window(
    ) -> Result<(), GovernanceError> {
        let policy = BackoffPolicy::standard(60, 300);
        let t0 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T00:00:00Z")?;
        let rev1 = BindingRevision::initial();
        let rev2 = rev1.checked_next()?;

        // OAuth token endpoint HTTP 400 -> PauseSourceAuth (fixes Nov 7-10 infinite 400->429 storm!)
        let oauth_400 = classify_http_status(400, true, false, None);
        assert_eq!(oauth_400, FailureAction::PauseSourceAuth);

        let mut st = step_source_lifecycle(
            SourceLifecycleState::Unregistered,
            SourceEvent::RegisteredActive { revision: rev1 },
            policy,
        );
        assert!(is_poll_due(&st, t0));

        st = step_source_lifecycle(
            st,
            SourceEvent::IngestFailed {
                at: t0,
                action: oauth_400,
            },
            policy,
        );
        assert_eq!(lifecycle_db_status(&st), Some(SourceDbStatus::AuthPaused));
        assert!(!is_poll_due(&st, t0.checked_add_secs(86_400).unwrap_or(t0)));

        // Same-revision rebind CANNOT unpause AuthPaused
        st = step_source_lifecycle(
            st,
            SourceEvent::ConfigRebound {
                new_revision: rev1,
                active_mode: true,
            },
            policy,
        );
        assert_eq!(lifecycle_db_status(&st), Some(SourceDbStatus::AuthPaused));

        // Incremented binding_revision cleanly unpauses back to Active
        st = step_source_lifecycle(
            st,
            SourceEvent::ConfigRebound {
                new_revision: rev2,
                active_mode: true,
            },
            policy,
        );
        assert_eq!(lifecycle_db_status(&st), Some(SourceDbStatus::Active));
        assert!(is_poll_due(&st, t0));

        // HTTP 429 with Retry-After=1800s pauses until t0 + 1800s
        let rl_action = classify_http_status(429, false, false, Some(Duration::from_secs(1800)));
        st = step_source_lifecycle(
            st,
            SourceEvent::IngestFailed {
                at: t0,
                action: rl_action,
            },
            policy,
        );
        assert_eq!(lifecycle_db_status(&st), Some(SourceDbStatus::RateLimited));
        assert!(!is_poll_due(&st, t0.checked_add_secs(1799).unwrap_or(t0)));
        assert!(is_poll_due(&st, t0.checked_add_secs(1800).unwrap_or(t0)));
        Ok(())
    }

    #[test]
    fn display_fields_patch_and_freshness_evaluators_match_contract() -> Result<(), GovernanceError>
    {
        let valid_field = DisplayFieldSetting {
            metric_id: MetricId::Pm25,
            enabled: true,
            display_order: DisplayOrder::try_new(1)?,
            label_zh: SafeLabelZh::try_new("PM2.5")?,
        };
        validate_display_fields_patch(std::slice::from_ref(&valid_field))?;
        // Duplicate metric rejected
        assert!(validate_display_fields_patch(&[valid_field.clone(), valid_field]).is_err());
        // Bed microenv metric rejected in AirGradient display-fields patch
        let bed_field = DisplayFieldSetting {
            metric_id: MetricId::PodBedTempLevelC,
            enabled: true,
            display_order: DisplayOrder::try_new(2)?,
            label_zh: SafeLabelZh::try_new("床温")?,
        };
        assert!(validate_display_fields_patch(&[bed_field]).is_err());

        let t_obs = UtcTimestamp::parse_rfc3339_strict("2026-11-08T10:00:00Z")?;
        let t_fresh = UtcTimestamp::parse_rfc3339_strict("2026-11-08T10:02:00Z")?;
        let t_stale = UtcTimestamp::parse_rfc3339_strict("2026-11-08T10:05:00Z")?;
        let t_past_review = UtcTimestamp::parse_rfc3339_strict("2026-11-08T09:59:00Z")?;

        assert_eq!(
            evaluate_card_status(Some(ValueStatus::Observed), Some(t_obs), t_fresh, 180),
            (MetricDisplayStatus::Current, Some(120))
        );
        assert_eq!(
            evaluate_card_status(Some(ValueStatus::Observed), Some(t_obs), t_stale, 180),
            (MetricDisplayStatus::Stale, Some(300))
        );
        assert_eq!(
            evaluate_freshness(Some(t_obs), t_past_review, 180),
            FreshnessVerdict::FutureSkew { skew_secs: 60 }
        );
        Ok(())
    }

    proptest! {
        #[test]
        fn prop_auth_paused_never_polls_until_strictly_higher_binding_revision(
            op_codes in proptest::collection::vec(0_u8..6_u8, 1..40),
            rev_deltas in proptest::collection::vec(0_u32..3_u32, 1..40),
        ) {
            let policy = BackoffPolicy::standard(60, 300);
            let base_ts = UtcTimestamp::from_unix_secs(1_762_560_000)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let rev1 = BindingRevision::initial();
            let mut state = step_source_lifecycle(
                SourceLifecycleState::Unregistered,
                SourceEvent::RegisteredActive { revision: rev1 },
                policy,
            );
            let mut clock_secs = 0_i64;

            for (idx, code) in op_codes.iter().copied().enumerate() {
                clock_secs += 120;
                let now = base_ts.checked_add_secs(clock_secs).unwrap_or(base_ts);
                let delta = rev_deltas.get(idx % rev_deltas.len()).copied().unwrap_or(0);
                let target_rev = BindingRevision::try_new(1 + delta)
                    .unwrap_or(rev1);

                let prev_paused_rev = match &state {
                    SourceLifecycleState::AuthPaused { paused_revision, .. } => Some(*paused_revision),
                    _ => None,
                };

                let evt = match code {
                    0 => SourceEvent::IngestSucceeded { at: now },
                    1 => SourceEvent::IngestFailed { at: now, action: FailureAction::TransientBackoff },
                    2 => SourceEvent::IngestFailed { at: now, action: FailureAction::RateLimitCooldown { retry_after: None } },
                    3 => SourceEvent::IngestFailed { at: now, action: FailureAction::PauseSourceAuth },
                    4 => SourceEvent::IngestFailed { at: now, action: FailureAction::DegradeOptionalEndpoint },
                    _ => SourceEvent::ConfigRebound { new_revision: target_rev, active_mode: true },
                };

                state = step_source_lifecycle(state, evt.clone(), policy);

                // Invariant: if we were AuthPaused(paused_rev), only ConfigRebound with new_revision > paused_rev can exit AuthPaused!
                if let Some(p_rev) = prev_paused_rev {
                    let exited_legally = matches!(
                        evt,
                        SourceEvent::ConfigRebound { new_revision, .. } if new_revision > p_rev
                    );
                    if !exited_legally {
                        let still_paused = matches!(state, SourceLifecycleState::AuthPaused { .. });
                        prop_assert!(still_paused, "source illegally exited AuthPaused");
                        prop_assert!(!is_poll_due(&state, now.checked_add_secs(100_000).unwrap_or(now)));
                    }
                }
            }
        }
    }
}
