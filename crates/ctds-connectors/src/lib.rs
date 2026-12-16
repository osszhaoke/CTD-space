//! # `ctds-connectors` (Tier 3 — Southbound Read-Only Ingestion Adapters & Supervisor)
//!
//! Isolated, read-only environmental sensing connectors for **CTDS**.
//!
//! ## Domain Invariants
//! 1. **Peer Tier Isolation**: `ctds-connectors` has zero production dependency edges to
//!    `ctds-storage` or `ctds-http`; all writes pass exclusively through [`ctds_core::LedgerWriter`].
//! 2. **Strictly Read-Only Device Boundary**: Local HTTP uses `GET /measures/current` only (with
//!    zero redirects and zero proxies); embedded MQTT sink/subscriber uses `ctds-governance`
//!    outbound frames physically lacking `PUBLISH`.
//! 3. **No Background Network Sweep**: Implicit `/24` LAN scanning inside the daemon is prohibited.

#![deny(unsafe_code)]

pub mod ag_cloud;
pub mod ag_http;
pub mod discovery;
pub mod eight_sleep;
pub mod error;
pub mod mqtt_codec;
pub mod mqtt_listener;
pub mod mqtt_subscriber;
pub mod supervisor;
pub mod synthetic;
pub mod tls;

pub use ag_cloud::{
    format_ag_cloud_basic_utc, has_nearby_local_timestamp, ingest_cloud_window,
    parse_ag_cloud_timestamp, sync_cloud_backfill_once, AirGradientCloudClient,
    CloudSyncPassSummary, CloudSyncTracker, CloudWindowEndpoint, CloudWindowRequest,
    CloudWindowSummary, CLOUD_PAST_WINDOW_SECS, CLOUD_RAW_HORIZON_SECS, CLOUD_RAW_WINDOW_SECS,
    DEFAULT_CLOUD_EARLIEST_UTC, GAP_HEAL_THRESHOLD_SECS, LOCAL_TWIN_TOLERANCE_SECS,
    MAX_CLOUD_PAGE_BYTES, META_FULL_DONE, META_LAST_SYNCED, META_OLDEST_SCANNED,
    META_TOTAL_WRITTEN,
};
pub use ag_http::{
    next_attempt_id, normalize_airgradient_payload, poll_ag_local_http_once, AgHttpPollResult,
    AgMappingProfile, AgNormalizeContext, NormalizedAgBatch, AG_MAX_PAYLOAD_BYTES,
};
pub use discovery::{
    build_local_subnet_candidates, detect_local_private_ipv4s, discover_airgradient_explicit_cli,
    is_airgradient_measures_payload, probe_airgradient_candidate, DiscoveredAirGradient,
};
pub use eight_sleep::{
    generate_synthetic_bed_bundle, ingest_synthetic_bed_once, normalize_bed_microenv_bundle,
    BedRawBundle, NormalizedBedBatch,
};
pub use error::ConnectorError;
pub use mqtt_codec::{
    decode_mqtt_utf8, decode_varint_from_slice, encode_readonly_outbound, encode_remaining_length,
    ingest_mqtt_message, parse_connect_body, parse_publish_packet, read_mqtt_packet,
    record_mqtt_attempt, send_readonly_mqtt_packet, verify_mqtt_connect_credentials,
    MqttDeduplicator, MqttInboundFrame, MqttOutcomeNotice, MqttWireError, ParsedMqttConnect,
    ParsedMqttPublish, MQTT_AUTH_REJECTED, MQTT_DISCONNECTED, MQTT_DUPLICATE, MQTT_OK,
    MQTT_SENSOR_MISMATCH, MQTT_TOO_LARGE, MQTT_TOPIC_REJECTED,
};
pub use mqtt_listener::{
    start_mqtt_readonly_listener, MqttListenerOptions, MqttReadOnlyListenerHandle,
    DEFAULT_MQTT_MAX_CLIENTS,
};
pub use mqtt_subscriber::{
    parse_mqtt_broker_endpoint, start_mqtt_readonly_subscriber, MqttReadOnlySubscriberHandle,
    MqttSubscriberOptions,
};
pub use supervisor::{
    register_configured_sources, run_single_collection_round, spawn_supervisor, ConfigReloader,
    SingleRoundSummary, StaticConfigReloader, SupervisorDeps, SupervisorHandle,
};
pub use synthetic::{generate_synthetic_ag_payload, ingest_synthetic_ag_once, SyntheticCase};
pub use tls::{
    build_external_https_client, build_lan_readonly_http_client, classify_reqwest_error,
    parse_retry_after_header, read_bounded_body, BoundedBodyOutcome, CTDS_READONLY_USER_AGENT,
};

/// Architectural DAG tier of `ctds-connectors`.
pub const DAG_TIER: u8 = 3;

/// Indicates whether the optional read-only non-biometric `eight-sleep` bed microenvironment
/// connector feature is enabled at compile time.
pub const EIGHT_SLEEP_FEATURE_ENABLED: bool = cfg!(feature = "eight-sleep");

/// Verifies that `ctds-connectors` sits strictly above Tier 0, Tier 1, and Tier 2 crates.
#[must_use]
pub const fn verify_dag_order() -> bool {
    DAG_TIER > ctds_core::DAG_TIER
        && DAG_TIER > ctds_ledger::DAG_TIER
        && DAG_TIER > ctds_governance::DAG_TIER
        && DAG_TIER > ctds_types::DAG_TIER
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use ctds_core::{Clock, LedgerWriter, NodeConfig, ReadOnlyStore};
    use ctds_ledger::NaturalEventKey;
    use ctds_storage::{SqliteReadMode, SqliteReaderPool, SqliteWriterHandle};
    use ctds_types::{
        BindingRevision, DataProvenance, FiniteF64, InvalidReason, MetricId, ObservationTime,
        SourceDbStatus, SourceRegistration, UtcTimestamp, ValueReading,
    };
    use proptest::prelude::*;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    use super::*;

    struct AdvancingClock {
        ms: AtomicI64,
    }
    impl AdvancingClock {
        fn new(start_iso: &str) -> Result<Self, ConnectorError> {
            let ts = UtcTimestamp::parse_rfc3339_strict(start_iso)?;
            Ok(Self {
                ms: AtomicI64::new(ts.as_unix_millis()),
            })
        }
    }
    impl Clock for AdvancingClock {
        fn now_utc(&self) -> UtcTimestamp {
            let val = self.ms.fetch_add(10, Ordering::SeqCst);
            UtcTimestamp::from_unix_millis(val)
                .unwrap_or_else(|_| UtcTimestamp::from_datetime_utc(chrono::DateTime::UNIX_EPOCH))
        }
    }

    fn build_raw_v311_connect(username: Option<&str>, password: Option<&[u8]>) -> Vec<u8> {
        let mut flags: u8 = 0x02;
        let mut payload = vec![0x00, 0x07];
        payload.extend_from_slice(b"ag-8psl");
        if let Some(u) = username {
            flags |= 0x80;
            let len = u16::try_from(u.len()).unwrap_or(0);
            payload.extend_from_slice(&len.to_be_bytes());
            payload.extend_from_slice(u.as_bytes());
        }
        if let Some(pw) = password {
            flags |= 0x40;
            let len = u16::try_from(pw.len()).unwrap_or(0);
            payload.extend_from_slice(&len.to_be_bytes());
            payload.extend_from_slice(pw);
        }
        let mut var_hdr = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, flags, 0x00, 0x3C];
        var_hdr.extend_from_slice(&payload);
        let mut frame = vec![0x10];
        frame
            .extend_from_slice(&encode_remaining_length(var_hdr.len()).unwrap_or_else(|_| vec![0]));
        frame.extend_from_slice(&var_hdr);
        frame
    }

    fn build_raw_v311_publish(
        topic: &str,
        payload: &[u8],
        qos: u8,
        dup: bool,
        packet_id: u16,
    ) -> Vec<u8> {
        let mut first: u8 = 0x30 | ((qos & 0x03) << 1);
        if dup {
            first |= 0x08;
        }
        let mut body = Vec::new();
        let tlen = u16::try_from(topic.len()).unwrap_or(0);
        body.extend_from_slice(&tlen.to_be_bytes());
        body.extend_from_slice(topic.as_bytes());
        if qos > 0 {
            body.extend_from_slice(&packet_id.to_be_bytes());
        }
        body.extend_from_slice(payload);
        let mut frame = vec![first];
        frame.extend_from_slice(&encode_remaining_length(body.len()).unwrap_or_else(|_| vec![0]));
        frame.extend_from_slice(&body);
        frame
    }

    #[test]
    fn connectors_tier_is_strictly_above_core() {
        assert_eq!(DAG_TIER, 3);
        assert!(verify_dag_order());
    }

    #[test]
    fn normalizer_handles_9psl_8psl_cloud_booleans_zero_and_strips_forbidden_fields(
    ) -> Result<(), ConnectorError> {
        let cfg = NodeConfig::default_synthetic()?;
        let t0 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T10:00:00Z")?;
        let key = NaturalEventKey::LocalReceipt {
            protocol_tag: "mqtt-local",
            receipt_ms: t0.as_unix_millis(),
        };

        // AirGradient ONE 8PSL FW 8.7.6 payload: emits `tvoc` (ppb), `pm02: 0`, boolean `rco2: true`,
        // explicit null `noxIndex: null`, omitted `tvocIndex`, and forbidden `serialno`/`wifi`/`mac`.
        let raw = br#"{
            "pm02": 0,
            "rco2": true,
            "atmp": 23.4,
            "rhum": 51.2,
            "tvoc": 148,
            "noxIndex": null,
            "pm02_corrected": 4.2,
            "serialno": "84fce6123456",
            "wifi": -49,
            "mac": "84:fc:e6:12:34:56"
        }"#;

        let batch = normalize_airgradient_payload(
            raw,
            AG_MAX_PAYLOAD_BYTES,
            &AgNormalizeContext {
                source_id: &cfg.source.source_id,
                room_id: &cfg.room_id,
                natural_key: &key,
                time: ObservationTime::ReceiptOnly {
                    gateway_received_at: t0,
                },
                provenance: DataProvenance::Live,
                profile: AgMappingProfile::CloudApi,
            },
        )?;
        assert_eq!(batch.observations.len(), 10);

        let find = |m: MetricId| {
            batch
                .observations
                .iter()
                .find(|o| o.metric_id == m)
                .map(|o| o.reading)
        };
        assert_eq!(
            find(MetricId::Pm25),
            Some(ValueReading::Observed(FiniteF64::ZERO))
        );
        assert_eq!(
            find(MetricId::Co2),
            Some(ValueReading::Invalid(InvalidReason::NonNumericOrBool))
        );
        assert_eq!(find(MetricId::NoxIndex), Some(ValueReading::ExplicitNull));
        assert_eq!(find(MetricId::TvocIndex), Some(ValueReading::NotProvided));
        assert_eq!(
            find(MetricId::TvocPpb),
            Some(ValueReading::Observed(FiniteF64::try_new(148.0)?))
        );
        // Cloud `pm02_corrected` maps ONLY to `Pm25Compensated`, never polluting raw `Pm25`!
        assert_eq!(
            find(MetricId::Pm25Compensated),
            Some(ValueReading::Observed(FiniteF64::try_new(4.2)?))
        );
        Ok(())
    }

    #[tokio::test]
    async fn local_http_connector_enforces_no_redirect_size_cap_401_pause_and_200_ok(
    ) -> Result<(), ConnectorError> {
        let dir = tempfile::tempdir().map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;
        let db_path = dir.path().join("http_test.sqlite3");
        let writer = SqliteWriterHandle::spawn_file(&db_path, None)
            .map_err(|e| ConnectorError::Core(e.into()))?;
        let reader = SqliteReaderPool::open(&db_path, SqliteReadMode::LiveWal, 2)
            .map_err(|e| ConnectorError::Core(e.into()))?;

        // Mock AirGradient HTTP server cycling through: 302 redirect -> 200 oversized -> 200 valid -> 401 auth rejected
        let mock_srv =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let srv_addr = mock_srv
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?;

        let srv_task = tokio::spawn(async move {
            for round in 0..4_u8 {
                let Ok((mut sock, _)) = mock_srv.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                let resp = match round {
                    0 => b"HTTP/1.1 302 Found\r\nLocation: http://evil.example/\r\nContent-Length: 0\r\n\r\n".to_vec(),
                    1 => {
                        let big = "x".repeat(AG_MAX_PAYLOAD_BYTES + 128);
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                            big.len(),
                            big
                        )
                        .into_bytes()
                    }
                    2 => {
                        let body = r#"{"pm02":10.5,"rco2":540,"atmp":24.1,"rhum":48.0,"serialno":"secret-sn"}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                            body.len(),
                            body
                        )
                        .into_bytes()
                    }
                    _ => b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n".to_vec(),
                };
                let _ = sock.write_all(&resp).await;
            }
        });

        let cfg = NodeConfig::from_json_value(
            &json!({
                "source": {
                    "mode": "LIVE",
                    "protocol": "http",
                    "base_url": format!("http://127.0.0.1:{}", srv_addr.port())
                }
            }),
            true,
        )?;
        let clock = AdvancingClock::new("2026-11-08T12:00:00Z")?;
        writer.upsert_source(SourceRegistration {
            source_id: cfg.source.source_id.clone(),
            provider: "airgradient".to_owned(),
            device_class: "ONE-9PSL".to_owned(),
            room_id: cfg.room_id.clone(),
            binding_revision: BindingRevision::initial(),
            configuration_version: "0.2.0".to_owned(),
            status: SourceDbStatus::Active,
            capability_version: "0.2.0".to_owned(),
            updated_at: clock.now_utc(),
        })?;

        let client = build_lan_readonly_http_client(Duration::from_secs(3))?;

        let r0 = poll_ag_local_http_once(&client, &cfg, &writer, &clock).await?;
        assert_eq!(r0.outcome, "REDIRECT_REFUSED");
        assert_eq!(r0.observations_inserted, 0);

        let r1 = poll_ag_local_http_once(&client, &cfg, &writer, &clock).await?;
        assert_eq!(r1.outcome, "TOO_LARGE");
        assert_eq!(r1.observations_inserted, 0);

        let r2 = poll_ag_local_http_once(&client, &cfg, &writer, &clock).await?;
        assert_eq!(r2.outcome, "OK");
        assert_eq!(r2.observations_inserted, 9);

        let r3 = poll_ag_local_http_once(&client, &cfg, &writer, &clock).await?;
        assert_eq!(r3.outcome, "AUTH_REJECTED");
        let reg = reader.source(&cfg.source.source_id)?;
        assert_eq!(reg.map(|s| s.status), Some(SourceDbStatus::AuthPaused));

        let _ = srv_task.await;
        writer.shutdown();
        Ok(())
    }

    #[tokio::test]
    async fn embedded_mqtt_listener_handles_qos1_dedup_8psl_topic_guards_suback_refusal_and_auth_pause(
    ) -> Result<(), ConnectorError> {
        let dir = tempfile::tempdir().map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;
        let db_path = dir.path().join("mqtt_listener_test.sqlite3");
        let writer_handle = SqliteWriterHandle::spawn_file(&db_path, None)
            .map_err(|e| ConnectorError::Core(e.into()))?;
        let writer: Arc<dyn LedgerWriter> = Arc::new(writer_handle.clone());
        let reader = SqliteReaderPool::open(&db_path, SqliteReadMode::LiveWal, 2)
            .map_err(|e| ConnectorError::Core(e.into()))?;

        let cfg = Arc::new(NodeConfig::from_json_value(
            &json!({
                "source": {
                    "mode": "LIVE",
                    "protocol": "mqtt",
                    "mqtt_mode": "listen",
                    "mqtt_listen_host": "127.0.0.1",
                    "mqtt_listen_port": 0,
                    "mqtt_expected_sensor_id": "84fce6001122",
                    "mqtt_username": "aguser",
                    "mqtt_password": "ag-secret-password"
                }
            }),
            true,
        )?);
        let clock: Arc<dyn Clock> = Arc::new(AdvancingClock::new("2026-11-08T12:00:00Z")?);
        writer.upsert_source(SourceRegistration {
            source_id: cfg.source.source_id.clone(),
            provider: "airgradient".to_owned(),
            device_class: "ONE-8PSL".to_owned(),
            room_id: cfg.room_id.clone(),
            binding_revision: BindingRevision::initial(),
            configuration_version: "0.2.0".to_owned(),
            status: SourceDbStatus::Active,
            capability_version: "0.2.0".to_owned(),
            updated_at: clock.now_utc(),
        })?;

        let dedup = Arc::new(MqttDeduplicator::new(15.0, 120.0, 256));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let listener = start_mqtt_readonly_listener(
            Arc::clone(&cfg),
            Arc::clone(&writer),
            Arc::clone(&clock),
            dedup,
            CancellationToken::new(),
            MqttListenerOptions {
                outcome_tx: Some(tx),
                ..MqttListenerOptions::default()
            },
        )
        .await?;
        let addr = listener.bound_addr();

        // 1. Non-MQTT HTTP probe on port -> fast-dropped on byte 0 without polluting ledger attempts
        {
            let mut garbage =
                TcpStream::connect(addr)
                    .await
                    .map_err(|e| ConnectorError::Transport {
                        outcome_code: "NO_CONNECTION",
                        detail: e.to_string(),
                    })?;
            let _ = garbage.write_all(b"GET / HTTP/1.1\r\n\r\n").await;
            let mut eof_buf = [0u8; 8];
            let n = garbage.read(&mut eof_buf).await.unwrap_or(0);
            assert_eq!(n, 0);
        }

        // 2. Valid authenticated 8PSL client: QoS 1 publish, duplicate QoS 1 publish, control topic rejection,
        //    sensor mismatch, SUBSCRIBE -> SUBACK 0x80 refusal, and PINGREQ -> PINGRESP!
        {
            let mut client =
                TcpStream::connect(addr)
                    .await
                    .map_err(|e| ConnectorError::Transport {
                        outcome_code: "NO_CONNECTION",
                        detail: e.to_string(),
                    })?;
            client
                .write_all(&build_raw_v311_connect(
                    Some("aguser"),
                    Some(b"ag-secret-password"),
                ))
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            let mut connack = [0u8; 4];
            client
                .read_exact(&mut connack)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(connack, [0x20, 0x02, 0x00, 0x00]);

            let payload_8psl =
                br#"{"pm02":16,"rco2":710,"atmp":24.6,"rhum":54,"tvoc":95,"wifi":-51}"#;
            let pub1 = build_raw_v311_publish(
                "airgradient/readings/84fce6001122",
                payload_8psl,
                1,
                false,
                7,
            );
            client
                .write_all(&pub1)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            let mut puback = [0u8; 4];
            client
                .read_exact(&mut puback)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(puback, [0x40, 0x02, 0x00, 0x07]);
            assert_eq!(
                timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .ok()
                    .flatten()
                    .map(|n| n.outcome),
                Some(MQTT_OK)
            );

            // Retransmit same QoS 1 frame with DUP=1 -> PUBACK still sent, outcome is MQTT_DUPLICATE!
            let pub_dup = build_raw_v311_publish(
                "airgradient/readings/84fce6001122",
                payload_8psl,
                1,
                true,
                7,
            );
            client
                .write_all(&pub_dup)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            client
                .read_exact(&mut puback)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(puback, [0x40, 0x02, 0x00, 0x07]);
            assert_eq!(
                timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .ok()
                    .flatten()
                    .map(|n| n.outcome),
                Some(MQTT_DUPLICATE)
            );

            // Control topic -> MQTT_TOPIC_REJECTED
            let pub_cmd = build_raw_v311_publish("airgradient/cmd/reboot", b"{}", 0, false, 0);
            client
                .write_all(&pub_cmd)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(
                timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .ok()
                    .flatten()
                    .map(|n| n.outcome),
                Some(MQTT_TOPIC_REJECTED)
            );

            // Sensor mismatch -> MQTT_SENSOR_MISMATCH
            let pub_wrong_sensor = build_raw_v311_publish(
                "airgradient/readings/ffffffffffff",
                payload_8psl,
                0,
                false,
                0,
            );
            client
                .write_all(&pub_wrong_sensor)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(
                timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .ok()
                    .flatten()
                    .map(|n| n.outcome),
                Some(MQTT_SENSOR_MISMATCH)
            );

            // SUBSCRIBE attempt -> SUBACK 0x80 refusal (sink never forwards messages!)
            client
                .write_all(b"\x82\x08\x00\x09\x00\x03a/b\x00")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            let mut suback = [0u8; 5];
            client
                .read_exact(&mut suback)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(suback, [0x90, 0x03, 0x00, 0x09, 0x80]);

            // PINGREQ -> PINGRESP
            client
                .write_all(&[0xC0, 0x00])
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            let mut pingresp = [0u8; 2];
            client
                .read_exact(&mut pingresp)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(pingresp, [0xD0, 0x00]);
            let _ = client.write_all(&[0xE0, 0x00]).await;
        }

        // 3. Bad password -> CONNACK 0x04, MQTT_AUTH_REJECTED attempt, and source status -> AUTH_PAUSED
        {
            let mut rogue =
                TcpStream::connect(addr)
                    .await
                    .map_err(|e| ConnectorError::Transport {
                        outcome_code: "NO_CONNECTION",
                        detail: e.to_string(),
                    })?;
            rogue
                .write_all(&build_raw_v311_connect(Some("aguser"), Some(b"wrong-pw")))
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            let mut connack = [0u8; 4];
            rogue
                .read_exact(&mut connack)
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
            assert_eq!(connack, [0x20, 0x02, 0x00, 0x04]);
            assert_eq!(
                timeout(Duration::from_secs(2), rx.recv())
                    .await
                    .ok()
                    .flatten()
                    .map(|n| n.outcome),
                Some(MQTT_AUTH_REJECTED)
            );
        }

        // Verify 8PSL `tvoc_ppb` observation was recorded with http_status = None and source became AUTH_PAUSED
        let latest_tvoc_ppb = reader.latest_observation(
            &cfg.room_id,
            MetricId::TvocPpb,
            true,
            DataProvenance::Live,
        )?;
        assert_eq!(
            latest_tvoc_ppb.and_then(|o| o.reading.observed_value().map(|v| v.get())),
            Some(95.0)
        );
        let last_att = reader.latest_attempt(&cfg.source.source_id, DataProvenance::Live, false)?;
        assert_eq!(last_att.as_ref().and_then(|a| a.http_status), None);
        assert_eq!(
            reader.source(&cfg.source.source_id)?.map(|s| s.status),
            Some(SourceDbStatus::AuthPaused)
        );

        listener.stop().await;
        writer_handle.shutdown();
        Ok(())
    }

    #[tokio::test]
    async fn mqtt_subscriber_ingests_publish_and_detects_half_open_ping_timeout(
    ) -> Result<(), ConnectorError> {
        let dir = tempfile::tempdir().map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;
        let db_path = dir.path().join("mqtt_sub_test.sqlite3");
        let writer_handle = SqliteWriterHandle::spawn_file(&db_path, None)
            .map_err(|e| ConnectorError::Core(e.into()))?;
        let writer: Arc<dyn LedgerWriter> = Arc::new(writer_handle.clone());

        // Mock external broker: accepts CONNECT -> CONNACK 0, accepts SUBSCRIBE -> SUBACK,
        // sends one QoS 1 PUBLISH, reads PUBACK, then goes silent (ignoring PINGREQ) to trigger half-open detection!
        let mock_broker =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let broker_port = mock_broker
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?
            .port();

        let broker_task = tokio::spawn(async move {
            let Ok((mut sock, _)) = mock_broker.accept().await else {
                return;
            };
            let _ = read_mqtt_packet(&mut sock, 4096, Some(1)).await;
            let _ = sock.write_all(&[0x20, 0x02, 0x00, 0x00]).await;
            let _ = read_mqtt_packet(&mut sock, 4096, Some(8)).await;
            let _ = sock.write_all(&[0x90, 0x03, 0x00, 0x01, 0x01]).await;

            let pub_pkt = build_raw_v311_publish(
                "airgradient/readings/84fce6aabbcc",
                br#"{"pm02":5.5,"rco2":430}"#,
                1,
                false,
                42,
            );
            let _ = sock.write_all(&pub_pkt).await;
            // Read PUBACK, then intentionally stall and ignore PINGREQ to simulate half-open dead socket
            let _ = read_mqtt_packet(&mut sock, 4096, Some(4)).await;
            tokio::time::sleep(Duration::from_millis(800)).await;
        });

        let cfg = Arc::new(NodeConfig::from_json_value(
            &json!({
                "source": {
                    "mode": "LIVE",
                    "protocol": "mqtt",
                    "mqtt_mode": "subscribe",
                    "mqtt_broker_url": format!("mqtt://127.0.0.1:{broker_port}")
                }
            }),
            true,
        )?);
        let clock: Arc<dyn Clock> = Arc::new(AdvancingClock::new("2026-11-08T12:00:00Z")?);
        let dedup = Arc::new(MqttDeduplicator::new(15.0, 120.0, 256));
        let (tx, mut rx) = mpsc::unbounded_channel();

        let sub = start_mqtt_readonly_subscriber(
            cfg,
            writer,
            clock,
            dedup,
            CancellationToken::new(),
            MqttSubscriberOptions {
                connect_timeout: Duration::from_secs(2),
                keep_alive: Duration::from_millis(300),
                max_packet_bytes: AG_MAX_PAYLOAD_BYTES,
                outcome_tx: Some(tx),
            },
        )?;

        let first_notice = timeout(Duration::from_secs(2), rx.recv())
            .await
            .ok()
            .flatten()
            .map(|n| n.outcome);
        assert_eq!(first_notice, Some(MQTT_OK));

        let second_notice = timeout(Duration::from_secs(3), rx.recv())
            .await
            .ok()
            .flatten()
            .map(|n| n.outcome);
        assert_eq!(second_notice, Some(MQTT_DISCONNECTED));

        sub.stop().await;
        let _ = broker_task.await;
        writer_handle.shutdown();
        Ok(())
    }

    proptest! {
        #[test]
        fn prop_mqtt_parsers_never_panic_on_arbitrary_untrusted_bytes(
            first_byte in proptest::num::u8::ANY,
            proto_level in 3_u8..=6_u8,
            raw_body in proptest::collection::vec(proptest::num::u8::ANY, 0..512),
        ) {
            // Must never panic or slice-out-of-bounds on any arbitrary byte sequence
            let _ = decode_varint_from_slice(&raw_body, 0);
            let _ = decode_mqtt_utf8(&raw_body, 0);
            let _ = parse_connect_body(&raw_body);
            let _ = parse_publish_packet(first_byte, &raw_body, proto_level);
        }
    }

    #[tokio::test]
    async fn cloud_backfill_skips_45s_local_twins_is_idempotent_and_rejects_naive_timestamps(
    ) -> Result<(), ConnectorError> {
        // Strict cloud timestamp parsing: naive without Z/offset rejected; date-only & basic ISO accepted
        assert!(parse_ag_cloud_timestamp("2026-11-08T12:00:00").is_err());
        assert_eq!(
            parse_ag_cloud_timestamp("2026-11-08")?.to_rfc3339_millis_z(),
            "2026-11-08T00:00:00.000Z"
        );
        assert_eq!(
            parse_ag_cloud_timestamp("20261108T120500Z")?.to_rfc3339_millis_z(),
            "2026-11-08T12:05:00.000Z"
        );

        let dir = tempfile::tempdir().map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;
        let db_path = dir.path().join("cloud_test.sqlite3");
        let writer_handle = SqliteWriterHandle::spawn_file(&db_path, None)
            .map_err(|e| ConnectorError::Core(e.into()))?;
        let reader = SqliteReaderPool::open(&db_path, SqliteReadMode::LiveWal, 2)
            .map_err(|e| ConnectorError::Core(e.into()))?;

        // Mock Cloud API serving 2 points (one within +30s of local receipt -> skipped; one -600s -> written)
        let cloud_srv =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let cloud_port = cloud_srv
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?
            .port();

        let srv_task = tokio::spawn(async move {
            for _ in 0..2_u8 {
                let Ok((mut sock, _)) = cloud_srv.accept().await else {
                    break;
                };
                let mut req = [0u8; 1024];
                let _ = sock.read(&mut req).await;
                let body = r#"[
                    {"timestamp":"2026-11-08T11:50:00Z","pm02":19.5,"rco2":610,"pm02_corrected":14.2,"locationName":"SecretHome"},
                    {"timestamp":"2026-11-08T11:59:30Z","pm02":88.0,"rco2":999}
                ]"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let cfg = NodeConfig::from_json_value(
            &json!({
                "source": {
                    "mode": "LIVE",
                    "protocol": "mqtt",
                    "mqtt_mode": "listen",
                    "mqtt_listen_host": "127.0.0.1",
                    "mqtt_listen_port": 0,
                    "cloud_backfill_enabled": true,
                    "cloud_api_base_url": format!("http://127.0.0.1:{cloud_port}"),
                    "cloud_location_id": 554433,
                    "cloud_api_token": "cloud_tok_abcdefgh"
                }
            }),
            true,
        )?;
        let clock = AdvancingClock::new("2026-11-08T12:00:00Z")?;

        // Seed one local RECEIPT_ONLY observation at 11:59:10Z (within ±45s of 11:59:30Z!)
        let t_local = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:59:10Z")?;
        let local_key = NaturalEventKey::LocalReceipt {
            protocol_tag: "mqtt-local",
            receipt_ms: t_local.as_unix_millis(),
        };
        let local_batch = normalize_airgradient_payload(
            br#"{"pm02":11.0,"rco2":500}"#,
            AG_MAX_PAYLOAD_BYTES,
            &AgNormalizeContext {
                source_id: &cfg.source.source_id,
                room_id: &cfg.room_id,
                natural_key: &local_key,
                time: ObservationTime::ReceiptOnly {
                    gateway_received_at: t_local,
                },
                provenance: DataProvenance::Live,
                profile: AgMappingProfile::LocalMqtt,
            },
        )?;
        writer_handle.append_attempt_batch(
            ctds_types::IngestionAttemptRecord {
                attempt_id: next_attempt_id("seed", t_local)?,
                source_id: cfg.source.source_id.clone(),
                request_started_at: t_local,
                response_received_at: Some(t_local),
                outcome: MQTT_OK.to_owned(),
                http_status: None,
                payload_sha256: None,
                data_provenance: DataProvenance::Live,
                observations_written: 10,
            },
            local_batch.observations,
            None,
        )?;

        let http = build_external_https_client(Duration::from_secs(3), true)?;
        let loc_id = cfg
            .source
            .cloud_backfill
            .location_id
            .ok_or(ConnectorError::InvalidConfig { reason: "no loc" })?;
        let tok = cfg
            .source
            .cloud_backfill
            .api_token
            .clone()
            .ok_or(ConnectorError::InvalidConfig { reason: "no tok" })?;
        let cloud_client = AirGradientCloudClient::new(
            http,
            cfg.source.cloud_backfill.api_base_url.clone(),
            loc_id,
            tok,
            true,
        )?;

        let win_start = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:00:00Z")?;
        let win_end = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00Z")?;

        let win_req = CloudWindowRequest {
            endpoint: CloudWindowEndpoint::Raw,
            start_at: win_start,
            end_at: win_end,
        };
        let s1 = ingest_cloud_window(
            &reader,
            &writer_handle,
            &cfg,
            &cloud_client,
            win_req,
            &clock,
        )
        .await?;
        assert_eq!(s1.records_fetched, 2);
        assert_eq!(s1.skipped_local_twins, 1);
        assert_eq!(s1.observations_written, 10);

        // Re-fetching the exact same cloud window must insert 0 duplicate rows (natural-key idempotency!)
        let s2 = ingest_cloud_window(
            &reader,
            &writer_handle,
            &cfg,
            &cloud_client,
            win_req,
            &clock,
        )
        .await?;
        assert_eq!(s2.observations_written, 0);

        let _ = srv_task.await;
        writer_handle.shutdown();
        Ok(())
    }

    #[test]
    fn bed_microenv_strips_biometrics_enforces_strict_own_side_and_natural_key_idempotency(
    ) -> Result<(), ConnectorError> {
        let dir = tempfile::tempdir().map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;
        let db_path = dir.path().join("bed_norm_test.sqlite3");
        let writer = SqliteWriterHandle::spawn_file(&db_path, None)
            .map_err(|e| ConnectorError::Core(e.into()))?;

        let cfg = NodeConfig::default_synthetic()?;
        let rx_t1 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:05Z")?;
        let rx_t2 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:45Z")?;

        // Case A: Shared device where only partner's userId is bound -> MUST NOT fall back to "left"!
        let partner_only = BedRawBundle {
            trends_doc: json!({"days": [{"sleepQualityScore": {"hrv": {"current": 70}}, "sessions": [{"timeseries": {"heartRate": [["2026-11-08T06:00:00Z", 59]]}}]}]}),
            temp_doc: json!({}),
            device_doc: json!({"result": {"leftUserId": "partner-uid", "leftHeatingLevel": -17, "leftTargetHeatingLevel": -17}}),
            base_doc: None,
            own_user_id: Some("my-own-uid".to_owned()),
        };
        let norm_partner = normalize_bed_microenv_bundle(
            partner_only,
            &cfg.bed_microenv.source_id,
            &cfg.room_id,
            rx_t1,
            DataProvenance::Live,
        )?;
        assert_eq!(norm_partner.observations.len(), 14);
        let own_bed = norm_partner
            .observations
            .iter()
            .find(|o| o.metric_id == MetricId::PodBedTempLevelC)
            .map(|o| o.reading);
        assert_eq!(own_bed, Some(ValueReading::NotProvided));

        // Case B: Matching own_user_id + repeated poll within same minute -> 100% natural-key idempotent!
        let b1 = generate_synthetic_bed_bundle(rx_t1, 0);
        let n1 = normalize_bed_microenv_bundle(
            b1.clone(),
            &cfg.bed_microenv.source_id,
            &cfg.room_id,
            rx_t1,
            DataProvenance::Live,
        )?;
        let r1 = writer.append_attempt_batch(
            ctds_types::IngestionAttemptRecord {
                attempt_id: next_attempt_id("b1", rx_t1)?,
                source_id: cfg.bed_microenv.source_id.clone(),
                request_started_at: rx_t1,
                response_received_at: Some(rx_t1),
                outcome: "OK".to_owned(),
                http_status: Some(200),
                payload_sha256: None,
                data_provenance: DataProvenance::Live,
                observations_written: 14,
            },
            n1.observations,
            None,
        )?;
        assert_eq!(r1.observations_inserted, 14);

        let n2 = normalize_bed_microenv_bundle(
            b1,
            &cfg.bed_microenv.source_id,
            &cfg.room_id,
            rx_t2,
            DataProvenance::Live,
        )?;
        let r2 = writer.append_attempt_batch(
            ctds_types::IngestionAttemptRecord {
                attempt_id: next_attempt_id("b2", rx_t2)?,
                source_id: cfg.bed_microenv.source_id.clone(),
                request_started_at: rx_t2,
                response_received_at: Some(rx_t2),
                outcome: "OK".to_owned(),
                http_status: Some(200),
                payload_sha256: None,
                data_provenance: DataProvenance::Live,
                observations_written: 0,
            },
            n2.observations,
            None,
        )?;
        assert_eq!(r2.observations_inserted, 0);

        writer.shutdown();
        Ok(())
    }

    #[cfg(feature = "eight-sleep")]
    #[tokio::test]
    async fn bed_live_oauth_http_400_immediately_pauses_auth() -> Result<(), ConnectorError> {
        let dir = tempfile::tempdir().map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;
        let db_path = dir.path().join("bed_oauth400.sqlite3");
        let writer = SqliteWriterHandle::spawn_file(&db_path, None)
            .map_err(|e| ConnectorError::Core(e.into()))?;
        let reader = SqliteReaderPool::open(&db_path, SqliteReadMode::LiveWal, 2)
            .map_err(|e| ConnectorError::Core(e.into()))?;

        let auth_srv =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let auth_port = auth_srv
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?
            .port();

        let srv_task = tokio::spawn(async move {
            if let Ok((mut sock, _)) = auth_srv.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"error":"invalid_grant"}"#;
                let resp = format!(
                    "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let cfg = NodeConfig::from_json_value(
            &json!({
                "eight_sleep": {
                    "mode": "LIVE",
                    "base_url": format!("http://127.0.0.1:{auth_port}"),
                    "auth_url": format!("http://127.0.0.1:{auth_port}/v1/tokens"),
                    "client_id": "test-client-id",
                    "client_secret": "test-client-secret",
                    "refresh_token": "expired-refresh-token"
                }
            }),
            true,
        )?;
        let clock = AdvancingClock::new("2026-11-08T12:00:00Z")?;
        register_configured_sources(&cfg, &writer, &clock)?;

        let http = build_external_https_client(Duration::from_secs(3), true)?;
        let client = crate::eight_sleep::live::BedMicroenvClient::from_config(
            http,
            &cfg.bed_microenv,
            None,
            None,
            true,
        )?;

        let res =
            crate::eight_sleep::live::poll_bed_microenv_live_once(&client, &cfg, &writer, &clock)
                .await?;
        assert_eq!(res.outcome, "AUTH_REJECTED");
        assert_eq!(
            reader
                .source(&cfg.bed_microenv.source_id)?
                .map(|s| s.status),
            Some(SourceDbStatus::AuthPaused)
        );
        // Primary AirGradient source remains ACTIVE (100% fault isolation!)
        assert_eq!(
            reader.source(&cfg.source.source_id)?.map(|s| s.status),
            Some(SourceDbStatus::Active)
        );

        let _ = srv_task.await;
        writer.shutdown();
        Ok(())
    }

    #[tokio::test]
    async fn cli_explicit_lan_discovery_finds_airgradient_and_ignores_non_ag_servers(
    ) -> Result<(), ConnectorError> {
        let non_ag =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let non_ag_port = non_ag
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?
            .port();

        let ag_srv =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let ag_port = ag_srv
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?
            .port();

        let t1 = tokio::spawn(async move {
            if let Ok((mut s, _)) = non_ag.accept().await {
                let mut b = [0u8; 512];
                let _ = s.read(&mut b).await;
                let _ = s
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 17\r\n\r\n{\"hello\":\"world\"}",
                    )
                    .await;
            }
        });
        let t2 = tokio::spawn(async move {
            if let Ok((mut s, _)) = ag_srv.accept().await {
                let mut b = [0u8; 512];
                let _ = s.read(&mut b).await;
                let body = r#"{"pm02":7.1,"rco2":490,"atmp":23.0}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = s.write_all(resp.as_bytes()).await;
            }
        });

        let cands = vec![
            format!("http://127.0.0.1:{non_ag_port}"),
            format!("http://127.0.0.1:{ag_port}"),
        ];
        let found =
            discover_airgradient_explicit_cli(None, Some(&cands), Duration::from_secs(2), 4)
                .await?;
        assert_eq!(
            found,
            Some(DiscoveredAirGradient {
                base_url: format!("http://127.0.0.1:{ag_port}"),
                metrics_count: 3,
            })
        );

        let _ = t1.await;
        let _ = t2.await;
        Ok(())
    }

    #[tokio::test]
    async fn supervisor_isolates_faults_and_hot_recovers_on_binding_revision_increment(
    ) -> Result<(), ConnectorError> {
        struct SwappableReloader(std::sync::Mutex<Option<NodeConfig>>);
        impl ConfigReloader for SwappableReloader {
            fn reload_if_changed(&self) -> Result<Option<NodeConfig>, ctds_core::CoreError> {
                Ok(self.0.lock().ok().and_then(|mut g| g.take()))
            }
        }

        let dir = tempfile::tempdir().map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;
        let db_path = dir.path().join("sup_test.sqlite3");
        let writer_handle = SqliteWriterHandle::spawn_file(&db_path, None)
            .map_err(|e| ConnectorError::Core(e.into()))?;
        let writer: Arc<dyn LedgerWriter> = Arc::new(writer_handle.clone());
        let reader_pool = SqliteReaderPool::open(&db_path, SqliteReadMode::LiveWal, 2)
            .map_err(|e| ConnectorError::Core(e.into()))?;
        let reader: Arc<dyn ReadOnlyStore> = Arc::new(reader_pool);

        // Server 1 returns 401 -> pauses primary AG source; Server 2 returns 200 OK after binding_revision 1 -> 2!
        let srv_401 =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let port_401 = srv_401
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?
            .port();
        let t_401 = tokio::spawn(async move {
            if let Ok((mut s, _)) = srv_401.accept().await {
                let mut b = [0u8; 512];
                let _ = s.read(&mut b).await;
                let _ = s
                    .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });

        let srv_200 =
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| ConnectorError::Transport {
                    outcome_code: "NO_CONNECTION",
                    detail: e.to_string(),
                })?;
        let port_200 = srv_200
            .local_addr()
            .map_err(|e| ConnectorError::Transport {
                outcome_code: "NO_CONNECTION",
                detail: e.to_string(),
            })?
            .port();
        let t_200 = tokio::spawn(async move {
            if let Ok((mut s, _)) = srv_200.accept().await {
                let mut b = [0u8; 512];
                let _ = s.read(&mut b).await;
                let body = r#"{"pm02":6.2,"rco2":455}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = s.write_all(resp.as_bytes()).await;
            }
        });

        let init_cfg = Arc::new(NodeConfig::from_json_value(
            &json!({
                "source": {
                    "mode": "LIVE",
                    "protocol": "http",
                    "base_url": format!("http://127.0.0.1:{port_401}"),
                    "binding_revision": 1
                },
                "eight_sleep": {
                    "mode": "SYNTHETIC"
                }
            }),
            true,
        )?);
        let reloader = Arc::new(SwappableReloader(std::sync::Mutex::new(None)));
        let clock: Arc<dyn Clock> = Arc::new(AdvancingClock::new("2026-11-08T12:00:00Z")?);

        let sup = spawn_supervisor(SupervisorDeps {
            initial_config: Arc::clone(&init_cfg),
            reader: Arc::clone(&reader),
            writer: Arc::clone(&writer),
            clock: Arc::clone(&clock),
            reloader: Arc::clone(&reloader) as Arc<dyn ConfigReloader>,
            #[cfg(feature = "eight-sleep")]
            bed_persister: None,
            sandbox_mode: true,
            tick_interval: Duration::from_millis(30),
        })?;

        // Wait for initial 401 -> primary AG becomes AUTH_PAUSED while SYNTHETIC bed still writes!
        for _ in 0..40 {
            if reader.source(&init_cfg.source.source_id)?.map(|s| s.status)
                == Some(SourceDbStatus::AuthPaused)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            reader.source(&init_cfg.source.source_id)?.map(|s| s.status),
            Some(SourceDbStatus::AuthPaused)
        );

        // Hot-reload config bumping binding_revision 1 -> 2 pointing to srv_200!
        let rebound_cfg = NodeConfig::from_json_value(
            &json!({
                "source": {
                    "mode": "LIVE",
                    "protocol": "http",
                    "base_url": format!("http://127.0.0.1:{port_200}"),
                    "binding_revision": 2
                },
                "eight_sleep": {
                    "mode": "SYNTHETIC"
                }
            }),
            true,
        )?;
        if let Ok(mut g) = reloader.0.lock() {
            *g = Some(rebound_cfg);
        }

        for _ in 0..50 {
            let pm = reader.latest_observation(
                &init_cfg.room_id,
                MetricId::Pm25,
                true,
                DataProvenance::Live,
            )?;
            if pm.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        assert_eq!(
            reader.source(&init_cfg.source.source_id)?.map(|s| s.status),
            Some(SourceDbStatus::Active)
        );
        let pm = reader.latest_observation(
            &init_cfg.room_id,
            MetricId::Pm25,
            true,
            DataProvenance::Live,
        )?;
        assert_eq!(
            pm.and_then(|o| o.reading.observed_value().map(|v| v.get())),
            Some(6.2)
        );

        sup.shutdown().await;
        let _ = t_401.await;
        let _ = t_200.await;
        writer_handle.shutdown();
        Ok(())
    }
}
