//! # `ctds-core` (Tier 2 — Domain Ports & Zero-Interpolation Query Engine)
//!
//! Transport- and storage-agnostic domain contracts (`ReadOnlyStore`, `LedgerWriter`,
//! `AdminSettingsWriter`, `QueryService`) and pure projection algorithms for **CTDS**.
//!
//! ## Domain Invariants
//! 1. **Zero Fabrication / Zero Interpolation**: Missing hours or disconnected devices are
//!    projected honestly as absent/stale rather than smoothed or extrapolated.
//! 2. **Peak-Preserving Downsampling**: Long-horizon time series use deterministic Min-Max
//!    bucket preservation so transient pollution or temperature spikes are never hidden.
//! 3. **PTDS P0 Half-Open Window Compatibility**: Cross-space environmental window queries
//!    evaluate half-open UTC intervals `[start_at, end_at)` bounded to 2 hours.

#![deny(unsafe_code)]

pub mod config_model;
pub mod downsample;
pub mod env_window;
pub mod error;
pub mod ports;
pub mod projection;
pub mod service;
pub mod shared_config;
pub mod timeline;

pub use config_model::{
    AirGradientSourceConfig, BedConnectorMode, BedMicroenvSourceConfig, CloudBackfillConfig,
    MqttReceiveMode, NodeConfig, SourceOperatingMode, SouthboundProtocol,
};
pub use downsample::{
    downsample_minmax, downsample_uniform, CARD_TREND_MAX_POINTS, HISTORY_SERIES_MAX_POINTS,
    MODAL_MINMAX_MAX_POINTS,
};
pub use env_window::{
    build_environment_window, EnvWindowCollectionDto, EnvWindowDto, EnvWindowMetricSummaryDto,
    EnvWindowQuery, ENV_WINDOW_CONTRACT_VERSION, ENV_WINDOW_FUTURE_SKEW_TOLERANCE_MS,
    ENV_WINDOW_MAX_SPAN_MS, ENV_WINDOW_MIN_SAMPLES, PTDS_WINDOW_METRICS,
};
pub use error::CoreError;
pub use ports::{
    AdminDisplayFieldsDto, AdminSettingsWriter, AppendReceipt, CapabilitiesDto, Clock,
    CloudSyncSnapshot, CloudSyncStatusProvider, HealthDto, LedgerCounts, LedgerWriter,
    PodReadyDescriptorDto, QueryService, ReadOnlyStore, ReadinessDto, RoomsListDto, SeriesBounds,
    SummarizedSeries, TimeSeriesPoint,
};
pub use projection::{
    build_metric_series, build_room_display, default_ag_display_settings, resolve_history_source,
    AmbientMetricCardDto, BedMetricCardDto, BedMicroenvViewDto, MetricSeriesDto,
    PodSummaryCompatDto, RoomDisplayDto, SeriesQuery, SeriesRangeKey, SeriesWindowSelector,
    CARD_TREND_WINDOW_SECS, HISTORY_MAX_HOURS, SERIES_FETCH_LIMIT,
};
pub use service::CoreQueryService;
pub use shared_config::SharedNodeConfig;
pub use timeline::{
    build_hourly_timeline, nearest_within_tolerance, TimelineCellDto, TimelineDto, TimelineNodeDto,
    TIMELINE_TOLERANCE_SECS,
};

/// Architectural DAG tier of `ctds-core`.
pub const DAG_TIER: u8 = 2;

/// Verifies that `ctds-core` sits strictly above Tier 0 and Tier 1 crates.
#[must_use]
pub const fn verify_dag_order() -> bool {
    DAG_TIER > ctds_types::DAG_TIER
        && DAG_TIER > ctds_ledger::DAG_TIER
        && DAG_TIER > ctds_governance::DAG_TIER
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use ctds_governance::ReadAccessCap;
    use ctds_ledger::{derive_event_id, NaturalEventKey};
    use ctds_types::{
        AttemptId, BindingRevision, DataProvenance, DisplayFieldSetting, FiniteF64,
        IngestionAttemptRecord, MetricId, ObservationRecord, ObservationTime, RoomId,
        SourceDbStatus, SourceId, SourceRegistration, UtcTimestamp, ValueReading,
        AG_LOCAL_MAPPING_VERSION, BED_MICROENV_MAPPING_VERSION,
    };
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    struct FixedClock(UtcTimestamp);
    impl Clock for FixedClock {
        fn now_utc(&self) -> UtcTimestamp {
            self.0
        }
    }

    #[derive(Default)]
    struct InMemoryReadStore {
        sources: BTreeMap<SourceId, SourceRegistration>,
        attempts: Vec<IngestionAttemptRecord>,
        observations: Vec<ObservationRecord>,
        display_settings: BTreeMap<RoomId, (u32, Vec<DisplayFieldSetting>)>,
        meta: BTreeMap<String, String>,
    }

    impl ReadOnlyStore for InMemoryReadStore {
        fn source(&self, source_id: &SourceId) -> Result<Option<SourceRegistration>, CoreError> {
            Ok(self.sources.get(source_id).cloned())
        }

        fn latest_attempt(
            &self,
            source_id: &SourceId,
            provenance: DataProvenance,
            exclude_cloud: bool,
        ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
            Ok(self
                .attempts
                .iter()
                .rev()
                .find(|a| {
                    &a.source_id == source_id
                        && a.data_provenance == provenance
                        && (!exclude_cloud || !a.outcome.starts_with("CLOUD_"))
                })
                .cloned())
        }

        fn last_success(
            &self,
            source_id: &SourceId,
            provenance: DataProvenance,
        ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
            Ok(self
                .attempts
                .iter()
                .rev()
                .find(|a| {
                    &a.source_id == source_id
                        && a.data_provenance == provenance
                        && matches!(a.outcome.as_str(), "OK" | "MQTT_OK" | "MQTT_DUPLICATE")
                })
                .cloned())
        }

        fn latest_observation(
            &self,
            room_id: &RoomId,
            metric: MetricId,
            observed_only: bool,
            provenance: DataProvenance,
        ) -> Result<Option<ObservationRecord>, CoreError> {
            Ok(self
                .observations
                .iter()
                .filter(|o| {
                    &o.room_id == room_id
                        && o.metric_id == metric
                        && o.data_provenance == provenance
                        && (!observed_only || o.reading.observed_value().is_some())
                })
                .max_by_key(|o| o.time.effective_at())
                .cloned())
        }

        fn series(
            &self,
            room_id: &RoomId,
            metric: MetricId,
            since: UtcTimestamp,
            until_exclusive: Option<UtcTimestamp>,
            limit: Option<usize>,
            provenance: DataProvenance,
        ) -> Result<Vec<TimeSeriesPoint>, CoreError> {
            let mut pts: Vec<TimeSeriesPoint> = self
                .observations
                .iter()
                .filter_map(|o| {
                    let eff = o.time.effective_at();
                    if &o.room_id != room_id
                        || o.metric_id != metric
                        || o.data_provenance != provenance
                        || eff < since
                    {
                        return None;
                    }
                    if until_exclusive.is_some_and(|u| eff >= u) {
                        return None;
                    }
                    o.reading
                        .observed_value()
                        .map(|value| TimeSeriesPoint { t: eff, value })
                })
                .collect();
            pts.sort_by_key(|p| p.t);
            if let Some(lim) = limit {
                pts.truncate(lim);
            }
            Ok(pts)
        }

        fn series_bounds(
            &self,
            room_id: &RoomId,
            metric: MetricId,
            provenance: DataProvenance,
        ) -> Result<SeriesBounds, CoreError> {
            let epoch = UtcTimestamp::from_unix_secs(0)?;
            let pts = self.series(room_id, metric, epoch, None, None, provenance)?;
            Ok(SeriesBounds {
                count: pts.len() as u64,
                min_t: pts.first().map(|p| p.t),
                max_t: pts.last().map(|p| p.t),
            })
        }

        fn window_observations(
            &self,
            room_id: &RoomId,
            source_id: &SourceId,
            metric: MetricId,
            start_inclusive: UtcTimestamp,
            end_exclusive: UtcTimestamp,
            provenance: DataProvenance,
        ) -> Result<Vec<ObservationRecord>, CoreError> {
            let mut out: Vec<ObservationRecord> = self
                .observations
                .iter()
                .filter(|o| {
                    let eff = o.time.effective_at();
                    &o.room_id == room_id
                        && &o.source_id == source_id
                        && o.metric_id == metric
                        && o.data_provenance == provenance
                        && eff >= start_inclusive
                        && eff < end_exclusive
                })
                .cloned()
                .collect();
            out.sort_by_key(|o| o.time.effective_at());
            Ok(out)
        }

        fn local_receipt_timestamps(
            &self,
            room_id: &RoomId,
            metric: MetricId,
            start_inclusive: UtcTimestamp,
            end_inclusive: UtcTimestamp,
            provenance: DataProvenance,
        ) -> Result<Vec<UtcTimestamp>, CoreError> {
            let mut ts: Vec<UtcTimestamp> = self
                .observations
                .iter()
                .filter_map(|o| {
                    if &o.room_id != room_id
                        || o.metric_id != metric
                        || o.data_provenance != provenance
                        || o.reading.observed_value().is_none()
                        || o.time.provider_observed_at().is_some()
                    {
                        return None;
                    }
                    let rx = o.time.gateway_received_at();
                    (rx >= start_inclusive && rx <= end_inclusive).then_some(rx)
                })
                .collect();
            ts.sort();
            Ok(ts)
        }

        fn verified_live_metrics(&self, source_id: &SourceId) -> Result<Vec<MetricId>, CoreError> {
            let mut set = std::collections::BTreeSet::new();
            for o in &self.observations {
                if &o.source_id == source_id
                    && o.data_provenance == DataProvenance::Live
                    && o.reading.observed_value().is_some()
                {
                    set.insert(o.metric_id);
                }
            }
            Ok(set.into_iter().collect())
        }

        fn display_settings(
            &self,
            room_id: &RoomId,
        ) -> Result<(u32, Vec<DisplayFieldSetting>), CoreError> {
            Ok(self
                .display_settings
                .get(room_id)
                .cloned()
                .unwrap_or((0, Vec::new())))
        }

        fn get_meta(&self, key: &str) -> Result<Option<String>, CoreError> {
            Ok(self.meta.get(key).cloned())
        }

        fn counts(&self) -> Result<LedgerCounts, CoreError> {
            Ok(LedgerCounts {
                sources: self.sources.len() as u64,
                attempts: self.attempts.len() as u64,
                observations: self.observations.len() as u64,
                evidence_entries: 0,
            })
        }
    }

    fn make_obs(
        src: &SourceId,
        room: &RoomId,
        metric: MetricId,
        reading: ValueReading,
        time: ObservationTime,
        provenance: DataProvenance,
    ) -> ObservationRecord {
        let key = NaturalEventKey::LocalReceipt {
            protocol_tag: "test",
            receipt_ms: time.effective_at().as_unix_millis(),
        };
        let (event_id, ident) = derive_event_id(src, &key, metric);
        let mapping = if metric.is_airgradient_space() {
            AG_LOCAL_MAPPING_VERSION
        } else {
            BED_MICROENV_MAPPING_VERSION
        };
        ObservationRecord {
            event_id,
            source_id: src.clone(),
            room_id: room.clone(),
            metric_id: metric,
            reading,
            unit: metric.spec().unit.to_owned(),
            time,
            mapping_version: mapping.to_owned(),
            data_provenance: provenance,
            source_event_identity: Some(ident),
            revision: 1,
        }
    }

    #[test]
    fn core_tier_is_strictly_above_tier_one() {
        assert_eq!(DAG_TIER, 2);
        assert!(verify_dag_order());
    }

    #[test]
    fn config_model_enforces_strict_keys_url_rules_and_secret_redaction() -> Result<(), CoreError> {
        let default_cfg = NodeConfig::default_synthetic()?;
        assert_eq!(default_cfg.room_id.as_str(), "demo-room-01");
        assert_eq!(default_cfg.listen_port, 8765);

        // Unknown top-level key rejected
        assert!(NodeConfig::from_json_value(&json!({"rogue_key": 1}), false).is_err());
        // LIVE HTTP without base_url rejected
        assert!(NodeConfig::from_json_value(
            &json!({"source": {"mode": "LIVE", "protocol": "http"}}),
            false
        )
        .is_err());
        // Cloud backfill enabled without token/location rejected
        assert!(NodeConfig::from_json_value(
            &json!({"source": {"cloud_backfill_enabled": true}}),
            false
        )
        .is_err());
        // Non-8slp URL rejected outside sandbox
        assert!(NodeConfig::from_json_value(
            &json!({"eight_sleep": {"base_url": "https://evil.example.com/v1"}}),
            false
        )
        .is_err());

        let valid_live = NodeConfig::from_json_value(
            &json!({
                "source": {
                    "mode": "LIVE",
                    "protocol": "mqtt",
                    "mqtt_mode": "listen",
                    "mqtt_password": "secret_mqtt_password",
                    "cloud_backfill_enabled": true,
                    "cloud_location_id": 176543,
                    "cloud_api_token": "ag_cloud_tok_12345",
                    "cloud_earliest_date": "2022-03-01"
                },
                "eight_sleep": {
                    "mode": "LIVE",
                    "side": "left",
                    "password": "my_es_password",
                    "token_expires_at": "2026-11-08T12:00:00.000Z"
                }
            }),
            false,
        )?;
        let dbg_str = format!("{valid_live:?}");
        assert!(!dbg_str.contains("secret_mqtt_password"));
        assert!(!dbg_str.contains("ag_cloud_tok_12345"));
        assert!(!dbg_str.contains("my_es_password"));
        Ok(())
    }

    #[test]
    fn golden_room_display_isolates_provenance_and_computes_provider_observed_freshness(
    ) -> Result<(), CoreError> {
        let cfg = NodeConfig::from_json_value(
            &json!({
                "source": {"mode": "LIVE", "base_url": "http://192.168.1.50"},
                "eight_sleep": {"mode": "LIVE"}
            }),
            false,
        )?;
        let now = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00Z")?;
        let t_live = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:59:00Z")?;
        let t_yesterday_sleep = UtcTimestamp::parse_rfc3339_strict("2026-11-07T07:00:00Z")?;

        let mut store = InMemoryReadStore::default();
        store.sources.insert(
            cfg.source.source_id.clone(),
            SourceRegistration {
                source_id: cfg.source.source_id.clone(),
                provider: "airgradient".to_owned(),
                device_class: "ONE-9PSL".to_owned(),
                room_id: cfg.room_id.clone(),
                binding_revision: BindingRevision::initial(),
                configuration_version: "0.2.0".to_owned(),
                status: SourceDbStatus::Active,
                capability_version: "0.2.0".to_owned(),
                updated_at: t_live,
            },
        );
        store.attempts.push(IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-1")?,
            source_id: cfg.source.source_id.clone(),
            request_started_at: t_live,
            response_received_at: Some(t_live),
            outcome: "OK".to_owned(),
            http_status: Some(200),
            payload_sha256: None,
            data_provenance: DataProvenance::Live,
            observations_written: 1,
        });

        // Synthetic observation MUST NEVER appear on LIVE screen
        store.observations.push(make_obs(
            &cfg.source.source_id,
            &cfg.room_id,
            MetricId::Co2,
            ValueReading::Observed(FiniteF64::try_new(9999.0)?),
            ObservationTime::ReceiptOnly {
                gateway_received_at: t_live,
            },
            DataProvenance::Synthetic,
        ));

        // Live PM2.5 = 0.0 (must stay Observed(0.0), never null!)
        store.observations.push(make_obs(
            &cfg.source.source_id,
            &cfg.room_id,
            MetricId::Pm25,
            ValueReading::Observed(FiniteF64::ZERO),
            ObservationTime::ReceiptOnly {
                gateway_received_at: t_live,
            },
            DataProvenance::Live,
        ));

        // Yesterday's sleep session mean bed temp ingested 60s ago:
        // `[AMBIGUITY-07] = A` requires age & staleness to use `provider_observed_at` (yesterday -> STALE),
        // NOT `gateway_received_at` (60s ago -> would have been falsely CURRENT in legacy Python)!
        store.observations.push(make_obs(
            &cfg.bed_microenv.source_id,
            &cfg.room_id,
            MetricId::PodNightMeasuredBedTempMeanC,
            ValueReading::Observed(FiniteF64::try_new(29.4)?),
            ObservationTime::ProviderObserved {
                provider_observed_at: t_yesterday_sleep,
                gateway_received_at: t_live,
            },
            DataProvenance::Live,
        ));

        // Left bed temperature = 25.0℃ -> inverse lookup Level -17
        store.observations.push(make_obs(
            &cfg.bed_microenv.source_id,
            &cfg.room_id,
            MetricId::PodLeftBedTempLevelC,
            ValueReading::Observed(FiniteF64::try_new(25.0)?),
            ObservationTime::ReceiptOnly {
                gateway_received_at: t_live,
            },
            DataProvenance::Live,
        ));

        let svc = CoreQueryService::new(store, cfg, Arc::new(FixedClock(now)), None);
        let cap = ReadAccessCap::local_in_process();

        let disp = svc.room_display(&cap, "demo-room-01")?;
        assert_eq!(disp.actual_source_connectivity, "CONNECTED");
        assert_eq!(disp.data_freshness, "CURRENT");

        let pm_card = disp
            .metrics
            .iter()
            .find(|m| m.metric_id == "pm2_5")
            .ok_or_else(|| CoreError::Storage("missing pm2_5 card".to_owned()))?;
        assert_eq!(pm_card.value, Some(0.0));
        assert_eq!(pm_card.status, "CURRENT");

        let co2_card = disp
            .metrics
            .iter()
            .find(|m| m.metric_id == "co2")
            .ok_or_else(|| CoreError::Storage("missing co2 card".to_owned()))?;
        assert_eq!(co2_card.value, None);
        assert_eq!(co2_card.status, "NO_DATA");

        let night_card = disp
            .eight_sleep
            .metrics
            .iter()
            .find(|m| m.metric_id == "pod_night_bed_temp")
            .ok_or_else(|| CoreError::Storage("missing pod_night_bed_temp".to_owned()))?;
        assert_eq!(night_card.status, "STALE");
        assert_eq!(
            night_card.observed_or_received_at.as_deref(),
            Some("2026-11-07T07:00:00.000Z")
        );

        let left_card = disp
            .eight_sleep
            .metrics
            .iter()
            .find(|m| m.metric_id == "pod_left_bed_temp")
            .ok_or_else(|| CoreError::Storage("missing pod_left_bed_temp".to_owned()))?;
        assert_eq!(left_card.status, "CURRENT");
        assert_eq!(left_card.raw_level, Some(-17));
        assert_eq!(left_card.lookup_note.as_deref(), Some("Level -17 → 25℃"));

        // Unknown room -> 404 RoomNotFound
        assert!(matches!(
            svc.room_display(&cap, "nonexistent-room"),
            Err(CoreError::RoomNotFound(_))
        ));
        // Excluded biometric metric in series query -> 400 MetricNotAllowed
        assert!(matches!(
            svc.metric_series(
                &cap,
                "demo-room-01",
                SeriesQuery {
                    metric_raw: "pod_heart_rate".to_owned(),
                    selector: SeriesWindowSelector::Hours(24),
                }
            ),
            Err(CoreError::MetricNotAllowed(_))
        ));
        Ok(())
    }

    #[test]
    fn timeline_nearest_neighbor_never_interpolates_gaps() -> Result<(), CoreError> {
        let cfg = NodeConfig::default_synthetic()?;
        let now = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:15:00Z")?;
        let t_10_10 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T10:10:00Z")?;
        let t_12_10 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:10:00Z")?;

        let mut store = InMemoryReadStore::default();
        for (ts, val) in [(t_10_10, 420.0), (t_12_10, 680.0)] {
            store.observations.push(make_obs(
                &cfg.source.source_id,
                &cfg.room_id,
                MetricId::Co2,
                ValueReading::Observed(FiniteF64::try_new(val)?),
                ObservationTime::ReceiptOnly {
                    gateway_received_at: ts,
                },
                DataProvenance::Synthetic,
            ));
        }

        let tl = build_hourly_timeline(&store, &cfg, 3, now)?;
        // 3 whole-hour nodes (10:00, 11:00, 12:00) + 1 trailing `now` node (12:15) = 4 nodes
        assert_eq!(tl.nodes.len(), 4);
        assert_eq!(
            tl.nodes.first().and_then(|n| n.values.get("co2")),
            Some(&json!({"value": 420.0, "observed_at": "2026-11-08T10:10:00.000Z"}))
        );
        // 11:00 anchor is 50 min away from 10:10 and 70 min away from 12:10 (> 30 min tolerance) -> MUST be null!
        assert_eq!(
            tl.nodes.get(1).and_then(|n| n.values.get("co2")),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            tl.nodes.get(2).and_then(|n| n.values.get("co2")),
            Some(&json!({"value": 680.0, "observed_at": "2026-11-08T12:10:00.000Z"}))
        );
        assert_eq!(tl.nodes.get(3).map(|n| n.is_now), Some(true));
        Ok(())
    }

    #[test]
    fn ptds_environment_window_enforces_half_open_bounds_2h_cap_and_min_samples(
    ) -> Result<(), CoreError> {
        let cfg = NodeConfig::from_json_value(
            &json!({"source": {"mode": "LIVE", "base_url": "http://192.168.1.50"}}),
            false,
        )?;
        let now = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00Z")?;
        let start = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:00:00Z")?;
        let mid = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:02:00Z")?;
        let near_end = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:59:00Z")?;
        let exact_end = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00Z")?;

        let mut store = InMemoryReadStore::default();
        // Inclusive start_at (20.0), mid (22.0), near_end (24.0), and EXCLUSIVE exact_end (99.0 — must be excluded by `[start_at, end_at)`!)
        for (ts, val) in [
            (start, 20.0),
            (mid, 22.0),
            (near_end, 24.0),
            (exact_end, 99.0),
        ] {
            store.observations.push(make_obs(
                &cfg.source.source_id,
                &cfg.room_id,
                MetricId::Temperature,
                ValueReading::Observed(FiniteF64::try_new(val)?),
                ObservationTime::ReceiptOnly {
                    gateway_received_at: ts,
                },
                DataProvenance::Live,
            ));
        }
        // Only 1 sample for CO2 -> INSUFFICIENT_DATA
        store.observations.push(make_obs(
            &cfg.source.source_id,
            &cfg.room_id,
            MetricId::Co2,
            ValueReading::Observed(FiniteF64::try_new(500.0)?),
            ObservationTime::ReceiptOnly {
                gateway_received_at: mid,
            },
            DataProvenance::Live,
        ));

        let dto = build_environment_window(
            &store,
            &cfg,
            EnvWindowQuery {
                source_id: Some("airgradient".to_owned()),
                start_at: Some("2026-11-08T11:00:00Z".to_owned()),
                end_at: Some("2026-11-08T12:00:00Z".to_owned()),
            },
            now,
        )?;
        assert_eq!(dto.contract_version, "ctds.env-window/0.1-draft");
        assert_eq!(dto.interval, "[start_at,end_at)");
        assert_eq!(
            dto.metrics.get("temperature"),
            Some(&json!({
                "unit": "℃",
                "provider_field": "atmp",
                "mean": 22.0,
                "sample_count": 3,
                "excluded_count": 0,
                "first_sample_at": "2026-11-08T11:00:00.000Z",
                "last_sample_at": "2026-11-08T11:59:00.000Z",
                "status": "CURRENT"
            }))
        );
        assert_eq!(
            dto.metrics.get("co2").and_then(|m| m.get("status")),
            Some(&json!("INSUFFICIENT_DATA"))
        );

        // > 2 hours -> WindowTooLarge (422)
        assert!(matches!(
            build_environment_window(
                &store,
                &cfg,
                EnvWindowQuery {
                    source_id: None,
                    start_at: Some("2026-11-08T09:59:59Z".to_owned()),
                    end_at: Some("2026-11-08T12:00:00Z".to_owned()),
                },
                now,
            ),
            Err(CoreError::WindowTooLarge)
        ));

        // Future end_at beyond 5s skew -> WindowInFuture (422)
        assert!(matches!(
            build_environment_window(
                &store,
                &cfg,
                EnvWindowQuery {
                    source_id: None,
                    start_at: Some("2026-11-08T11:30:00Z".to_owned()),
                    end_at: Some("2026-11-08T12:01:00Z".to_owned()),
                },
                now,
            ),
            Err(CoreError::WindowInFuture)
        ));
        Ok(())
    }

    proptest! {
        #[test]
        fn prop_downsample_minmax_preserves_endpoints_global_extrema_and_chronology(
            vals in proptest::collection::vec(-1_000.0_f64..10_000.0_f64, 5..500),
            max_pts in 4_usize..64_usize,
        ) {
            let base_ts = 1_762_560_000_i64;
            let mut points = Vec::with_capacity(vals.len());
            let mut global_min = f64::INFINITY;
            let mut global_max = f64::NEG_INFINITY;

            for (i, &v) in vals.iter().enumerate() {
                if v < global_min {
                    global_min = v;
                }
                if v > global_max {
                    global_max = v;
                }
                let t = UtcTimestamp::from_unix_secs(base_ts + (i as i64) * 60)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                let fin = FiniteF64::try_new(v)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                points.push(TimeSeriesPoint { t, value: fin });
            }

            let out = downsample_minmax(&points, max_pts);
            prop_assert!(out.len() <= max_pts);
            prop_assert_eq!(out.first(), points.first());
            prop_assert_eq!(out.last(), points.last());

            // Strictly chronological (no out-of-order timestamps) and zero fabricated points
            for pair in out.windows(2) {
                if let [a, b] = pair {
                    prop_assert!(a.t <= b.t);
                }
            }
            for pt in &out {
                prop_assert!(points.contains(pt));
            }

            let out_min = out.iter().map(|p| p.value.get()).fold(f64::INFINITY, f64::min);
            let out_max = out.iter().map(|p| p.value.get()).fold(f64::NEG_INFINITY, f64::max);
            prop_assert_eq!(out_min.to_bits(), global_min.to_bits());
            prop_assert_eq!(out_max.to_bits(), global_max.to_bits());
        }
    }
}
