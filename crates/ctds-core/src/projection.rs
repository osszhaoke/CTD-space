//! Zero-interpolation room cockpit projection (`build_room_display`) and historical series
//! builder (`build_metric_series`), replacing `projection.py` and `eight_sleep.build_view`.

use ctds_governance::{evaluate_card_status, outcome_connectivity, outcome_error_zh};
use ctds_types::{
    DataProvenance, DisplayFieldSetting, DisplayOrder, MetricId, SafeLabelZh, SourceDbStatus,
    SourceId, UtcTimestamp, ALL_AG_METRICS, ALL_BED_MICROENV_METRICS, RAW_TO_CELSIUS_MAP,
};
use serde::{Deserialize, Serialize};

use crate::config_model::NodeConfig;
use crate::downsample::{
    downsample_uniform, CARD_TREND_MAX_POINTS, HISTORY_SERIES_MAX_POINTS, MODAL_MINMAX_MAX_POINTS,
};
use crate::error::CoreError;
use crate::ports::{CloudSyncSnapshot, CloudSyncStatusProvider, ReadOnlyStore, TimeSeriesPoint};

/// 1-hour trend window in seconds for cockpit small cards (`projection.TREND_WINDOW`).
pub const CARD_TREND_WINDOW_SECS: i64 = 3_600;

/// Maximum `hours` parameter accepted by `/series?hours=` and `/timeline?hours=`.
pub const HISTORY_MAX_HOURS: u8 = 24;

/// Bounded row fetch limit for `hours`-mode queries (`projection.SERIES_FETCH_LIMIT`).
pub const SERIES_FETCH_LIMIT: usize = 100_000;

/// Named multi-day / all-time range selector for `/api/v1/rooms/{room}/series?range=...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SeriesRangeKey {
    /// Last 24 hours (`"24h"`).
    #[serde(rename = "24h")]
    H24,
    /// Last 7 days / 168 hours (`"7d"`).
    #[serde(rename = "7d")]
    D7,
    /// Last 30 days / 720 hours (`"30d"`).
    #[serde(rename = "30d")]
    D30,
    /// Complete stored history span (`"all"`).
    #[serde(rename = "all")]
    All,
}

impl SeriesRangeKey {
    /// Parses a wire `range` query parameter (`"24h"`, `"7d"`, `"30d"`, `"all"`).
    ///
    /// # Errors
    /// Returns [`CoreError::InvalidRange`] for any other value.
    pub fn parse(raw: &str) -> Result<Self, CoreError> {
        match raw {
            "24h" => Ok(Self::H24),
            "7d" => Ok(Self::D7),
            "30d" => Ok(Self::D30),
            "all" => Ok(Self::All),
            other => Err(CoreError::InvalidRange(other.to_owned())),
        }
    }

    /// Returns fixed window hours (`Some(24 | 168 | 720)`) or `None` for `All`.
    #[must_use]
    pub const fn fixed_hours(self) -> Option<u32> {
        match self {
            Self::H24 => Some(24),
            Self::D7 => Some(168),
            Self::D30 => Some(720),
            Self::All => None,
        }
    }

    /// Returns the wire string (`"24h"`, `"7d"`, `"30d"`, `"all"`).
    #[must_use]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::H24 => "24h",
            Self::D7 => "7d",
            Self::D30 => "30d",
            Self::All => "all",
        }
    }
}

/// Time-window selector for [`SeriesQuery`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeriesWindowSelector {
    /// Bounded `1..=24` hour window using uniform 288-point downsampling.
    Hours(u8),
    /// Named modal range (`24h`, `7d`, `30d`, `all`) using 360-point Min-Max peak-preserving downsampling.
    Range(SeriesRangeKey),
}

/// Validated query input for `build_metric_series`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesQuery {
    /// Raw metric wire ID (validated against the 24-metric environmental catalog).
    pub metric_raw: String,
    /// Requested window selector.
    pub selector: SeriesWindowSelector,
}

/// Single ambient metric card DTO inside [`RoomDisplayDto::metrics`].
#[derive(Debug, Clone, Serialize)]
pub struct AmbientMetricCardDto {
    /// Wire metric identifier (`"pm2_5"`, `"co2"`, ...).
    pub metric_id: &'static str,
    /// Configured Chinese display label.
    pub label_zh: String,
    /// Canonical unit string.
    pub unit: &'static str,
    /// Last valid `OBSERVED` value (`None` if never observed).
    pub value: Option<f64>,
    /// Effective observation timestamp (`provider_observed_at` if present, else `gateway_received_at`).
    pub observed_or_received_at: Option<String>,
    /// `"PROVIDER_OBSERVED"` or `"RECEIPT_ONLY"`.
    pub time_basis: Option<&'static str>,
    /// Non-negative age in seconds relative to `generated_at`.
    pub age_s: Option<u64>,
    /// Card display status (`"CURRENT"`, `"STALE"`, `"NO_DATA"`, `"NOT_PROVIDED"`, `"EXPLICIT_NULL"`, `"INVALID"`).
    pub status: &'static str,
    /// Latest raw `value_status` recorded (`None` if no row exists).
    pub latest_value_status: Option<&'static str>,
    /// Localized Chinese card status badge.
    pub status_zh: &'static str,
    /// Last-hour sparkline points `[[iso, val], ...]` (at most 120 points, zero interpolation).
    pub trend: Vec<TimeSeriesPoint>,
}

/// Compatibility `"pod"` summary block inside [`RoomDisplayDto`] (`[AMBIGUITY-07] = A`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PodSummaryCompatDto {
    /// Chinese device label.
    pub label_zh: &'static str,
    /// Status code (`"READY_NOT_CONNECTED"`).
    pub status: &'static str,
    /// Chinese status label (`"待接入"`).
    pub status_zh: &'static str,
    /// Scope & privacy boundary note.
    pub note_zh: &'static str,
}

/// Single non-biometric bed microenvironment metric card DTO inside [`BedMicroenvViewDto::metrics`].
#[derive(Debug, Clone, Serialize)]
pub struct BedMetricCardDto {
    /// Wire metric identifier (`"pod_left_bed_temp"`, `"pod_night_bed_temp"`, ...).
    pub metric_id: &'static str,
    /// Chinese label.
    pub label_zh: &'static str,
    /// Physical unit.
    pub unit: &'static str,
    /// Latest `OBSERVED` value (`None` in `READY` mode or before first observation).
    pub value: Option<f64>,
    /// Effective observation timestamp (`provider_observed_at` prioritized over `gateway_received_at`).
    pub observed_or_received_at: Option<String>,
    /// Age in seconds computed strictly from effective observation timestamp (`[AMBIGUITY-07] = A`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub age_s: Option<u64>,
    /// Status code (`"CURRENT"`, `"STALE"`, `"NO_DATA"`, or `"NO_OBSERVATION"` in `READY`).
    pub status: &'static str,
    /// Localized Chinese status badge.
    pub status_zh: &'static str,
    /// Upstream extraction rule summary.
    pub source_rule: &'static str,
    /// Last-hour real points (empty in `READY` mode).
    pub trend: Vec<TimeSeriesPoint>,
    /// Closest raw heating level (`-100..=100`) for level-derived side temperature metrics.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_level: Option<i16>,
    /// Human-readable level lookup note (e.g. `"Level -17 → 25℃"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lookup_note: Option<String>,
}

/// `"eight_sleep"` bed microenvironment section inside [`RoomDisplayDto`].
#[derive(Debug, Clone, Serialize)]
pub struct BedMicroenvViewDto {
    /// Provider slug (`"eight_sleep"`).
    pub provider: &'static str,
    /// Device class (`"Pod 6"`).
    pub device_class: &'static str,
    /// Section Chinese title (`"床微环境"` in `READY`, `"Eight Sleep Pod 6"` when active).
    pub label_zh: &'static str,
    /// Active mode (`"READY"`, `"SYNTHETIC"`, `"LIVE"`).
    pub mode: &'static str,
    /// Always `true`.
    pub api_ready: bool,
    /// Connectivity status (`"READY_NOT_CONNECTED"`, `"CONNECTED"`, `"DISCONNECTED"`, `"AUTH_PAUSED"`, `"NEVER_CONNECTED"`).
    pub status: &'static str,
    /// Localized Chinese connectivity status.
    pub status_zh: &'static str,
    /// 14 non-biometric bed microenvironment metrics (biometrics excluded at compile time).
    pub metrics: Vec<BedMetricCardDto>,
}

/// Complete `/api/v1/rooms/{room_id}/display` JSON projection DTO.
#[derive(Debug, Clone, Serialize)]
pub struct RoomDisplayDto {
    /// Projection generation UTC timestamp (`YYYY-MM-DDTHH:MM:SS.sssZ`).
    pub generated_at: String,
    /// Monitored room identifier.
    pub room_id: String,
    /// Chinese room display name.
    pub room_name_zh: String,
    /// Active ambient source provenance (`"LIVE"` or `"SYNTHETIC"`).
    pub source_mode: &'static str,
    /// Primary local sensor connectivity (`"CONNECTED"`, `"DISCONNECTED"`, `"AUTH_PAUSED"`, `"ERROR"`, `"NEVER_CONNECTED"`).
    pub actual_source_connectivity: &'static str,
    /// Overall ambient data freshness (`"CURRENT"`, `"STALE"`, `"NO_DATA"`).
    pub data_freshness: &'static str,
    /// Timestamp of most recent local ingestion attempt.
    pub last_attempt_at: Option<String>,
    /// Timestamp of most recent successful local ingestion attempt.
    pub last_success_at: Option<String>,
    /// Seconds elapsed since `last_success_at`.
    pub last_success_age_s: Option<u64>,
    /// Configured ambient staleness threshold in seconds.
    pub stale_after_s: u32,
    /// Configured polling cadence in seconds.
    pub poll_interval_s: u32,
    /// Card sparkline trend window in seconds (`3600`).
    pub trend_window_s: i64,
    /// Localized Chinese operator summary when latest local attempt failed (`None` when healthy).
    pub error_summary_zh: Option<&'static str>,
    /// AirGradient Cloud historical backfill status snapshot.
    pub cloud_backfill: CloudSyncSnapshot,
    /// Enabled AirGradient ambient metric cards in `display_order`.
    pub metrics: Vec<AmbientMetricCardDto>,
    /// Outer `"pod"` compatibility block (`[AMBIGUITY-07] = A`).
    pub pod: PodSummaryCompatDto,
    /// Outer `"eight_sleep"` compatibility block carrying 14 non-biometric bed microenvironment metrics.
    pub eight_sleep: BedMicroenvViewDto,
    /// Current `display_settings` revision number.
    pub config_revision: u32,
}

/// `/api/v1/rooms/{room_id}/series` historical series DTO.
#[derive(Debug, Clone, Serialize)]
pub struct MetricSeriesDto {
    /// Wire metric identifier.
    pub metric_id: &'static str,
    /// Canonical unit string.
    pub unit: &'static str,
    /// Included when queried via `?range=24h|7d|30d|all`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<&'static str>,
    /// Window width in hours.
    pub window_h: u32,
    /// Inclusive window start UTC timestamp.
    pub start_at: String,
    /// Window end UTC timestamp (`now`).
    pub end_at: String,
    /// Data provenance (`Some("LIVE" | "SYNTHETIC")`, or `None` when bed connector is `READY`).
    pub provenance: Option<&'static str>,
    /// Response generation UTC timestamp.
    pub generated_at: String,
    /// Total raw `OBSERVED` points before downsampling.
    pub total_count: usize,
    /// Exact minimum across raw `OBSERVED` points in window.
    pub min_value: Option<f64>,
    /// Exact maximum across raw `OBSERVED` points in window.
    pub max_value: Option<f64>,
    /// Exact arithmetic mean across raw `OBSERVED` points in window.
    pub avg_value: Option<f64>,
    /// Downsampled real `[t, value]` vertices.
    pub points: Vec<TimeSeriesPoint>,
}

/// Builds the default catalog-ordered `DisplayFieldSetting` list for all 10 AirGradient metrics.
///
/// # Errors
/// Returns [`CoreError`] only if static catalog constants fail validation (unreachable).
pub fn default_ag_display_settings() -> Result<Vec<DisplayFieldSetting>, CoreError> {
    let mut out = Vec::with_capacity(ALL_AG_METRICS.len());
    for id in ALL_AG_METRICS {
        let spec = id.spec();
        out.push(DisplayFieldSetting {
            metric_id: id,
            enabled: spec.default_enabled,
            display_order: DisplayOrder::try_new(spec.default_order)?,
            label_zh: SafeLabelZh::try_new(spec.default_label_zh)?,
        });
    }
    Ok(out)
}

/// Builds the complete read-only 4SEAS room display DTO (`projection.build_display` parity).
///
/// Enforces strict `LIVE` vs `SYNTHETIC` provenance isolation: synthetic rows never leak onto a
/// `LIVE` display and vice versa.
///
/// # Errors
/// Returns [`CoreError`] on storage read failure.
pub fn build_room_display(
    store: &dyn ReadOnlyStore,
    cfg: &NodeConfig,
    cloud_provider: Option<&dyn CloudSyncStatusProvider>,
    now: UtcTimestamp,
) -> Result<RoomDisplayDto, CoreError> {
    let provenance = cfg.source.mode.provenance();
    let stale_after_u64 = u64::from(cfg.stale_after_s);

    let source_reg = store.source(&cfg.source.source_id)?;
    let last_attempt = store.latest_attempt(&cfg.source.source_id, provenance, true)?;
    let last_ok = store.last_success(&cfg.source.source_id, provenance)?;

    let connectivity = if source_reg
        .as_ref()
        .is_some_and(|s| s.status == SourceDbStatus::AuthPaused)
    {
        "AUTH_PAUSED"
    } else if let Some(ref last) = last_attempt {
        outcome_connectivity(&last.outcome).as_wire_str()
    } else {
        "NEVER_CONNECTED"
    };

    let last_success_ts = last_ok
        .as_ref()
        .map(|ok| ok.response_received_at.unwrap_or(ok.request_started_at));
    let ok_age = last_success_ts.map(|ts| non_negative_age_secs(now, ts));
    let data_freshness = match ok_age {
        None => "NO_DATA",
        Some(age) if age <= stale_after_u64 => "CURRENT",
        Some(_) => "STALE",
    };

    let error_summary_zh = match last_attempt.as_ref() {
        None => None,
        Some(att) => outcome_error_zh(&att.outcome),
    };

    let (mut config_revision, mut settings) = store.display_settings(&cfg.room_id)?;
    if settings.is_empty() {
        config_revision = 0;
        settings = default_ag_display_settings()?;
    }
    settings.sort_by_key(|s| (s.display_order.get(), s.metric_id.wire_id()));

    let mut metrics_view = Vec::new();
    for setting in settings.into_iter().filter(|s| s.enabled) {
        metrics_view.push(build_single_ambient_card(
            store,
            cfg,
            &setting,
            provenance,
            now,
            stale_after_u64,
        )?);
    }

    let cloud_backfill = match cloud_provider {
        Some(p) => p.cloud_sync_snapshot(),
        None => read_cloud_snapshot_from_meta(store, cfg)?,
    };

    let eight_sleep = build_bed_microenv_view(store, cfg, now)?;

    Ok(RoomDisplayDto {
        generated_at: now.to_rfc3339_millis_z(),
        room_id: cfg.room_id.as_str().to_owned(),
        room_name_zh: cfg.room_name_zh.as_str().to_owned(),
        source_mode: provenance.as_sql_str(),
        actual_source_connectivity: connectivity,
        data_freshness,
        last_attempt_at: last_attempt.map(|a| a.request_started_at.to_rfc3339_millis_z()),
        last_success_at: last_success_ts.map(UtcTimestamp::to_rfc3339_millis_z),
        last_success_age_s: ok_age,
        stale_after_s: cfg.stale_after_s,
        poll_interval_s: cfg.poll_interval_s,
        trend_window_s: CARD_TREND_WINDOW_SECS,
        error_summary_zh,
        cloud_backfill,
        metrics: metrics_view,
        pod: PodSummaryCompatDto {
            label_zh: "Eight Sleep Pod 6",
            status: "READY_NOT_CONNECTED",
            status_zh: "待接入",
            note_zh: "本期仅登记，不连接账号、不读取个人数据、不控制设备",
        },
        eight_sleep,
        config_revision,
    })
}

fn build_single_ambient_card(
    store: &dyn ReadOnlyStore,
    cfg: &NodeConfig,
    setting: &DisplayFieldSetting,
    provenance: DataProvenance,
    now: UtcTimestamp,
    stale_after_secs: u64,
) -> Result<AmbientMetricCardDto, CoreError> {
    let mid = setting.metric_id;
    let spec = mid.spec();
    let latest = store.latest_observation(&cfg.room_id, mid, false, provenance)?;
    let good = store.latest_observation(&cfg.room_id, mid, true, provenance)?;

    let (card_status, age_s) = evaluate_card_status(
        latest.as_ref().map(|r| r.reading.status()),
        good.as_ref().map(|g| g.time.effective_at()),
        now,
        stale_after_secs,
    );

    let since_now = now.checked_add_secs(-CARD_TREND_WINDOW_SECS).unwrap_or(now);
    let mut pts = store.series(&cfg.room_id, mid, since_now, None, None, provenance)?;
    if pts.is_empty() {
        if let Some(ref g) = good {
            let eff = g.time.effective_at();
            let since_good = eff.checked_add_secs(-CARD_TREND_WINDOW_SECS).unwrap_or(eff);
            pts = store.series(&cfg.room_id, mid, since_good, None, None, provenance)?;
        }
    }

    Ok(AmbientMetricCardDto {
        metric_id: spec.wire_id,
        label_zh: setting.label_zh.as_str().to_owned(),
        unit: spec.unit,
        value: good
            .as_ref()
            .and_then(|g| g.reading.observed_value().map(|v| v.get())),
        observed_or_received_at: good
            .as_ref()
            .map(|g| g.time.effective_at().to_rfc3339_millis_z()),
        time_basis: good.as_ref().map(|g| g.time.time_basis().as_sql_str()),
        age_s,
        status: card_status.as_wire_str(),
        latest_value_status: latest.as_ref().map(|l| l.reading.status().as_sql_str()),
        status_zh: card_status.label_zh(),
        trend: downsample_uniform(&pts, CARD_TREND_MAX_POINTS),
    })
}

fn read_cloud_snapshot_from_meta(
    store: &dyn ReadOnlyStore,
    cfg: &NodeConfig,
) -> Result<CloudSyncSnapshot, CoreError> {
    let enabled = cfg.source.cloud_backfill.enabled;
    let done = store.get_meta("ag_cloud_full_backfill_done")?.as_deref() == Some("1");
    let state = if !enabled {
        "DISABLED"
    } else if done {
        "READY"
    } else {
        "IDLE"
    };
    let total_backfilled = store
        .get_meta("ag_cloud_backfilled_observations")?
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    Ok(CloudSyncSnapshot {
        enabled,
        state: state.to_owned(),
        last_error_code: None,
        full_backfill_done: done,
        oldest_scanned_at: store.get_meta("ag_cloud_oldest_scanned_utc")?,
        last_synced_at: store.get_meta("ag_cloud_last_synced_utc")?,
        total_backfilled,
    })
}

fn build_bed_microenv_view(
    store: &dyn ReadOnlyStore,
    cfg: &NodeConfig,
    now: UtcTimestamp,
) -> Result<BedMicroenvViewDto, CoreError> {
    let bed_cfg = &cfg.bed_microenv;
    let Some(prov) = bed_cfg.mode.active_provenance() else {
        let metrics = ALL_BED_MICROENV_METRICS
            .iter()
            .copied()
            .map(|mid| {
                let spec = mid.spec();
                BedMetricCardDto {
                    metric_id: spec.wire_id,
                    label_zh: spec.default_label_zh,
                    unit: spec.unit,
                    value: None,
                    observed_or_received_at: None,
                    age_s: None,
                    status: "NO_OBSERVATION",
                    status_zh: "待接入",
                    source_rule: bed_metric_source_rule(mid),
                    trend: Vec::new(),
                    raw_level: None,
                    lookup_note: None,
                }
            })
            .collect();
        return Ok(BedMicroenvViewDto {
            provider: "eight_sleep",
            device_class: "Pod 6",
            label_zh: "床微环境",
            mode: "READY",
            api_ready: true,
            status: "READY_NOT_CONNECTED",
            status_zh: "待接入",
            metrics,
        });
    };

    let last_attempt = store.latest_attempt(&bed_cfg.source_id, prov, false)?;
    let source_row = store.source(&bed_cfg.source_id)?;
    let (conn_status, status_zh) = if source_row
        .as_ref()
        .is_some_and(|s| s.status == SourceDbStatus::AuthPaused)
    {
        ("AUTH_PAUSED", "认证失效")
    } else if let Some(ref att) = last_attempt {
        if att.outcome == "OK" {
            ("CONNECTED", "在线")
        } else {
            ("DISCONNECTED", "离线")
        }
    } else {
        ("NEVER_CONNECTED", "待接入")
    };

    let stale_after = u64::from(bed_cfg.stale_after_s);
    let since_now = now.checked_add_secs(-CARD_TREND_WINDOW_SECS).unwrap_or(now);
    let mut metrics = Vec::with_capacity(ALL_BED_MICROENV_METRICS.len());

    for mid in ALL_BED_MICROENV_METRICS {
        let spec = mid.spec();
        let good = store.latest_observation(&cfg.room_id, mid, true, prov)?;
        let mut pts = store.series(&cfg.room_id, mid, since_now, None, None, prov)?;
        if pts.is_empty() {
            if let Some(ref g) = good {
                let eff = g.time.effective_at();
                let since_good = eff.checked_add_secs(-CARD_TREND_WINDOW_SECS).unwrap_or(eff);
                pts = store.series(&cfg.room_id, mid, since_good, None, None, prov)?;
            }
        }

        // `[AMBIGUITY-07] = A`: Always evaluate age and freshness from `effective_at()`!
        let age_s = good
            .as_ref()
            .map(|g| non_negative_age_secs(now, g.time.effective_at()));
        let (m_status, m_status_zh) = match age_s {
            None => ("NO_DATA", "暂无数据"),
            Some(a) if a <= stale_after => ("CURRENT", "实时"),
            Some(_) => ("STALE", "已过期"),
        };

        let val_opt = good
            .as_ref()
            .and_then(|g| g.reading.observed_value().map(|v| v.get()));
        let (raw_level, lookup_note) = match val_opt {
            Some(v) if is_side_level_temp_metric(mid) => {
                let lvl = inverse_celsius_to_level(v);
                let rounded_c = v.round() as i64;
                (Some(lvl), Some(format!("Level {lvl:+} → {rounded_c}℃")))
            }
            _ => (None, None),
        };

        let tail_start = pts.len().saturating_sub(CARD_TREND_MAX_POINTS);
        let trend = pts.get(tail_start..).unwrap_or(&[]).to_vec();

        metrics.push(BedMetricCardDto {
            metric_id: spec.wire_id,
            label_zh: spec.default_label_zh,
            unit: spec.unit,
            value: val_opt,
            observed_or_received_at: good
                .as_ref()
                .map(|g| g.time.effective_at().to_rfc3339_millis_z()),
            age_s,
            status: m_status,
            status_zh: m_status_zh,
            source_rule: bed_metric_source_rule(mid),
            trend,
            raw_level,
            lookup_note,
        });
    }

    Ok(BedMicroenvViewDto {
        provider: "eight_sleep",
        device_class: "Pod 6",
        label_zh: "Eight Sleep Pod 6",
        mode: bed_cfg.mode.as_wire_str(),
        api_ready: true,
        status: conn_status,
        status_zh,
        metrics,
    })
}

/// Resolves `(source_id, provenance)` backing historical reads for `metric` (`None` when bed connector is `READY`).
#[must_use]
pub fn resolve_history_source(
    cfg: &NodeConfig,
    metric: MetricId,
) -> Option<(SourceId, DataProvenance)> {
    if metric.is_airgradient_space() {
        Some((cfg.source.source_id.clone(), cfg.source.mode.provenance()))
    } else {
        cfg.bed_microenv
            .mode
            .active_provenance()
            .map(|p| (cfg.bed_microenv.source_id.clone(), p))
    }
}

/// Builds a historical series DTO for either `?hours=1..24` or `?range=24h|7d|30d|all` (`projection.build_series` parity).
///
/// # Errors
/// Returns [`CoreError::MetricNotAllowed`] for unknown/excluded biometric metrics,
/// [`CoreError::InvalidHours`] if `hours` is outside `1..=24`, or [`CoreError::Storage`].
pub fn build_metric_series(
    store: &dyn ReadOnlyStore,
    cfg: &NodeConfig,
    query: SeriesQuery,
    now: UtcTimestamp,
) -> Result<MetricSeriesDto, CoreError> {
    let metric = MetricId::from_wire_id(&query.metric_raw)
        .map_err(|_| CoreError::MetricNotAllowed(query.metric_raw.clone()))?;
    let spec = metric.spec();
    let backing = resolve_history_source(cfg, metric);

    match query.selector {
        SeriesWindowSelector::Range(range_key) => {
            let (window_h, since) = match range_key.fixed_hours() {
                Some(h) => {
                    let delta = -(i64::from(h) * 3_600);
                    (h, now.checked_add_secs(delta).unwrap_or(now))
                }
                None => {
                    let default_since = now.checked_add_secs(-24 * 3_600).unwrap_or(now);
                    if let Some((_, prov)) = backing.as_ref() {
                        let bounds = store.series_bounds(&cfg.room_id, metric, *prov)?;
                        if let (true, Some(min_t)) = (bounds.count > 0, bounds.min_t) {
                            let span_s = (now.signed_secs_since(min_t)).max(3_600) as f64;
                            let h = ((span_s / 3_600.0).ceil() as u32).max(1);
                            (h, min_t)
                        } else {
                            (24, default_since)
                        }
                    } else {
                        (24, default_since)
                    }
                }
            };

            let (provenance, total_count, min_value, max_value, avg_value, points) =
                if let Some((_, prov)) = backing {
                    let sum = store.series_summarized_minmax(
                        &cfg.room_id,
                        metric,
                        since,
                        MODAL_MINMAX_MAX_POINTS,
                        prov,
                    )?;
                    (
                        Some(prov.as_sql_str()),
                        sum.total_count,
                        sum.min_value,
                        sum.max_value,
                        sum.avg_value,
                        sum.points,
                    )
                } else {
                    (None, 0, None, None, None, Vec::new())
                };

            Ok(MetricSeriesDto {
                metric_id: spec.wire_id,
                unit: spec.unit,
                range: Some(range_key.as_wire_str()),
                window_h,
                start_at: since.to_rfc3339_millis_z(),
                end_at: now.to_rfc3339_millis_z(),
                provenance,
                generated_at: now.to_rfc3339_millis_z(),
                total_count,
                min_value,
                max_value,
                avg_value,
                points,
            })
        }
        SeriesWindowSelector::Hours(hours) => {
            if !(1..=HISTORY_MAX_HOURS).contains(&hours) {
                return Err(CoreError::InvalidHours(hours.to_string()));
            }
            let since = now
                .checked_add_secs(-(i64::from(hours) * 3_600))
                .unwrap_or(now);

            let (provenance, total_count, min_value, max_value, avg_value, points) =
                if let Some((_, prov)) = backing {
                    let raw = store.series(
                        &cfg.room_id,
                        metric,
                        since,
                        None,
                        Some(SERIES_FETCH_LIMIT),
                        prov,
                    )?;
                    let (cnt, min_v, max_v, avg_v) = summarize_points(&raw);
                    let down = downsample_uniform(&raw, HISTORY_SERIES_MAX_POINTS);
                    (Some(prov.as_sql_str()), cnt, min_v, max_v, avg_v, down)
                } else {
                    (None, 0, None, None, None, Vec::new())
                };

            Ok(MetricSeriesDto {
                metric_id: spec.wire_id,
                unit: spec.unit,
                range: None,
                window_h: u32::from(hours),
                start_at: since.to_rfc3339_millis_z(),
                end_at: now.to_rfc3339_millis_z(),
                provenance,
                generated_at: now.to_rfc3339_millis_z(),
                total_count,
                min_value,
                max_value,
                avg_value,
                points,
            })
        }
    }
}

fn summarize_points(pts: &[TimeSeriesPoint]) -> (usize, Option<f64>, Option<f64>, Option<f64>) {
    if pts.is_empty() {
        return (0, None, None, None);
    }
    let mut min_v = f64::INFINITY;
    let mut max_v = f64::NEG_INFINITY;
    let mut sum = 0.0_f64;
    for p in pts {
        let v = p.value.get();
        if v < min_v {
            min_v = v;
        }
        if v > max_v {
            max_v = v;
        }
        sum += v;
    }
    let avg = sum / (pts.len() as f64);
    (pts.len(), Some(min_v), Some(max_v), Some(avg))
}

fn non_negative_age_secs(now: UtcTimestamp, ts: UtcTimestamp) -> u64 {
    let diff = now.signed_secs_since(ts);
    if diff <= 0 {
        0
    } else {
        u64::try_from(diff).unwrap_or(u64::MAX)
    }
}

const fn is_side_level_temp_metric(mid: MetricId) -> bool {
    matches!(
        mid,
        MetricId::PodBedTempLevelC
            | MetricId::PodTargetBedTempLevelC
            | MetricId::PodLeftBedTempLevelC
            | MetricId::PodLeftTargetTempLevelC
            | MetricId::PodRightBedTempLevelC
            | MetricId::PodRightTargetTempLevelC
    )
}

fn inverse_celsius_to_level(celsius_val: f64) -> i16 {
    let mut best_lvl: i16 = 0;
    let mut best_dist = f64::INFINITY;
    for &(lvl, c) in &RAW_TO_CELSIUS_MAP {
        let dist = (f64::from(c) - celsius_val).abs();
        if dist < best_dist {
            best_dist = dist;
            best_lvl = lvl;
        }
    }
    best_lvl
}

const fn bed_metric_source_rule(mid: MetricId) -> &'static str {
    match mid {
        MetricId::PodBedTempLevelC => "currentDeviceLevel -> RAW_TO_CELSIUS_MAP",
        MetricId::PodTargetBedTempLevelC => "TargetHeatingLevel -> RAW_TO_CELSIUS_MAP",
        MetricId::PodRoomTempC => "timeseries.tempRoomC[-1]",
        MetricId::PodLeftBedTempLevelC => "devices.leftHeatingLevel -> RAW_TO_CELSIUS_MAP",
        MetricId::PodLeftTargetTempLevelC => "devices.leftTargetHeatingLevel -> RAW_TO_CELSIUS_MAP",
        MetricId::PodRightBedTempLevelC => "devices.rightHeatingLevel -> RAW_TO_CELSIUS_MAP",
        MetricId::PodRightTargetTempLevelC => {
            "devices.rightTargetHeatingLevel -> RAW_TO_CELSIUS_MAP"
        }
        MetricId::PodLeftHeatingActive => "devices.leftNowHeating (1 = running)",
        MetricId::PodRightHeatingActive => "devices.rightNowHeating (1 = running)",
        MetricId::PodNightMeasuredBedTempMeanC => "trends latest session mean(timeseries.tempBedC)",
        MetricId::PodLeftTorsoAngleDeg => "base.left.torso.currentAngle",
        MetricId::PodLeftLegAngleDeg => "base.left.leg.currentAngle",
        MetricId::PodRightTorsoAngleDeg => "base.right.torso.currentAngle",
        MetricId::PodRightLegAngleDeg => "base.right.leg.currentAngle",
        _ => "airgradient",
    }
}
