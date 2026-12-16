//! 24-hour whole-hour nearest-neighbor timeline builder (`build_hourly_timeline`).
//!
//! Strictly zero interpolation: each hourly anchor resolves to the nearest real stored observation
//! within `±30 minutes` (`1800s`) via `O(log n)` binary search, or `null` when absent.

use ctds_types::{MetricId, UtcTimestamp, ALL_BED_MICROENV_METRICS};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::config_model::NodeConfig;
use crate::error::CoreError;
use crate::ports::{ReadOnlyStore, TimeSeriesPoint};
use crate::projection::{
    default_ag_display_settings, resolve_history_source, HISTORY_MAX_HOURS, SERIES_FETCH_LIMIT,
};

/// Nearest-neighbor matching tolerance around each hourly anchor (`30 minutes = 1800s`).
pub const TIMELINE_TOLERANCE_SECS: i64 = 1_800;

/// Single metric cell inside [`TimelineNodeDto::values`] when a reading falls within `±30 min`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TimelineCellDto {
    /// Real observed finite value (never interpolated).
    pub value: f64,
    /// Exact UTC timestamp of the matched stored observation.
    pub observed_at: String,
}

/// Single hourly (or final `is_now`) column node inside [`TimelineDto::nodes`].
#[derive(Debug, Clone, Serialize)]
pub struct TimelineNodeDto {
    /// 0-based chronological node index (`0..=hours`).
    pub index: usize,
    /// Anchor UTC timestamp (`YYYY-MM-DDTHH:MM:SS.sssZ`).
    pub t: String,
    /// `true` only for the final `now` node.
    pub is_now: bool,
    /// Map from `metric_id` wire string to `TimelineCellDto` or JSON `null`.
    pub values: Map<String, Value>,
}

/// `/api/v1/rooms/{room_id}/timeline` response DTO.
#[derive(Debug, Clone, Serialize)]
pub struct TimelineDto {
    /// Monitored room identifier.
    pub room_id: String,
    /// Requested window width in hours (`1..=24`).
    pub window_h: u8,
    /// Generation UTC timestamp.
    pub generated_at: String,
    /// Nearest-neighbor tolerance in seconds (`1800`).
    pub tolerance_s: i64,
    /// `hours` whole-hour nodes ending at current top-of-hour, plus 1 trailing `is_now` node.
    pub nodes: Vec<TimelineNodeDto>,
}

/// Finds the nearest point in ascending `sorted_points` within `tolerance_secs` of `target`
/// (`projection._nearest` binary-search parity, breaking ties toward the earlier point).
#[must_use]
pub fn nearest_within_tolerance(
    sorted_points: &[TimeSeriesPoint],
    target: UtcTimestamp,
    tolerance_secs: i64,
) -> Option<TimelineCellDto> {
    if sorted_points.is_empty() {
        return None;
    }
    let tol_ms = tolerance_secs.saturating_mul(1_000);
    let lo = sorted_points.partition_point(|pt| pt.t < target);

    let mut best: Option<(TimeSeriesPoint, i64)> = None;
    let candidates = [lo.checked_sub(1), Some(lo)];
    for idx_opt in candidates.into_iter().flatten() {
        if let Some(&pt) = sorted_points.get(idx_opt) {
            let diff_ms = (pt.t.as_unix_millis() - target.as_unix_millis()).abs();
            if diff_ms <= tol_ms {
                let replace = match best {
                    None => true,
                    Some((_, best_diff)) => diff_ms < best_diff,
                };
                if replace {
                    best = Some((pt, diff_ms));
                }
            }
        }
    }

    best.map(|(pt, _)| TimelineCellDto {
        value: pt.value.get(),
        observed_at: pt.t.to_rfc3339_millis_z(),
    })
}

/// Builds the `hours + 1`-node nearest-neighbor timeline DTO (`projection.build_timeline` parity).
///
/// # Errors
/// Returns [`CoreError::InvalidHours`] if `hours` is outside `1..=24`, or [`CoreError::Storage`].
pub fn build_hourly_timeline(
    store: &dyn ReadOnlyStore,
    cfg: &NodeConfig,
    hours: u8,
    now: UtcTimestamp,
) -> Result<TimelineDto, CoreError> {
    if !(1..=HISTORY_MAX_HOURS).contains(&hours) {
        return Err(CoreError::InvalidHours(hours.to_string()));
    }

    let top_epoch = now.as_unix_secs().div_euclid(3_600) * 3_600;
    let top = UtcTimestamp::from_unix_secs(top_epoch)?;

    let mut anchors = Vec::with_capacity(usize::from(hours) + 1);
    for i in 0..hours {
        let back_hours = i64::from(hours - 1 - i);
        let anchor = top.checked_add_secs(-(back_hours * 3_600)).unwrap_or(top);
        anchors.push(anchor);
    }
    anchors.push(now);

    let first_anchor = anchors.first().copied().unwrap_or(top);
    let since = first_anchor
        .checked_add_secs(-TIMELINE_TOLERANCE_SECS)
        .unwrap_or(first_anchor);

    let (_, mut settings) = store.display_settings(&cfg.room_id)?;
    if settings.is_empty() {
        settings = default_ag_display_settings()?;
    }
    settings.sort_by_key(|s| (s.display_order.get(), s.metric_id.wire_id()));

    let mut metric_ids: Vec<MetricId> = settings
        .into_iter()
        .filter(|s| s.enabled)
        .map(|s| s.metric_id)
        .collect();
    metric_ids.extend_from_slice(&ALL_BED_MICROENV_METRICS);

    let mut per_metric_series: Vec<(MetricId, Vec<TimeSeriesPoint>)> =
        Vec::with_capacity(metric_ids.len());
    for mid in &metric_ids {
        let pts = match resolve_history_source(cfg, *mid) {
            Some((_, prov)) => store.series(
                &cfg.room_id,
                *mid,
                since,
                None,
                Some(SERIES_FETCH_LIMIT),
                prov,
            )?,
            None => Vec::new(),
        };
        per_metric_series.push((*mid, pts));
    }

    let total_anchors = anchors.len();
    let mut nodes = Vec::with_capacity(total_anchors);
    for (idx, &anchor_t) in anchors.iter().enumerate() {
        let mut values = Map::with_capacity(per_metric_series.len());
        for (mid, pts) in &per_metric_series {
            let cell_val = match nearest_within_tolerance(pts, anchor_t, TIMELINE_TOLERANCE_SECS) {
                Some(cell) => {
                    serde_json::to_value(cell).map_err(|e| CoreError::Storage(e.to_string()))?
                }
                None => Value::Null,
            };
            values.insert(mid.wire_id().to_owned(), cell_val);
        }
        nodes.push(TimelineNodeDto {
            index: idx,
            t: anchor_t.to_rfc3339_millis_z(),
            is_now: idx + 1 == total_anchors,
            values,
        });
    }

    Ok(TimelineDto {
        room_id: cfg.room_id.as_str().to_owned(),
        window_h: hours,
        generated_at: now.to_rfc3339_millis_z(),
        tolerance_s: TIMELINE_TOLERANCE_SECS,
        nodes,
    })
}
