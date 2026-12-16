//! Zero-interpolation downsampling algorithms (`downsample_uniform` and peak-preserving `downsample_minmax`).
//!
//! Every emitted vertex is guaranteed to be an exact stored [`TimeSeriesPoint`] from the ledger;
//! synthetic intermediate timestamps or averaged values are never fabricated.

use crate::ports::TimeSeriesPoint;

/// Default maximum sparkline points for 1-hour metric cards (`projection.TREND_POINTS`).
pub const CARD_TREND_MAX_POINTS: usize = 120;

/// Default maximum points for `?hours=1..24` chart queries (`projection.HISTORY_POINTS`).
pub const HISTORY_SERIES_MAX_POINTS: usize = 288;

/// Default maximum peak-preserving vertices for `?range=24h|7d|30d|all` modal charts (`projection.MODAL_MAX_POINTS`).
pub const MODAL_MINMAX_MAX_POINTS: usize = 360;

/// Stride-based endpoint-preserving downsampler matching `projection._downsample(points, n)`.
///
/// Always retains the exact first and last points when `points.len() > max_points` and `max_points >= 2`.
#[must_use]
pub fn downsample_uniform(points: &[TimeSeriesPoint], max_points: usize) -> Vec<TimeSeriesPoint> {
    if max_points == 0 {
        return Vec::new();
    }
    if points.len() <= max_points {
        return points.to_vec();
    }
    if max_points == 1 {
        return points.last().copied().into_iter().collect();
    }

    let len_f = points.len() as f64;
    let max_f = max_points as f64;
    let step = len_f / max_f;

    let mut out = Vec::with_capacity(max_points);
    for i in 0..(max_points - 1) {
        let idx = ((i as f64) * step) as usize;
        if let Some(&pt) = points.get(idx) {
            out.push(pt);
        }
    }
    if let Some(&last) = points.last() {
        out.push(last);
    }
    out
}

/// Peak-preserving Min-Max downsampler matching `projection._downsample_minmax(points, n)`.
///
/// ## Invariants
/// 1. **Zero Fabrication**: Every output point is an unmodified element of `points`.
/// 2. **Chronological Monotonicity**: If `points` is non-decreasing in timestamp, the output is
///    strictly ordered by original slice index (hence non-decreasing in timestamp).
/// 3. **Extrema Preservation**: Both the global minimum and global maximum of `points` (as well as
///    every bucket's local minimum and maximum) are preserved whenever `max_points >= 4`.
#[must_use]
pub fn downsample_minmax(points: &[TimeSeriesPoint], max_points: usize) -> Vec<TimeSeriesPoint> {
    if points.len() <= max_points || max_points < 4 {
        return points.to_vec();
    }
    let Some(&first) = points.first() else {
        return Vec::new();
    };
    let Some(&last) = points.last() else {
        return Vec::new();
    };
    let middle = points.get(1..points.len() - 1).unwrap_or(&[]);
    let n_buckets = ((max_points - 2) / 2).max(1);
    let step = (middle.len() as f64) / (n_buckets as f64);

    let mut out = Vec::with_capacity(max_points);
    out.push(first);

    for b in 0..n_buckets {
        let lo = ((b as f64) * step) as usize;
        let hi = if b + 1 < n_buckets {
            (((b + 1) as f64) * step) as usize
        } else {
            middle.len()
        };
        if lo >= hi {
            continue;
        }
        let Some(chunk) = middle.get(lo..hi) else {
            continue;
        };
        let Some((min_idx, &min_pt)) = chunk
            .iter()
            .enumerate()
            .min_by(|(ia, pa), (ib, pb)| (pa.value, *ia).cmp(&(pb.value, *ib)))
        else {
            continue;
        };
        let Some((max_idx, &max_pt)) = chunk
            .iter()
            .enumerate()
            .max_by(|(ia, pa), (ib, pb)| (pa.value, *ia).cmp(&(pb.value, *ib)))
        else {
            continue;
        };

        if min_idx == max_idx {
            out.push(min_pt);
        } else if min_idx < max_idx {
            out.push(min_pt);
            out.push(max_pt);
        } else {
            out.push(max_pt);
            out.push(min_pt);
        }
    }

    out.push(last);
    out
}
