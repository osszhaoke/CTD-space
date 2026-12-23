//! Transport- and storage-agnostic domain contracts (`ReadOnlyStore`, `LedgerWriter`,
//! `AdminSettingsWriter`, `QueryService`, `Clock`, and `CloudSyncStatusProvider`).
//!
//! Notice how sovereignty capabilities from `ctds-governance` are enforced directly in trait
//! method signatures:
//! - [`AdminSettingsWriter::save_display_settings`] requires `&LoopbackAdminCap`;
//! - [`QueryService`] data methods require `&ReadAccessCap`.

use ctds_governance::{LoopbackAdminCap, ReadAccessCap};
use ctds_ledger::{EvidenceChainEntry, Sha256Digest};
use ctds_types::{
    AttemptId, CapabilityDescriptor, DataProvenance, DisplayFieldSetting, FiniteF64,
    IngestionAttemptRecord, MetricId, ObservationRecord, RoomId, SourceDbStatus, SourceId,
    SourceRegistration, UtcTimestamp,
};
use serde::{Deserialize, Serialize, Serializer};

use crate::env_window::{EnvWindowDto, EnvWindowQuery};
use crate::error::CoreError;
use crate::projection::{MetricSeriesDto, RoomDisplayDto, SeriesQuery};
use crate::timeline::TimelineDto;

/// Single `[timestamp, finite_value]` point in a stored observation series.
///
/// Serializes on the wire as a 2-element JSON array `["YYYY-MM-DDTHH:MM:SS.sssZ", 12.3]`
/// matching the legacy 4SEAS frontend chart contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeSeriesPoint {
    /// Effective observation timestamp in UTC (`provider_observed_at` if present, else `gateway_received_at`).
    pub t: UtcTimestamp,
    /// Validated finite measurement value.
    pub value: FiniteF64,
}

impl Serialize for TimeSeriesPoint {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        (self.t.to_rfc3339_millis_z(), self.value.get()).serialize(serializer)
    }
}

/// Pre-summarized time-series result allowing storage engines to stream large multi-year histories
/// in `O(max_points)` bounded memory without materializing every raw row in RAM.
#[derive(Debug, Clone, PartialEq)]
pub struct SummarizedSeries {
    /// Total count of `OBSERVED` rows in the window prior to downsampling.
    pub total_count: usize,
    /// Exact minimum value across all raw `OBSERVED` rows in the window.
    pub min_value: Option<f64>,
    /// Exact maximum value across all raw `OBSERVED` rows in the window.
    pub max_value: Option<f64>,
    /// Exact arithmetic mean across all raw `OBSERVED` rows in the window.
    pub avg_value: Option<f64>,
    /// Peak-preserving Min-Max downsampled `[t, value]` vertices (`<= max_points`).
    pub points: Vec<TimeSeriesPoint>,
}
/// Summary count and time span of stored `OBSERVED` points for a `(room_id, metric_id, provenance)` tuple.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SeriesBounds {
    /// Total count of `OBSERVED` rows.
    pub count: u64,
    /// Earliest effective observation timestamp.
    pub min_t: Option<UtcTimestamp>,
    /// Latest effective observation timestamp.
    pub max_t: Option<UtcTimestamp>,
}

/// Row counts across the local append-only ledger tables (used by `self-test` and diagnostics).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LedgerCounts {
    /// Rows in `source_registration`.
    pub sources: u64,
    /// Rows in `ingestion_attempt`.
    pub attempts: u64,
    /// Rows in `observation`.
    pub observations: u64,
    /// Rows in `evidence_chain`.
    pub evidence_entries: u64,
}

/// Receipt returned by [`LedgerWriter::append_attempt_batch`] after atomic transaction commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendReceipt {
    /// Committed `attempt_id`.
    pub attempt_id: AttemptId,
    /// Count of newly inserted (non-duplicate) observation rows.
    pub observations_inserted: u32,
    /// Newly appended hash-chained `evidence_chain` entry.
    pub evidence_entry: EvidenceChainEntry,
}

/// Read-only snapshot of AirGradient Cloud historical backfill state (replaces the legacy
/// `store._cloud_backfill_mgr` monkey-patch with a clean, thread-safe value object).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudSyncSnapshot {
    /// Whether cloud backfill is enabled in runtime configuration.
    pub enabled: bool,
    /// Operational state (`"DISABLED"`, `"IDLE"`, `"SYNCING"`, `"READY"`, `"RATE_LIMITED"`, `"AUTH_PAUSED"`, `"ERROR"`).
    pub state: String,
    /// Most recent error code if degraded (`None` when healthy).
    pub last_error_code: Option<String>,
    /// True once historical backward pagination has reached `cloud_earliest_date` or empty pages.
    pub full_backfill_done: bool,
    /// Oldest historical UTC timestamp scanned so far.
    pub oldest_scanned_at: Option<String>,
    /// Most recent successful cloud sync UTC timestamp.
    pub last_synced_at: Option<String>,
    /// Cumulative backfilled observation rows written.
    pub total_backfilled: u64,
}

/// Optional live status provider injected from the cloud backfill supervisor into `QueryService`.
pub trait CloudSyncStatusProvider: Send + Sync {
    /// Returns the latest non-blocking cloud sync status snapshot.
    fn cloud_sync_snapshot(&self) -> CloudSyncSnapshot;
}

/// Injectable UTC clock abstraction enabling deterministic tests without ambient `Utc::now()` side effects.
pub trait Clock: Send + Sync {
    /// Current UTC timestamp.
    fn now_utc(&self) -> UtcTimestamp;
}

/// Read-only persistence port (implemented over `?mode=ro&immutable=1` SQLite connections in `ctds-storage`).
pub trait ReadOnlyStore: Send + Sync {
    /// Looks up a registered source row by `source_id`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on database read or row hydration failure.
    fn source(&self, source_id: &SourceId) -> Result<Option<SourceRegistration>, CoreError>;

    /// Fetches the most recent `ingestion_attempt` for `(source_id, provenance)`.
    ///
    /// When `exclude_cloud` is `true`, cloud backfill attempts (`outcome LIKE 'CLOUD_%'`) are skipped
    /// so primary local device connectivity reflects real-time local HTTP/MQTT health.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn latest_attempt(
        &self,
        source_id: &SourceId,
        provenance: DataProvenance,
        exclude_cloud: bool,
    ) -> Result<Option<IngestionAttemptRecord>, CoreError>;

    /// Fetches the most recent successful local attempt (`OK`, `MQTT_OK`, `MQTT_DUPLICATE`).
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn last_success(
        &self,
        source_id: &SourceId,
        provenance: DataProvenance,
    ) -> Result<Option<IngestionAttemptRecord>, CoreError>;

    /// Fetches the latest observation row for `(room_id, metric, provenance)`, optionally restricted
    /// to `value_status = 'OBSERVED'`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn latest_observation(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        observed_only: bool,
        provenance: DataProvenance,
    ) -> Result<Option<ObservationRecord>, CoreError>;

    /// Fetches ascending `(effective_at, value)` `OBSERVED` points with `effective_at >= since`
    /// (and `< until_exclusive` if specified), bounded by optional `limit`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn series(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        since: UtcTimestamp,
        until_exclusive: Option<UtcTimestamp>,
        limit: Option<usize>,
        provenance: DataProvenance,
    ) -> Result<Vec<TimeSeriesPoint>, CoreError>;

    /// Fetches `(count, min_t, max_t)` bounds for all `OBSERVED` rows of `(room_id, metric, provenance)`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn series_bounds(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        provenance: DataProvenance,
    ) -> Result<SeriesBounds, CoreError>;

    /// Streams `OBSERVED` points with `effective_at >= since`, returning exact full-window summary
    /// statistics and peak-preserving Min-Max downsampled vertices (`<= max_points`).
    ///
    /// Storage adapters may override this to stream rows in `O(max_points)` memory; the default
    /// implementation delegates to [`Self::series`] + [`crate::downsample::downsample_minmax`].
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn series_summarized_minmax(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        since: UtcTimestamp,
        max_points: usize,
        provenance: DataProvenance,
    ) -> Result<SummarizedSeries, CoreError> {
        let raw = self.series(room_id, metric, since, None, None, provenance)?;
        if raw.is_empty() {
            return Ok(SummarizedSeries {
                total_count: 0,
                min_value: None,
                max_value: None,
                avg_value: None,
                points: Vec::new(),
            });
        }
        let mut min_v = f64::INFINITY;
        let mut max_v = f64::NEG_INFINITY;
        let mut sum = 0.0_f64;
        for p in &raw {
            let v = p.value.get();
            if v < min_v {
                min_v = v;
            }
            if v > max_v {
                max_v = v;
            }
            sum += v;
        }
        let total_count = raw.len();
        let avg_v = sum / (total_count as f64);
        let points = crate::downsample::downsample_minmax(&raw, max_points);
        Ok(SummarizedSeries {
            total_count,
            min_value: Some(min_v),
            max_value: Some(max_v),
            avg_value: Some(avg_v),
            points,
        })
    }

    /// Fetches all observation rows (both `OBSERVED` and non-`OBSERVED`) for `(room_id, source_id, metric, provenance)`
    /// inside half-open UTC interval `[start_inclusive, end_exclusive)` ordered by `effective_at ASC`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn window_observations(
        &self,
        room_id: &RoomId,
        source_id: &SourceId,
        metric: MetricId,
        start_inclusive: UtcTimestamp,
        end_exclusive: UtcTimestamp,
        provenance: DataProvenance,
    ) -> Result<Vec<ObservationRecord>, CoreError>;

    /// Fetches sorted `gateway_received_at` timestamps of local `RECEIPT_ONLY` `OBSERVED` points
    /// inside `[start_inclusive, end_inclusive]` (used for `±45s` local-first cloud deduplication and `>=270s` gap detection).
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn local_receipt_timestamps(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        start_inclusive: UtcTimestamp,
        end_inclusive: UtcTimestamp,
        provenance: DataProvenance,
    ) -> Result<Vec<UtcTimestamp>, CoreError>;

    /// Lists distinct allowlisted `MetricId`s confirmed by at least one `LIVE` `OBSERVED` reading on `source_id`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn verified_live_metrics(&self, source_id: &SourceId) -> Result<Vec<MetricId>, CoreError>;

    /// Fetches `(config_revision, ordered_display_settings)` for `room_id` (falling back to catalog defaults if empty).
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn display_settings(
        &self,
        room_id: &RoomId,
    ) -> Result<(u32, Vec<DisplayFieldSetting>), CoreError>;

    /// Reads a key from the `meta` key-value table.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn get_meta(&self, key: &str) -> Result<Option<String>, CoreError>;

    /// Reads aggregate table counts.
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn counts(&self) -> Result<LedgerCounts, CoreError>;
}

impl<T: ReadOnlyStore + ?Sized> ReadOnlyStore for std::sync::Arc<T> {
    fn source(&self, source_id: &SourceId) -> Result<Option<SourceRegistration>, CoreError> {
        (**self).source(source_id)
    }

    fn latest_attempt(
        &self,
        source_id: &SourceId,
        provenance: DataProvenance,
        exclude_cloud: bool,
    ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
        (**self).latest_attempt(source_id, provenance, exclude_cloud)
    }

    fn last_success(
        &self,
        source_id: &SourceId,
        provenance: DataProvenance,
    ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
        (**self).last_success(source_id, provenance)
    }

    fn latest_observation(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        observed_only: bool,
        provenance: DataProvenance,
    ) -> Result<Option<ObservationRecord>, CoreError> {
        (**self).latest_observation(room_id, metric, observed_only, provenance)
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
        (**self).series(room_id, metric, since, until_exclusive, limit, provenance)
    }

    fn series_bounds(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        provenance: DataProvenance,
    ) -> Result<SeriesBounds, CoreError> {
        (**self).series_bounds(room_id, metric, provenance)
    }

    fn series_summarized_minmax(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        since: UtcTimestamp,
        max_points: usize,
        provenance: DataProvenance,
    ) -> Result<SummarizedSeries, CoreError> {
        (**self).series_summarized_minmax(room_id, metric, since, max_points, provenance)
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
        (**self).window_observations(
            room_id,
            source_id,
            metric,
            start_inclusive,
            end_exclusive,
            provenance,
        )
    }

    fn local_receipt_timestamps(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        start_inclusive: UtcTimestamp,
        end_inclusive: UtcTimestamp,
        provenance: DataProvenance,
    ) -> Result<Vec<UtcTimestamp>, CoreError> {
        (**self).local_receipt_timestamps(
            room_id,
            metric,
            start_inclusive,
            end_inclusive,
            provenance,
        )
    }

    fn verified_live_metrics(&self, source_id: &SourceId) -> Result<Vec<MetricId>, CoreError> {
        (**self).verified_live_metrics(source_id)
    }

    fn display_settings(
        &self,
        room_id: &RoomId,
    ) -> Result<(u32, Vec<DisplayFieldSetting>), CoreError> {
        (**self).display_settings(room_id)
    }

    fn get_meta(&self, key: &str) -> Result<Option<String>, CoreError> {
        (**self).get_meta(key)
    }

    fn counts(&self) -> Result<LedgerCounts, CoreError> {
        (**self).counts()
    }
}

/// Append-only ledger write port (implemented by the single-writer SQLite actor in `ctds-storage`).
pub trait LedgerWriter: Send + Sync {
    /// Registers or updates a source's metadata row in `source_registration`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on write failure.
    fn upsert_source(&self, reg: SourceRegistration) -> Result<(), CoreError>;

    /// Updates `source_registration.status` and `updated_at`.
    ///
    /// # Errors
    /// Returns [`CoreError`] on write failure.
    fn set_source_status(
        &self,
        source_id: &SourceId,
        status: SourceDbStatus,
        updated_at: UtcTimestamp,
    ) -> Result<(), CoreError>;

    /// Atomically appends an `ingestion_attempt`, deduplicated `observation` rows (`INSERT OR IGNORE` by 64-hex `event_id`),
    /// and the linked `evidence_chain` entry in a single `BEGIN IMMEDIATE` transaction.
    ///
    /// # Errors
    /// Returns [`CoreError`] if transaction or hash-chain linkage fails.
    fn append_attempt_batch(
        &self,
        attempt: IngestionAttemptRecord,
        observations: Vec<ObservationRecord>,
        payload_jcs_hash: Option<Sha256Digest>,
    ) -> Result<AppendReceipt, CoreError>;

    /// Upserts a non-secret checkpoint key in `meta` (e.g. cloud backfill cursor).
    ///
    /// # Errors
    /// Returns [`CoreError`] on write failure.
    fn set_meta(&self, key: String, value: String) -> Result<(), CoreError>;

    /// Atomically increments a decimal `u64` counter in `meta` inside the single-writer transaction
    /// and returns the updated counter value (eliminating cross-task read-modify-write races).
    ///
    /// # Errors
    /// Returns [`CoreError`] on write failure.
    fn increment_meta_u64(&self, key: String, delta: u64) -> Result<u64, CoreError>;
}

/// Loopback-only administrative display settings write port.
pub trait AdminSettingsWriter: Send + Sync {
    /// Atomically replaces `display_settings` for `room_id` and increments `config_revision`.
    ///
    /// Compile-time capability gate: callers **must** present a valid `&LoopbackAdminCap`.
    ///
    /// # Errors
    /// Returns [`CoreError`] if patch validation or database write fails.
    fn save_display_settings(
        &self,
        cap: &LoopbackAdminCap,
        room_id: &RoomId,
        fields: Vec<DisplayFieldSetting>,
        updated_at: UtcTimestamp,
    ) -> Result<u32, CoreError>;
}

/// `/healthz` liveness DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthDto {
    /// Liveness status (`"ok"`).
    pub status: &'static str,
}

/// `/readyz` readiness DTO (`HTTP 200` when `ready == true`, `HTTP 503` otherwise).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadinessDto {
    /// True when the primary source is registered with status `ACTIVE`.
    pub ready: bool,
    /// Current `source_registration.status` or `"UNREGISTERED"`.
    pub source_status: String,
}

/// `/api/v1/rooms` room inventory DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomsListDto {
    /// Primary bound room ID.
    pub room_id: RoomId,
    /// Ordered list of registered room IDs.
    pub rooms: Vec<RoomId>,
}

/// Compatibility `"pod5"` / `"pod"` descriptor inside `/api/v1/sources/capabilities` (`[AMBIGUITY-07] = A`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PodReadyDescriptorDto {
    /// Provider slug (`"eight_sleep"`).
    pub provider: &'static str,
    /// Device class (`"Pod 6"`).
    pub device_class: &'static str,
    /// Placeholder status (`"READY_NOT_CONNECTED"`).
    pub status: &'static str,
    /// Chinese device label (`"Eight Sleep Pod 6"`).
    pub label_zh: &'static str,
    /// Chinese status text (`"待接入"`).
    pub status_zh: &'static str,
    /// Privacy boundary note.
    pub note_zh: &'static str,
    /// Always empty in capability advertisement so personal metrics can never be toggled on.
    pub metrics: Vec<String>,
}

/// `/api/v1/sources/capabilities` response DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitiesDto {
    /// Advertised AirGradient indoor air metric capabilities (`include_legacy = true`).
    pub airgradient: Vec<CapabilityDescriptor>,
    /// Outer `"pod5"` compatibility key preserved for zero frontend breakage (`[AMBIGUITY-07] = A`).
    pub pod5: PodReadyDescriptorDto,
    /// Active protocol specification reference.
    pub doc_ref: &'static str,
}

/// `/api/v1/admin/display-fields` `GET` / `PATCH` response DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminDisplayFieldsDto {
    /// Bound room identifier (`Some` on `GET`, omitted/optional on `PATCH` if desired, or included cleanly).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room_id: Option<RoomId>,
    /// Current monotonic display configuration revision.
    pub config_revision: u32,
    /// Ordered display field settings.
    pub fields: Vec<DisplayFieldSetting>,
}

/// Transport-agnostic northbound read-only query facade (consumable by `ctds-http`, CLI, or future MCP adapter).
pub trait QueryService: Send + Sync {
    /// Liveness check (`/healthz`).
    fn health(&self, cap: &ReadAccessCap) -> HealthDto;

    /// Primary source readiness check (`/readyz`).
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage read failure.
    fn readiness(&self, cap: &ReadAccessCap) -> Result<ReadinessDto, CoreError>;

    /// Registered room list (`/api/v1/rooms`).
    fn rooms(&self, cap: &ReadAccessCap) -> RoomsListDto;

    /// Primary 4SEAS cockpit room projection (`/api/v1/rooms/{room_id}/display`).
    ///
    /// # Errors
    /// Returns [`CoreError::RoomNotFound`] if `room_id` is unknown, or [`CoreError::Storage`].
    fn room_display(&self, cap: &ReadAccessCap, room_id: &str)
        -> Result<RoomDisplayDto, CoreError>;

    /// Historical metric time series (`/api/v1/rooms/{room_id}/series`).
    ///
    /// # Errors
    /// Returns [`CoreError`] on invalid room, disallowed metric, invalid hours/range, or storage error.
    fn metric_series(
        &self,
        cap: &ReadAccessCap,
        room_id: &str,
        query: SeriesQuery,
    ) -> Result<MetricSeriesDto, CoreError>;

    /// 24-hour nearest-neighbor hourly timeline (`/api/v1/rooms/{room_id}/timeline`).
    ///
    /// # Errors
    /// Returns [`CoreError`] on invalid room, invalid hours (`1..=24`), or storage error.
    fn room_timeline(
        &self,
        cap: &ReadAccessCap,
        room_id: &str,
        hours: u8,
    ) -> Result<TimelineDto, CoreError>;

    /// Metric capability catalog (`/api/v1/sources/capabilities`).
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn capabilities(&self, cap: &ReadAccessCap) -> Result<CapabilitiesDto, CoreError>;

    /// Current display field settings (`/api/v1/admin/display-fields`).
    ///
    /// # Errors
    /// Returns [`CoreError`] on storage failure.
    fn admin_display_fields(&self, cap: &ReadAccessCap)
        -> Result<AdminDisplayFieldsDto, CoreError>;

    /// PTDS P0 half-open `[start_at, end_at)` cross-space environmental window (`/api/v1/environment/window`).
    ///
    /// # Errors
    /// Returns [`CoreError::InvalidWindowParams`], [`CoreError::WindowTooLarge`],
    /// [`CoreError::WindowInFuture`], or [`CoreError::Storage`].
    fn environment_window(
        &self,
        cap: &ReadAccessCap,
        query: EnvWindowQuery,
    ) -> Result<EnvWindowDto, CoreError>;
}
