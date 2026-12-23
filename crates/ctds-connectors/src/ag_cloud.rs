//! Read-only AirGradient Cloud API v1 resumable historical backfill, `>=270s` gap healer,
//! and `±45s` local-first twin deduplicator (`cloud_backfill.py` parity & hardening).
//!
//! ## Safety & Isolation Invariants
//! 1. **Local-First Authority**: Cloud points within `±45s` of an existing local `RECEIPT_ONLY`
//!    observation are skipped (`O(log n)` binary search) so local MQTT/HTTP data is never shadowed.
//! 2. **Natural-Key Idempotency**: Every cloud observation uses
//!    `NaturalEventKey::ProviderTimestamped { scope: ScopeHash12, observed_at }` and
//!    `ObservationTime::ProviderObserved`, making repeated window scans 100% idempotent.
//! 3. **Fault & Secret Isolation**: Cloud errors (`401`/`403`/`429`/network) never pause local
//!    HTTP/MQTT collection, and `cloud_api_token` / `cloud_location_id` are scrubbed from all logs.

use std::sync::{RwLock, RwLockReadGuard};
use std::time::Duration;

use chrono::{Datelike, Timelike};
use ctds_core::{
    Clock, CloudSyncSnapshot, CloudSyncStatusProvider, LedgerWriter, NodeConfig, ReadOnlyStore,
};
use ctds_governance::redact_diagnostic_line;
use ctds_ledger::{parse_strict_json, NaturalEventKey, ScopeHash12, Sha256Digest};
use ctds_types::{
    is_allowed_ag_cloud_base_url, CloudApiToken, CloudLocationId, IngestionAttemptRecord, MetricId,
    ObservationTime, UtcTimestamp,
};
use reqwest::Client;
use serde_json::Value;
use tokio::sync::Notify;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::ag_http::{
    next_attempt_id, normalize_airgradient_payload, AgMappingProfile, AgNormalizeContext,
    AG_MAX_PAYLOAD_BYTES,
};
use crate::error::ConnectorError;
use crate::tls::{
    classify_reqwest_error, parse_retry_after_header, read_bounded_body, BoundedBodyOutcome,
};

/// Hard 4 MiB response size cap per AirGradient Cloud API page.
pub const MAX_CLOUD_PAGE_BYTES: usize = 4 * 1024 * 1024;
/// 3-hour window width for `/measures/raw` recent history queries (`<= 200` points per call).
pub const CLOUD_RAW_WINDOW_SECS: i64 = 3 * 3_600;
/// 48-hour recent horizon served by `/measures/raw` before switching to `/measures/past`.
pub const CLOUD_RAW_HORIZON_SECS: i64 = 48 * 3_600;
/// 9-day window width for `/measures/past` deep archive queries.
pub const CLOUD_PAST_WINDOW_SECS: i64 = 9 * 86_400;
/// `±45s` local-first deduplication tolerance around `RECEIPT_ONLY` local points.
pub const LOCAL_TWIN_TOLERANCE_SECS: i64 = 45;
/// Local telemetry gap threshold (`270s` = 4.5 min) triggering immediate cloud gap healing.
pub const GAP_HEAL_THRESHOLD_SECS: i64 = 270;
/// Default earliest historical archive cutoff (`2022-01-01T00:00:00Z`).
pub const DEFAULT_CLOUD_EARLIEST_UTC: &str = "2022-01-01T00:00:00Z";

/// `meta` key recording `"1"` once backward archive scan reaches `earliest_date`.
pub const META_FULL_DONE: &str = "ag_cloud_full_backfill_done";
/// `meta` key recording the oldest historical UTC timestamp scanned so far.
pub const META_OLDEST_SCANNED: &str = "ag_cloud_oldest_scanned_utc";
/// `meta` key recording the latest recent gap-heal UTC timestamp synced.
pub const META_LAST_SYNCED: &str = "ag_cloud_last_synced_utc";
/// `meta` key recording cumulative backfilled observation count.
pub const META_TOTAL_WRITTEN: &str = "ag_cloud_backfilled_observations";

/// Cloud measures endpoint window tier (`/measures/raw` vs `/measures/past`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudWindowEndpoint {
    /// Recent fine-grained `/measures/raw` endpoint.
    Raw,
    /// Historical archive `/measures/past` endpoint.
    Past,
}

impl CloudWindowEndpoint {
    const fn path_segment(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Past => "past",
        }
    }
}

/// Thread-safe live cloud backfill status tracker implementing [`CloudSyncStatusProvider`]
/// (replaces the legacy `store._cloud_backfill_mgr` monkey-patch).
pub struct CloudSyncTracker {
    state: RwLock<CloudSyncSnapshot>,
    wake_notify: Notify,
}

impl std::fmt::Debug for CloudSyncTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudSyncTracker").finish_non_exhaustive()
    }
}

impl CloudSyncTracker {
    /// Initializes a tracker from `cfg` and persisted `meta` keys in `reader`.
    #[must_use]
    pub fn from_store(cfg: &NodeConfig, reader: &dyn ReadOnlyStore) -> Self {
        let enabled = cfg.source.cloud_backfill.enabled;
        let done = reader.get_meta(META_FULL_DONE).ok().flatten().as_deref() == Some("1");
        let initial_state = if !enabled {
            "DISABLED"
        } else if done {
            "READY"
        } else {
            "IDLE"
        };
        let total_backfilled = reader
            .get_meta(META_TOTAL_WRITTEN)
            .ok()
            .flatten()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        let snap = CloudSyncSnapshot {
            enabled,
            state: initial_state.to_owned(),
            last_error_code: None,
            full_backfill_done: done,
            oldest_scanned_at: reader.get_meta(META_OLDEST_SCANNED).ok().flatten(),
            last_synced_at: reader.get_meta(META_LAST_SYNCED).ok().flatten(),
            total_backfilled,
        };
        Self {
            state: RwLock::new(snap),
            wake_notify: Notify::new(),
        }
    }

    /// Wakes the background cloud backfill loop immediately (e.g. after a `>=270s` local MQTT gap).
    pub fn trigger_gap_check(&self) {
        self.wake_notify.notify_one();
    }

    /// Awaits the next gap-check wakeup notification.
    pub async fn notified(&self) {
        self.wake_notify.notified().await;
    }

    /// Updates operational state and optional error code, refreshing persisted cursors from `reader`.
    pub fn update_from_store(
        &self,
        enabled: bool,
        state_code: &str,
        last_error_code: Option<String>,
        reader: &dyn ReadOnlyStore,
    ) {
        let done = reader.get_meta(META_FULL_DONE).ok().flatten().as_deref() == Some("1");
        let total_backfilled = reader
            .get_meta(META_TOTAL_WRITTEN)
            .ok()
            .flatten()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let oldest = reader.get_meta(META_OLDEST_SCANNED).ok().flatten();
        let last_synced = reader.get_meta(META_LAST_SYNCED).ok().flatten();

        if let Ok(mut guard) = self.state.write() {
            guard.enabled = enabled;
            guard.state = if enabled {
                state_code.to_owned()
            } else {
                "DISABLED".to_owned()
            };
            guard.last_error_code = last_error_code;
            guard.full_backfill_done = done;
            guard.oldest_scanned_at = oldest;
            guard.last_synced_at = last_synced;
            guard.total_backfilled = total_backfilled;
        }
    }

    fn read_guard(&self) -> Option<RwLockReadGuard<'_, CloudSyncSnapshot>> {
        self.state.read().ok()
    }
}

impl CloudSyncStatusProvider for CloudSyncTracker {
    fn cloud_sync_snapshot(&self) -> CloudSyncSnapshot {
        match self.read_guard() {
            Some(g) => g.clone(),
            None => CloudSyncSnapshot {
                enabled: false,
                state: "DISABLED".to_owned(),
                last_error_code: None,
                full_backfill_done: false,
                oldest_scanned_at: None,
                last_synced_at: None,
                total_backfilled: 0,
            },
        }
    }
}

/// Formats a [`UtcTimestamp`] as basic ISO-8601 UTC (`YYYYMMDDTHHMMSSZ`) required by AirGradient v1 query parameters.
#[must_use]
pub fn format_ag_cloud_basic_utc(ts: UtcTimestamp) -> String {
    let dt = ts.as_datetime_utc();
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        dt.year(),
        dt.month(),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second()
    )
}

/// Parses an AirGradient Cloud timestamp string into a [`UtcTimestamp`].
///
/// Accepts:
/// 1. Strict RFC 3339 with explicit `Z` or `±HH:MM` offset (`-00:00` rejected);
/// 2. Date-only `"YYYY-MM-DD"` -> `"YYYY-MM-DDT00:00:00Z"`;
/// 3. Basic ISO-8601 with explicit offset `"YYYYMMDDTHHMMSSZ"` or `"YYYYMMDDTHHMMSS+HH:MM"`.
///
/// Rejects naive datetime strings lacking timezone indicators (fixing legacy `cloud_backfill.py:99`).
///
/// # Errors
/// Returns [`ConnectorError::InvalidPayload`] if `raw` is malformed or lacks timezone information.
pub fn parse_ag_cloud_timestamp(raw: &str) -> Result<UtcTimestamp, ConnectorError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(ConnectorError::InvalidPayload {
            reason: "empty cloud timestamp".to_owned(),
        });
    }

    let normalized = if s.len() == 10
        && s.as_bytes().get(4) == Some(&b'-')
        && s.as_bytes().get(7) == Some(&b'-')
    {
        format!("{s}T00:00:00Z")
    } else if s.len() == 16
        && s.as_bytes().get(8) == Some(&b'T')
        && matches!(s.as_bytes().get(15), Some(b'Z' | b'z'))
    {
        let y = s.get(0..4).unwrap_or("");
        let mo = s.get(4..6).unwrap_or("");
        let d = s.get(6..8).unwrap_or("");
        let h = s.get(9..11).unwrap_or("");
        let mi = s.get(11..13).unwrap_or("");
        let sec = s.get(13..15).unwrap_or("");
        format!("{y}-{mo}-{d}T{h}:{mi}:{sec}Z")
    } else if s.len() == 21
        && s.as_bytes().get(8) == Some(&b'T')
        && matches!(s.as_bytes().get(15), Some(b'+' | b'-'))
    {
        let y = s.get(0..4).unwrap_or("");
        let mo = s.get(4..6).unwrap_or("");
        let d = s.get(6..8).unwrap_or("");
        let h = s.get(9..11).unwrap_or("");
        let mi = s.get(11..13).unwrap_or("");
        let sec = s.get(13..15).unwrap_or("");
        let off = s.get(15..21).unwrap_or("");
        format!("{y}-{mo}-{d}T{h}:{mi}:{sec}{off}")
    } else if let Some(prefix) = s.strip_suffix('z') {
        format!("{prefix}Z")
    } else {
        s.to_owned()
    };

    UtcTimestamp::parse_rfc3339_strict(&normalized).map_err(|e| ConnectorError::InvalidPayload {
        reason: e.to_string(),
    })
}

/// Checks in `O(log n)` via binary search whether `sorted_local` contains any timestamp within
/// `±tolerance_secs` of `target`.
#[must_use]
pub fn has_nearby_local_timestamp(
    sorted_local: &[UtcTimestamp],
    target: UtcTimestamp,
    tolerance_secs: i64,
) -> bool {
    if sorted_local.is_empty() {
        return false;
    }
    let tol_ms = tolerance_secs.saturating_mul(1_000);
    let idx = sorted_local.partition_point(|ts| *ts < target);
    for cand_idx in [idx.checked_sub(1), Some(idx)].into_iter().flatten() {
        if let Some(&cand) = sorted_local.get(cand_idx) {
            if (cand.as_unix_millis() - target.as_unix_millis()).abs() <= tol_ms {
                return true;
            }
        }
    }
    false
}

/// Read-only AirGradient Public API v1 HTTP client.
pub struct AirGradientCloudClient {
    http: Client,
    base_url: String,
    location_id: CloudLocationId,
    scope_hash: ScopeHash12,
    api_token: CloudApiToken,
}

impl std::fmt::Debug for AirGradientCloudClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AirGradientCloudClient")
            .field("base_url", &self.base_url)
            .field("scope_hash", &self.scope_hash)
            .field("api_token", &"[REDACTED]")
            .finish()
    }
}

impl AirGradientCloudClient {
    /// Constructs a validated read-only Cloud API client.
    ///
    /// # Errors
    /// Returns [`ConnectorError::InvalidConfig`] if `base_url` fails [`is_allowed_ag_cloud_base_url`].
    pub fn new(
        http: Client,
        base_url: impl Into<String>,
        location_id: CloudLocationId,
        api_token: CloudApiToken,
        sandbox_mode: bool,
    ) -> Result<Self, ConnectorError> {
        let clean_base = base_url.into().trim_end_matches('/').to_owned();
        if !is_allowed_ag_cloud_base_url(&clean_base, sandbox_mode) {
            return Err(ConnectorError::InvalidConfig {
                reason: "disallowed cloud_api_base_url",
            });
        }
        let parsed =
            reqwest::Url::parse(&clean_base).map_err(|_| ConnectorError::InvalidConfig {
                reason: "invalid cloud_api_base_url",
            })?;
        if !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.as_str().contains('\\')
        {
            return Err(ConnectorError::InvalidConfig {
                reason: "disallowed credentials or backslash in cloud_api_base_url",
            });
        }
        if !sandbox_mode
            && (parsed.scheme() != "https"
                || parsed.host_str() != Some("api.airgradient.com")
                || parsed.port().is_some())
        {
            return Err(ConnectorError::InvalidConfig {
                reason: "cloud_api_base_url must resolve strictly to https://api.airgradient.com",
            });
        }
        let loc_str = location_id.to_string();
        let scope_hash = ScopeHash12::derive("ag-cloud-loc", &loc_str);
        Ok(Self {
            http,
            base_url: clean_base,
            location_id,
            scope_hash,
            api_token,
        })
    }

    /// Returns the 12-hex anonymized location scope hash.
    #[must_use]
    pub const fn scope_hash(&self) -> &ScopeHash12 {
        &self.scope_hash
    }

    /// Fetches one historical JSON array window (`raw` or `past`) over `[start_at, end_at]`.
    ///
    /// Returns `(parsed_array, raw_bytes, 200)` (`HTTP 404` empty bucket maps cleanly to empty array).
    ///
    /// # Errors
    /// Returns [`ConnectorError`] with scrubbed details on auth (`401`/`403`), rate-limit (`429`),
    /// oversize (`> 4 MiB`), timeout, or malformed JSON.
    pub async fn fetch_window(
        &self,
        endpoint: CloudWindowEndpoint,
        start_at: UtcTimestamp,
        end_at: UtcTimestamp,
    ) -> Result<(Vec<Value>, Vec<u8>, u16), ConnectorError> {
        let url = format!(
            "{}/public/api/v1/locations/{}/measures/{}",
            self.base_url,
            self.location_id.get(),
            endpoint.path_segment()
        );
        let from_str = format_ag_cloud_basic_utc(start_at);
        let to_str = format_ag_cloud_basic_utc(end_at);

        let resp = self
            .http
            .get(&url)
            .query(&[
                ("token", self.api_token.expose_token()),
                ("from", from_str.as_str()),
                ("to", to_str.as_str()),
            ])
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await
            .map_err(|e| scrub_cloud_transport_error(classify_reqwest_error(e)))?;

        let status = resp.status().as_u16();
        let retry_after = parse_retry_after_header(resp.headers());
        if status == 404 {
            return Ok((Vec::new(), b"[]".to_vec(), 200));
        }
        if status == 401 || status == 403 {
            return Err(ConnectorError::AuthRejected {
                reason: "CLOUD_AUTH_REJECTED",
            });
        }
        if status == 429 {
            return Err(ConnectorError::RateLimited { retry_after });
        }
        if status != 200 {
            return Err(ConnectorError::HttpStatus {
                status,
                is_oauth_token_endpoint: false,
                is_optional_sub_endpoint: false,
            });
        }

        let raw_bytes = match read_bounded_body(resp, MAX_CLOUD_PAGE_BYTES)
            .await
            .map_err(scrub_cloud_transport_error)?
        {
            BoundedBodyOutcome::Bytes(b) => b,
            BoundedBodyOutcome::TooLarge => {
                return Err(ConnectorError::PayloadTooLarge {
                    outcome_code: "CLOUD_TOO_LARGE",
                    max_bytes: MAX_CLOUD_PAGE_BYTES,
                });
            }
        };

        let val = parse_strict_json(&raw_bytes, MAX_CLOUD_PAGE_BYTES)?;
        let Value::Array(items) = val else {
            return Err(ConnectorError::InvalidPayload {
                reason: "expected JSON array of cloud measures".to_owned(),
            });
        };
        Ok((items, raw_bytes, 200))
    }
}

fn scrub_cloud_transport_error(err: ConnectorError) -> ConnectorError {
    match err {
        ConnectorError::Transport {
            outcome_code,
            detail,
        } => {
            let cloud_code = match outcome_code {
                "TIMEOUT" => "CLOUD_TIMEOUT",
                "REDIRECT_REFUSED" => "CLOUD_REDIRECT_REFUSED",
                _ => "CLOUD_NO_CONNECTION",
            };
            ConnectorError::Transport {
                outcome_code: cloud_code,
                detail: redact_diagnostic_line(&detail),
            }
        }
        other => other,
    }
}

/// Statistics returned after ingesting a single cloud backfill window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CloudWindowSummary {
    /// Raw items returned in the Cloud JSON array.
    pub records_fetched: usize,
    /// Records skipped because a local `RECEIPT_ONLY` twin already existed within `±45s`.
    pub skipped_local_twins: usize,
    /// Newly inserted observation rows committed to SQLite.
    pub observations_written: u32,
}

/// Summary returned after one complete resumable cloud backfill + gap-heal pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudSyncPassSummary {
    /// Operational state at the end of the pass (`"DISABLED"`, `"SYNCING"`, `"READY"`).
    pub state: &'static str,
    /// True once backward archive pagination has reached `earliest_date`.
    pub full_backfill_done: bool,
    /// Number of HTTP window requests executed during this pass.
    pub windows_scanned: usize,
    /// Total new observations inserted across all windows in this pass.
    pub observations_written: u64,
}

/// Request envelope specifying a single AirGradient Cloud pagination window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloudWindowRequest {
    /// Target API endpoint (`/measures/raw` or `/measures/past`).
    pub endpoint: CloudWindowEndpoint,
    /// Inclusive window start UTC timestamp.
    pub start_at: UtcTimestamp,
    /// Inclusive window end UTC timestamp.
    pub end_at: UtcTimestamp,
}

/// Fetches one `[start_at, end_at]` cloud window, skips `±45s` local twins, normalizes all records
/// with `ObservationTime::ProviderObserved`, and commits them atomically (`ingest_cloud_window` parity).
///
/// # Errors
/// Records a `CLOUD_*` failure attempt in `writer` and propagates [`ConnectorError`] so the cloud
/// supervisor can back off without pausing local HTTP/MQTT.
pub async fn ingest_cloud_window(
    reader: &dyn ReadOnlyStore,
    writer: &dyn LedgerWriter,
    cfg: &NodeConfig,
    client: &AirGradientCloudClient,
    window: CloudWindowRequest,
    clock: &dyn Clock,
) -> Result<CloudWindowSummary, ConnectorError> {
    let CloudWindowRequest {
        endpoint,
        start_at,
        end_at,
    } = window;
    let provenance = cfg.source.mode.provenance();
    let req_started = clock.now_utc();
    let attempt_id = next_attempt_id("ag-cloud", req_started)?;

    let (items, raw_bytes, http_status) =
        match client.fetch_window(endpoint, start_at, end_at).await {
            Ok(ok) => ok,
            Err(err) => {
                let resp_at = clock.now_utc();
                let (code, status_opt) = classify_cloud_attempt_failure(&err);
                let fail_attempt = IngestionAttemptRecord {
                    attempt_id,
                    source_id: cfg.source.source_id.clone(),
                    request_started_at: req_started,
                    response_received_at: Some(resp_at),
                    outcome: code,
                    http_status: status_opt,
                    payload_sha256: None,
                    data_provenance: provenance,
                    observations_written: 0,
                };
                let _ = writer.append_attempt_batch(fail_attempt, Vec::new(), None);
                return Err(err);
            }
        };

    let received_at = clock.now_utc();
    let pad_secs = LOCAL_TWIN_TOLERANCE_SECS + 15;
    let local_start = start_at.checked_add_secs(-pad_secs).unwrap_or(start_at);
    let local_end = end_at.checked_add_secs(pad_secs).unwrap_or(end_at);
    let local_ts = reader.local_receipt_timestamps(
        &cfg.room_id,
        MetricId::Pm25,
        local_start,
        local_end,
        provenance,
    )?;

    let upper_bound = end_at.checked_add_secs(1).unwrap_or(end_at);
    let mut all_observations = Vec::new();
    let mut skipped_local_twins = 0usize;

    for item in &items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let ts_raw = obj
            .get("timestamp")
            .or_else(|| obj.get("date"))
            .and_then(Value::as_str);
        let Some(ts_str) = ts_raw else {
            continue;
        };
        let Ok(obs_at) = parse_ag_cloud_timestamp(ts_str) else {
            continue;
        };
        if obs_at < start_at || obs_at > upper_bound {
            continue;
        }
        if has_nearby_local_timestamp(&local_ts, obs_at, LOCAL_TWIN_TOLERANCE_SECS) {
            skipped_local_twins += 1;
            continue;
        }

        let item_bytes = match serde_json::to_vec(item) {
            Ok(b) => b,
            Err(_) => continue,
        };
        let nat_key = NaturalEventKey::ProviderTimestamped {
            scope: client.scope_hash().clone(),
            observed_at: obs_at,
        };
        let time = ObservationTime::ProviderObserved {
            provider_observed_at: obs_at,
            gateway_received_at: received_at,
        };
        if let Ok(batch) = normalize_airgradient_payload(
            &item_bytes,
            AG_MAX_PAYLOAD_BYTES,
            &AgNormalizeContext {
                source_id: &cfg.source.source_id,
                room_id: &cfg.room_id,
                natural_key: &nat_key,
                time,
                provenance,
                profile: AgMappingProfile::CloudApi,
            },
        ) {
            all_observations.extend(batch.observations);
        }
    }

    let page_sha = Sha256Digest::hash_bytes(&raw_bytes);
    let attempt = IngestionAttemptRecord {
        attempt_id,
        source_id: cfg.source.source_id.clone(),
        request_started_at: req_started,
        response_received_at: Some(received_at),
        outcome: "CLOUD_BACKFILL_OK".to_owned(),
        http_status: Some(http_status),
        payload_sha256: Some(page_sha.to_hex()),
        data_provenance: provenance,
        observations_written: u32::try_from(all_observations.len()).unwrap_or(0),
    };
    let receipt = writer.append_attempt_batch(attempt, all_observations, Some(page_sha))?;

    if receipt.observations_inserted > 0 {
        writer.increment_meta_u64(
            META_TOTAL_WRITTEN.to_owned(),
            u64::from(receipt.observations_inserted),
        )?;
    }

    Ok(CloudWindowSummary {
        records_fetched: items.len(),
        skipped_local_twins,
        observations_written: receipt.observations_inserted,
    })
}

/// Executes one resumable cloud backfill + recent gap-heal pass (`cloud_backfill.sync_once` parity).
///
/// # Errors
/// Propagates [`ConnectorError`] if an active cloud window fetch or ledger write fails.
#[allow(clippy::too_many_arguments)]
pub async fn sync_cloud_backfill_once(
    reader: &dyn ReadOnlyStore,
    writer: &dyn LedgerWriter,
    cfg: &NodeConfig,
    client: &AirGradientCloudClient,
    clock: &dyn Clock,
    cancel: &CancellationToken,
    inter_window_pause: Duration,
    max_past_windows: Option<usize>,
) -> Result<CloudSyncPassSummary, ConnectorError> {
    if !cfg.source.cloud_backfill.enabled {
        return Ok(CloudSyncPassSummary {
            state: "DISABLED",
            full_backfill_done: false,
            windows_scanned: 0,
            observations_written: 0,
        });
    }

    let now = clock.now_utc();
    let earliest_dt = match cfg.source.cloud_backfill.earliest_date {
        Some(ts) => ts,
        None => UtcTimestamp::parse_rfc3339_strict(DEFAULT_CLOUD_EARLIEST_UTC)?,
    };

    let raw_horizon_start = now
        .checked_add_secs(-CLOUD_RAW_HORIZON_SECS)
        .unwrap_or(earliest_dt)
        .max(earliest_dt);

    let gap_start = match reader.get_meta(META_LAST_SYNCED)? {
        Some(raw_sync) => parse_ag_cloud_timestamp(&raw_sync)
            .ok()
            .and_then(|ts| ts.checked_add_secs(-180))
            .map_or(raw_horizon_start, |ts| ts.max(earliest_dt)),
        None => raw_horizon_start,
    };

    let mut total_written: u64 = 0;
    let mut windows_scanned: usize = 0;

    // 1a. If host slept/powered off > 48h since `last_synced`, heal older gap via `/measures/past`
    if gap_start < raw_horizon_start {
        let mut cur = gap_start;
        while cur < raw_horizon_start && !cancel.is_cancelled() {
            let nxt = cur
                .checked_add_secs(CLOUD_PAST_WINDOW_SECS)
                .unwrap_or(raw_horizon_start)
                .min(raw_horizon_start);
            let win = ingest_cloud_window(
                reader,
                writer,
                cfg,
                client,
                CloudWindowRequest {
                    endpoint: CloudWindowEndpoint::Past,
                    start_at: cur,
                    end_at: nxt,
                },
                clock,
            )
            .await?;
            total_written = total_written.saturating_add(u64::from(win.observations_written));
            windows_scanned += 1;
            writer.set_meta(META_LAST_SYNCED.to_owned(), nxt.to_rfc3339_millis_z())?;
            cur = nxt;
            if !inter_window_pause.is_zero() {
                let _ = tokio::select! {
                    () = cancel.cancelled() => true,
                    () = sleep(inter_window_pause) => false,
                };
            }
        }
    }

    // 1b. Heal `[max(gap_start, now - 48h), now]` in 3-hour `/measures/raw` windows
    let mut cur_raw = gap_start.max(raw_horizon_start);
    if now.signed_secs_since(cur_raw) >= 60 {
        while cur_raw < now && !cancel.is_cancelled() {
            let nxt_raw = cur_raw
                .checked_add_secs(CLOUD_RAW_WINDOW_SECS)
                .unwrap_or(now)
                .min(now);
            let win = ingest_cloud_window(
                reader,
                writer,
                cfg,
                client,
                CloudWindowRequest {
                    endpoint: CloudWindowEndpoint::Raw,
                    start_at: cur_raw,
                    end_at: nxt_raw,
                },
                clock,
            )
            .await?;
            total_written = total_written.saturating_add(u64::from(win.observations_written));
            windows_scanned += 1;
            writer.set_meta(META_LAST_SYNCED.to_owned(), nxt_raw.to_rfc3339_millis_z())?;
            cur_raw = nxt_raw;
            if cur_raw < now && !inter_window_pause.is_zero() {
                let _ = tokio::select! {
                    () = cancel.cancelled() => true,
                    () = sleep(inter_window_pause) => false,
                };
            }
        }
    }

    // 2. Resumable backward deep-archive scan (`now - 48h` down to `earliest_dt`)
    let mut full_done = reader.get_meta(META_FULL_DONE)?.as_deref() == Some("1");
    if !full_done && !cancel.is_cancelled() {
        let mut cursor_end = match reader.get_meta(META_OLDEST_SCANNED)? {
            Some(raw_old) => parse_ag_cloud_timestamp(&raw_old).unwrap_or(raw_horizon_start),
            None => {
                writer.set_meta(
                    META_OLDEST_SCANNED.to_owned(),
                    raw_horizon_start.to_rfc3339_millis_z(),
                )?;
                raw_horizon_start
            }
        };

        let mut past_count = 0usize;
        while cursor_end > earliest_dt && !cancel.is_cancelled() {
            if max_past_windows.is_some_and(|lim| past_count >= lim) {
                break;
            }
            let win_start = cursor_end
                .checked_add_secs(-CLOUD_PAST_WINDOW_SECS)
                .unwrap_or(earliest_dt)
                .max(earliest_dt);
            let win = ingest_cloud_window(
                reader,
                writer,
                cfg,
                client,
                CloudWindowRequest {
                    endpoint: CloudWindowEndpoint::Past,
                    start_at: win_start,
                    end_at: cursor_end,
                },
                clock,
            )
            .await?;
            total_written = total_written.saturating_add(u64::from(win.observations_written));
            windows_scanned += 1;
            past_count += 1;
            cursor_end = win_start;
            writer.set_meta(
                META_OLDEST_SCANNED.to_owned(),
                cursor_end.to_rfc3339_millis_z(),
            )?;
            if cursor_end > earliest_dt && !inter_window_pause.is_zero() {
                let _ = tokio::select! {
                    () = cancel.cancelled() => true,
                    () = sleep(inter_window_pause) => false,
                };
            }
        }

        if cursor_end <= earliest_dt {
            writer.set_meta(META_FULL_DONE.to_owned(), "1".to_owned())?;
            full_done = true;
        }
    }

    Ok(CloudSyncPassSummary {
        state: if full_done { "READY" } else { "SYNCING" },
        full_backfill_done: full_done,
        windows_scanned,
        observations_written: total_written,
    })
}

fn classify_cloud_attempt_failure(err: &ConnectorError) -> (String, Option<u16>) {
    match err {
        ConnectorError::AuthRejected { .. } => ("CLOUD_AUTH_REJECTED".to_owned(), Some(401)),
        ConnectorError::RateLimited { .. } => ("CLOUD_RATE_LIMITED".to_owned(), Some(429)),
        ConnectorError::HttpStatus { status, .. } => {
            (format!("CLOUD_HTTP_{status}"), Some(*status))
        }
        ConnectorError::PayloadTooLarge { outcome_code, .. } => {
            ((*outcome_code).to_owned(), Some(200))
        }
        ConnectorError::Transport { outcome_code, .. } => ((*outcome_code).to_owned(), None),
        _ => ("CLOUD_INVALID_PAYLOAD".to_owned(), Some(200)),
    }
}
