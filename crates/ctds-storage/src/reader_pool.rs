//! Read-only SQLite connection pool (`SqliteReaderPool`) implementing [`ReadOnlyStore`].
//!
//! Supports two explicit read-only operating modes:
//! - [`SqliteReadMode::LiveWal`]: `SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON` for concurrent
//!   non-blocking WAL reads alongside an active [`crate::writer_actor::SqliteWriterHandle`];
//! - [`SqliteReadMode::ImmutableSnapshot`]: `file:<abs_path>?mode=ro&immutable=1` guaranteeing
//!   **zero `-wal`/`-shm` creation and zero-byte disk mutation** when inspecting frozen/historical
//!   databases (including legacy `ctds.c01.store/0.1.0` files lacking `evidence_chain`).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use ctds_core::{
    CoreError, LedgerCounts, ReadOnlyStore, SeriesBounds, SummarizedSeries, TimeSeriesPoint,
};
use ctds_ledger::{
    compute_observations_root_hash, verify_evidence_chain, EvidenceChainEntry, LedgerError,
    Sha256Digest,
};
use ctds_types::{
    AttemptId, BindingRevision, DataProvenance, DisplayFieldSetting, DisplayOrder, EventId,
    FiniteF64, IngestionAttemptRecord, MetricId, ObservationRecord, ObservationTime, RoomId,
    SafeLabelZh, SourceDbStatus, SourceId, SourceRegistration, UtcTimestamp, ValueReading,
    ALL_AG_METRICS,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::error::StorageError;
use crate::schema::{
    table_exists, LEDGER_DDL, META_EVIDENCE_LINK_MIN_SEQ, SQL_EFFECTIVE_TIME_EXPR,
};
use crate::writer_actor::{hydrate_evidence_row, run_in_place_if_multithread};

/// End-to-end cryptographic and cross-table verification summary returned by
/// [`SqliteReaderPool::verify_full_ledger`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerVerificationReport {
    /// Total `evidence_chain` entries cryptographically verified (`seq = 1..=N`).
    pub entries_verified: usize,
    /// Number of `ingestion_attempt` rows cross-verified against `evidence_chain`.
    pub cross_table_attempts_verified: usize,
    /// Number of `evidence_chain` entries whose `observations_root_hash` was recomputed directly
    /// from persisted `observation` rows via `evidence_observation_link` (or empty-set root proof).
    pub cross_table_obs_batches_verified: usize,
    /// Minimum `seq` onward covered by `evidence_observation_link` watermark (`None` on legacy unlinked DBs).
    pub min_obs_linked_seq: Option<u64>,
    /// Hex digest of the chain head (`seq = N`), if non-empty.
    pub head_entry_hash: Option<String>,
    /// Whether Ed25519 signatures were cryptographically verified against an explicit public key.
    pub signature_verified: bool,
}

/// Read-only opening discipline for [`SqliteReaderPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteReadMode {
    /// Concurrent read-only WAL access (`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`).
    LiveWal,
    /// Strict `file:<path>?mode=ro&immutable=1` zero-touch snapshot access (no `-wal`/`-shm` sidecars).
    ImmutableSnapshot,
}

#[derive(Clone)]
struct LazyFileTarget {
    raw_path: PathBuf,
    mode: SqliteReadMode,
}

/// Bounded read-only SQLite connection pool implementing [`ReadOnlyStore`].
pub struct SqliteReaderPool {
    target: LazyFileTarget,
    max_idle: usize,
    idle: Mutex<Vec<Connection>>,
}

impl std::fmt::Debug for SqliteReaderPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteReaderPool")
            .field("max_idle", &self.max_idle)
            .finish_non_exhaustive()
    }
}

impl SqliteReaderPool {
    /// Opens a read-only pool over `db_path`.
    ///
    /// If `db_path` does not exist yet (e.g. cold-start read-only preview before first daemon write),
    /// serves temporary schema-initialized in-memory reads without creating any file on disk, and
    /// automatically transitions to pooling real file connections once `db_path` appears on disk
    /// (`RT-07` fix: never locks permanently into an empty `:memory:` pool).
    ///
    /// # Errors
    /// Returns [`StorageError`] if `db_path` is a symlink or opening an existing database fails.
    pub fn open(
        db_path: impl AsRef<Path>,
        mode: SqliteReadMode,
        max_idle: usize,
    ) -> Result<Self, StorageError> {
        let raw_path = db_path.as_ref().to_path_buf();
        let exists_on_open = match fs::symlink_metadata(&raw_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(StorageError::SymlinkOrSpecialFileRejected { path: raw_path });
                }
                true
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(source) => {
                return Err(StorageError::Io {
                    path: raw_path,
                    source,
                });
            }
        };

        let pool = Self {
            target: LazyFileTarget { raw_path, mode },
            max_idle: max_idle.max(1),
            idle: Mutex::new(Vec::with_capacity(max_idle.max(1))),
        };
        if exists_on_open {
            // Eagerly open and pool 1 connection to fail fast on corrupt/unreadable files.
            let (conn, poolable) = pool.open_fresh_connection()?;
            if poolable {
                pool.checkin(conn);
            }
        }
        Ok(pool)
    }

    /// Reads the ordered `evidence_chain` entries (`seq ASC`), returning `Ok(Vec::new())` if
    /// inspecting an unmigrated legacy `ctds.c01.store/0.1.0` database without `evidence_chain`.
    ///
    /// # Errors
    /// Returns [`StorageError`] on SQLite read or digest hydration failure.
    pub fn read_evidence_chain(&self) -> Result<Vec<EvidenceChainEntry>, StorageError> {
        self.with_conn(read_evidence_chain_on_conn)
    }

    /// Cryptographically verifies `evidence_chain` (contiguity, `prev_entry_hash`, JCS `entry_hash`,
    /// and optional Ed25519 signatures) **AND** cross-verifies persisted `ingestion_attempt` and
    /// `observation` rows so direct SQLite table tampering or row deletion is caught (`RT-02`).
    ///
    /// # Errors
    /// Returns [`StorageError::Ledger`] (`SequenceDiscontinuity`, `BrokenHashChain`,
    /// `EntryHashMismatch`, `InvalidSignature`, or `CrossTableMismatch`) on the first violation.
    pub fn verify_full_ledger(
        &self,
        required_verifying_key: Option<&[u8; 32]>,
    ) -> Result<LedgerVerificationReport, StorageError> {
        self.with_conn(|conn| {
            let entries = read_evidence_chain_on_conn(conn)?;
            verify_evidence_chain(&entries, required_verifying_key)?;
            if entries.is_empty() {
                return Ok(LedgerVerificationReport {
                    entries_verified: 0,
                    cross_table_attempts_verified: 0,
                    cross_table_obs_batches_verified: 0,
                    min_obs_linked_seq: None,
                    head_entry_hash: None,
                    signature_verified: required_verifying_key.is_some(),
                });
            }

            let empty_obs_root = compute_observations_root_hash(&[])?;
            let has_link_table = table_exists(conn, "evidence_observation_link")?;
            let min_linked_seq: Option<u64> = conn
                .query_row(
                    "SELECT value FROM meta WHERE key=?1",
                    [META_EVIDENCE_LINK_MIN_SEQ],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .and_then(|s| s.parse::<u64>().ok());

            let mut att_stmt = conn.prepare(
                "SELECT attempt_id, source_id, request_started_at, response_received_at, outcome,
                        http_status, payload_sha256, data_provenance, observations_written
                 FROM ingestion_attempt WHERE attempt_id=?1",
            )?;

            let mut attempts_checked = 0usize;
            let mut obs_batches_checked = 0usize;

            for entry in &entries {
                let Some(att) = att_stmt
                    .query_row([entry.attempt_id.as_str()], hydrate_attempt_row)
                    .optional()?
                else {
                    return Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                        seq: entry.seq,
                        reason: format!(
                            "missing linked ingestion_attempt row `{}`",
                            entry.attempt_id
                        ),
                    }));
                };

                if att.source_id != entry.source_id
                    || att.data_provenance != entry.provenance
                    || att.outcome != entry.outcome
                {
                    return Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                        seq: entry.seq,
                        reason: format!(
                            "ingestion_attempt `{}` metadata diverged from evidence_chain",
                            entry.attempt_id
                        ),
                    }));
                }
                if let Some(expected_payload_sha) = entry.payload_jcs_hash {
                    let expected_hex = expected_payload_sha.to_hex();
                    if att.payload_sha256.as_deref() != Some(expected_hex.as_str()) {
                        return Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                            seq: entry.seq,
                            reason: format!(
                                "ingestion_attempt `{}` payload_sha256 diverged from evidence_chain",
                                entry.attempt_id
                            ),
                        }));
                    }
                }
                attempts_checked += 1;

                if entry.observations_root_hash == empty_obs_root {
                    if has_link_table {
                        let seq_i64 = i64::try_from(entry.seq).unwrap_or(i64::MAX);
                        let link_cnt: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM evidence_observation_link WHERE seq=?1",
                            [seq_i64],
                            |r| r.get(0),
                        )?;
                        if link_cnt != 0 {
                            return Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                                seq: entry.seq,
                                reason: "unexpected observation links on empty-observation entry"
                                    .to_owned(),
                            }));
                        }
                    }
                    obs_batches_checked += 1;
                } else if has_link_table {
                    let seq_i64 = i64::try_from(entry.seq).unwrap_or(i64::MAX);
                    let link_cnt: i64 = conn.query_row(
                        "SELECT COUNT(*) FROM evidence_observation_link WHERE seq=?1",
                        [seq_i64],
                        |r| r.get(0),
                    )?;
                    let must_be_linked =
                        link_cnt > 0 || min_linked_seq.is_some_and(|min_s| entry.seq >= min_s);
                    if must_be_linked {
                        if link_cnt == 0 {
                            return Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                                seq: entry.seq,
                                reason: "missing evidence_observation_link rows for non-empty batch"
                                    .to_owned(),
                            }));
                        }
                        let mut join_stmt = conn.prepare_cached(
                            "SELECT o.event_id, o.source_id, o.room_id, o.metric_id, o.value_status,
                                    o.value, o.unit, o.provider_observed_at, o.gateway_received_at,
                                    o.time_basis, o.mapping_version, o.data_provenance,
                                    o.source_event_identity, o.revision
                             FROM evidence_observation_link l
                             INNER JOIN observation o ON o.event_id = l.event_id
                             WHERE l.seq=?1
                             ORDER BY l.ord ASC",
                        )?;
                        let rows = join_stmt.query_map([seq_i64], hydrate_observation_row)?;
                        let mut loaded_obs =
                            Vec::with_capacity(usize::try_from(link_cnt).unwrap_or(0));
                        for r in rows {
                            loaded_obs.push(r?);
                        }
                        if loaded_obs.len() != usize::try_from(link_cnt).unwrap_or(usize::MAX) {
                            return Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                                seq: entry.seq,
                                reason: "one or more linked observation rows were deleted from observation table"
                                    .to_owned(),
                            }));
                        }
                        let recomputed_root: Sha256Digest =
                            compute_observations_root_hash(&loaded_obs)?;
                        if recomputed_root != entry.observations_root_hash {
                            return Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                                seq: entry.seq,
                                reason: format!(
                                    "observation table tampering detected: expected root {}, recomputed {}",
                                    entry.observations_root_hash, recomputed_root
                                ),
                            }));
                        }
                        obs_batches_checked += 1;
                    }
                }
            }

            Ok(LedgerVerificationReport {
                entries_verified: entries.len(),
                cross_table_attempts_verified: attempts_checked,
                cross_table_obs_batches_verified: obs_batches_checked,
                min_obs_linked_seq: min_linked_seq,
                head_entry_hash: entries.last().map(|e| e.entry_hash.to_hex()),
                signature_verified: required_verifying_key.is_some(),
            })
        })
    }

    /// Returns `(Connection, is_poolable_real_file)`.
    fn open_fresh_connection(&self) -> Result<(Connection, bool), StorageError> {
        let raw_path = &self.target.raw_path;
        let canonical_path = match fs::symlink_metadata(raw_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(StorageError::SymlinkOrSpecialFileRejected {
                        path: raw_path.clone(),
                    });
                }
                fs::canonicalize(raw_path).map_err(|source| StorageError::Io {
                    path: raw_path.clone(),
                    source,
                })?
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let conn = Connection::open_in_memory()?;
                conn.execute_batch(LEDGER_DDL)?;
                conn.pragma_update(None, "query_only", "ON")?;
                return Ok((conn, false));
            }
            Err(source) => {
                return Err(StorageError::Io {
                    path: raw_path.clone(),
                    source,
                });
            }
        };

        match self.target.mode {
            SqliteReadMode::LiveWal => {
                let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
                let conn = Connection::open_with_flags(&canonical_path, flags)?;
                conn.pragma_update(None, "busy_timeout", 5_000_i64)?;
                conn.pragma_update(None, "query_only", "ON")?;
                Ok((conn, true))
            }
            SqliteReadMode::ImmutableSnapshot => {
                let uri = format_sqlite_immutable_uri(&canonical_path);
                let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX;
                let conn = Connection::open_with_flags(uri, flags)?;
                conn.pragma_update(None, "query_only", "ON")?;
                Ok((conn, true))
            }
        }
    }

    fn checkout(&self) -> Result<(Connection, bool), StorageError> {
        if let Ok(mut guard) = self.idle.lock() {
            if let Some(conn) = guard.pop() {
                return Ok((conn, true));
            }
        }
        self.open_fresh_connection()
    }

    fn checkin(&self, conn: Connection) {
        if let Ok(mut guard) = self.idle.lock() {
            if guard.len() < self.max_idle {
                guard.push(conn);
            }
        }
    }

    fn with_conn<T, F>(&self, op: F) -> Result<T, StorageError>
    where
        F: FnOnce(&Connection) -> Result<T, StorageError>,
    {
        run_in_place_if_multithread(|| {
            let (conn, poolable) = self.checkout()?;
            let res = op(&conn);
            if poolable {
                self.checkin(conn);
            }
            res
        })
    }
}

fn read_evidence_chain_on_conn(conn: &Connection) -> Result<Vec<EvidenceChainEntry>, StorageError> {
    if !table_exists(conn, "evidence_chain")? {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(
        "SELECT seq, prev_entry_hash, attempt_id, source_id, data_provenance, recorded_at,
                outcome, payload_jcs_hash, observations_root_hash, entry_hash, ed25519_signature_hex
         FROM evidence_chain ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map([], hydrate_evidence_row)?;
    let mut out = Vec::new();
    for item in rows {
        out.push(item?);
    }
    Ok(out)
}

fn format_sqlite_immutable_uri(canonical_path: &Path) -> String {
    let raw = canonical_path.to_string_lossy();
    let escaped = raw
        .replace('%', "%25")
        .replace('?', "%3f")
        .replace('#', "%23");
    format!("file:{escaped}?mode=ro&immutable=1")
}

impl ReadOnlyStore for SqliteReaderPool {
    fn source(&self, source_id: &SourceId) -> Result<Option<SourceRegistration>, CoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT source_id, provider, device_class, room_id, binding_revision,
                        configuration_version, status, capability_version, updated_at
                 FROM source_registration WHERE source_id=?1",
            )?;
            stmt.query_row([source_id.as_str()], hydrate_source_row)
                .optional()
                .map_err(StorageError::from)
        })
        .map_err(CoreError::from)
    }

    fn latest_attempt(
        &self,
        source_id: &SourceId,
        provenance: DataProvenance,
        exclude_cloud: bool,
    ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
        self.with_conn(|conn| {
            let sql = if exclude_cloud {
                "SELECT attempt_id, source_id, request_started_at, response_received_at, outcome,
                        http_status, payload_sha256, data_provenance, observations_written
                 FROM ingestion_attempt
                 WHERE source_id=?1 AND data_provenance=?2 AND outcome NOT LIKE 'CLOUD_%'
                 ORDER BY request_started_at DESC, rowid DESC LIMIT 1"
            } else {
                "SELECT attempt_id, source_id, request_started_at, response_received_at, outcome,
                        http_status, payload_sha256, data_provenance, observations_written
                 FROM ingestion_attempt
                 WHERE source_id=?1 AND data_provenance=?2
                 ORDER BY request_started_at DESC, rowid DESC LIMIT 1"
            };
            let mut stmt = conn.prepare_cached(sql)?;
            stmt.query_row(
                params![source_id.as_str(), provenance.as_sql_str()],
                hydrate_attempt_row,
            )
            .optional()
            .map_err(StorageError::from)
        })
        .map_err(CoreError::from)
    }

    fn last_success(
        &self,
        source_id: &SourceId,
        provenance: DataProvenance,
    ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT attempt_id, source_id, request_started_at, response_received_at, outcome,
                        http_status, payload_sha256, data_provenance, observations_written
                 FROM ingestion_attempt
                 WHERE source_id=?1 AND data_provenance=?2
                   AND outcome IN ('OK', 'MQTT_OK', 'MQTT_DUPLICATE')
                 ORDER BY request_started_at DESC, rowid DESC LIMIT 1",
            )?;
            stmt.query_row(
                params![source_id.as_str(), provenance.as_sql_str()],
                hydrate_attempt_row,
            )
            .optional()
            .map_err(StorageError::from)
        })
        .map_err(CoreError::from)
    }

    fn latest_observation(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        observed_only: bool,
        provenance: DataProvenance,
    ) -> Result<Option<ObservationRecord>, CoreError> {
        self.with_conn(|conn| {
            let sql = if observed_only {
                format!(
                    "SELECT event_id, source_id, room_id, metric_id, value_status, value, unit,
                            provider_observed_at, gateway_received_at, time_basis, mapping_version,
                            data_provenance, source_event_identity, revision
                     FROM observation
                     WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3 AND value_status='OBSERVED'
                     ORDER BY {SQL_EFFECTIVE_TIME_EXPR} DESC LIMIT 1"
                )
            } else {
                format!(
                    "SELECT event_id, source_id, room_id, metric_id, value_status, value, unit,
                            provider_observed_at, gateway_received_at, time_basis, mapping_version,
                            data_provenance, source_event_identity, revision
                     FROM observation
                     WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3
                     ORDER BY {SQL_EFFECTIVE_TIME_EXPR} DESC LIMIT 1"
                )
            };
            let mut stmt = conn.prepare_cached(&sql)?;
            stmt.query_row(
                params![room_id.as_str(), metric.wire_id(), provenance.as_sql_str()],
                hydrate_observation_row,
            )
            .optional()
            .map_err(StorageError::from)
        })
        .map_err(CoreError::from)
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
        self.with_conn(|conn| {
            let since_iso = since.to_rfc3339_millis_z();
            match (until_exclusive, limit) {
                (None, None) => {
                    let sql = format!(
                        "SELECT {SQL_EFFECTIVE_TIME_EXPR} AS t, value
                         FROM observation
                         WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3
                           AND value_status='OBSERVED' AND {SQL_EFFECTIVE_TIME_EXPR} >= ?4
                         ORDER BY {SQL_EFFECTIVE_TIME_EXPR} ASC"
                    );
                    let mut stmt = conn.prepare_cached(&sql)?;
                    let rows = stmt.query_map(
                        params![
                            room_id.as_str(),
                            metric.wire_id(),
                            provenance.as_sql_str(),
                            since_iso
                        ],
                        hydrate_point_row,
                    )?;
                    collect_points(rows)
                }
                (None, Some(lim)) => {
                    // Match `store.py:190-196`: DESC LIMIT ? then reverse so newest points are retained!
                    let sql = format!(
                        "SELECT {SQL_EFFECTIVE_TIME_EXPR} AS t, value
                         FROM observation
                         WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3
                           AND value_status='OBSERVED' AND {SQL_EFFECTIVE_TIME_EXPR} >= ?4
                         ORDER BY {SQL_EFFECTIVE_TIME_EXPR} DESC LIMIT ?5"
                    );
                    let lim_i64 = i64::try_from(lim).unwrap_or(i64::MAX);
                    let mut stmt = conn.prepare_cached(&sql)?;
                    let rows = stmt.query_map(
                        params![
                            room_id.as_str(),
                            metric.wire_id(),
                            provenance.as_sql_str(),
                            since_iso,
                            lim_i64
                        ],
                        hydrate_point_row,
                    )?;
                    let mut pts = collect_points(rows)?;
                    pts.reverse();
                    Ok(pts)
                }
                (Some(until_ts), lim_opt) => {
                    let until_iso = until_ts.to_rfc3339_millis_z();
                    let lim_i64 = lim_opt
                        .and_then(|l| i64::try_from(l).ok())
                        .unwrap_or(i64::MAX);
                    let sql = format!(
                        "SELECT {SQL_EFFECTIVE_TIME_EXPR} AS t, value
                         FROM observation
                         WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3
                           AND value_status='OBSERVED'
                           AND {SQL_EFFECTIVE_TIME_EXPR} >= ?4
                           AND {SQL_EFFECTIVE_TIME_EXPR} < ?5
                         ORDER BY {SQL_EFFECTIVE_TIME_EXPR} ASC LIMIT ?6"
                    );
                    let mut stmt = conn.prepare_cached(&sql)?;
                    let rows = stmt.query_map(
                        params![
                            room_id.as_str(),
                            metric.wire_id(),
                            provenance.as_sql_str(),
                            since_iso,
                            until_iso,
                            lim_i64
                        ],
                        hydrate_point_row,
                    )?;
                    collect_points(rows)
                }
            }
        })
        .map_err(CoreError::from)
    }

    fn series_bounds(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        provenance: DataProvenance,
    ) -> Result<SeriesBounds, CoreError> {
        self.with_conn(|conn| {
            let sql = format!(
                "SELECT COUNT(*), MIN({SQL_EFFECTIVE_TIME_EXPR}), MAX({SQL_EFFECTIVE_TIME_EXPR})
                 FROM observation
                 WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3 AND value_status='OBSERVED'"
            );
            let mut stmt = conn.prepare_cached(&sql)?;
            let (cnt_i64, min_raw, max_raw): (i64, Option<String>, Option<String>) = stmt.query_row(
                params![room_id.as_str(), metric.wire_id(), provenance.as_sql_str()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            let min_t = match min_raw {
                Some(s) => Some(UtcTimestamp::parse_rfc3339_strict(&s)?),
                None => None,
            };
            let max_t = match max_raw {
                Some(s) => Some(UtcTimestamp::parse_rfc3339_strict(&s)?),
                None => None,
            };
            Ok(SeriesBounds {
                count: u64::try_from(cnt_i64).unwrap_or(0),
                min_t,
                max_t,
            })
        })
        .map_err(CoreError::from)
    }

    fn series_summarized_minmax(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        since: UtcTimestamp,
        max_points: usize,
        provenance: DataProvenance,
    ) -> Result<SummarizedSeries, CoreError> {
        self.with_conn(|conn| {
            let since_iso = since.to_rfc3339_millis_z();
            let stats_sql = format!(
                "SELECT COUNT(*), MIN(value), MAX(value), AVG(value)
                 FROM observation
                 WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3
                   AND value_status='OBSERVED' AND {SQL_EFFECTIVE_TIME_EXPR} >= ?4"
            );
            let mut stats_stmt = conn.prepare_cached(&stats_sql)?;
            let (cnt_i64, min_v, max_v, avg_v): (i64, Option<f64>, Option<f64>, Option<f64>) =
                stats_stmt.query_row(
                    params![
                        room_id.as_str(),
                        metric.wire_id(),
                        provenance.as_sql_str(),
                        &since_iso
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )?;
            let total_count = usize::try_from(cnt_i64).unwrap_or(0);
            if total_count == 0 {
                return Ok(SummarizedSeries {
                    total_count: 0,
                    min_value: None,
                    max_value: None,
                    avg_value: None,
                    points: Vec::new(),
                });
            }

            let stream_sql = format!(
                "SELECT {SQL_EFFECTIVE_TIME_EXPR} AS t, value
                 FROM observation
                 WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3
                   AND value_status='OBSERVED' AND {SQL_EFFECTIVE_TIME_EXPR} >= ?4
                 ORDER BY {SQL_EFFECTIVE_TIME_EXPR} ASC"
            );
            let mut stmt = conn.prepare_cached(&stream_sql)?;

            if total_count <= max_points || max_points < 4 {
                let rows = stmt.query_map(
                    params![
                        room_id.as_str(),
                        metric.wire_id(),
                        provenance.as_sql_str(),
                        &since_iso
                    ],
                    hydrate_point_row,
                )?;
                let points = collect_points(rows)?;
                return Ok(SummarizedSeries {
                    total_count: points.len(),
                    min_value: min_v,
                    max_value: max_v,
                    avg_value: avg_v,
                    points,
                });
            }

            // O(max_points) streaming Min-Max downsampler (`RT-08a`):
            // Produces the exact same vertices as `downsample_minmax(&all_points, max_points)`
            // without materializing hundreds of thousands of intermediate structs or parsing
            // non-extrema RFC 3339 strings.
            let middle_len = total_count - 2;
            let n_buckets = ((max_points - 2) / 2).max(1);
            let step = (middle_len as f64) / (n_buckets as f64);
            let bucket_hi = |b: usize| -> usize {
                if b + 1 < n_buckets {
                    (((b + 1) as f64) * step) as usize
                } else {
                    middle_len
                }
            };

            let mut out = Vec::with_capacity(max_points);
            let mut cur_b: usize = 0;
            let mut cur_hi = bucket_hi(0);
            let mut b_min: Option<(usize, FiniteF64, String)> = None;
            let mut b_max: Option<(usize, FiniteF64, String)> = None;
            let mut last_pt: Option<TimeSeriesPoint> = None;

            let flush_bucket = |out: &mut Vec<TimeSeriesPoint>,
                                b_min: &mut Option<(usize, FiniteF64, String)>,
                                b_max: &mut Option<(usize, FiniteF64, String)>|
             -> Result<(), StorageError> {
                if let (Some((min_i, min_val, min_ts)), Some((max_i, max_val, max_ts))) =
                    (b_min.take(), b_max.take())
                {
                    let min_pt = TimeSeriesPoint {
                        t: UtcTimestamp::parse_rfc3339_strict(&min_ts)?,
                        value: min_val,
                    };
                    if min_i == max_i {
                        out.push(min_pt);
                    } else {
                        let max_pt = TimeSeriesPoint {
                            t: UtcTimestamp::parse_rfc3339_strict(&max_ts)?,
                            value: max_val,
                        };
                        if min_i < max_i {
                            out.push(min_pt);
                            out.push(max_pt);
                        } else {
                            out.push(max_pt);
                            out.push(min_pt);
                        }
                    }
                }
                Ok(())
            };

            let mut rows = stmt.query(params![
                room_id.as_str(),
                metric.wire_id(),
                provenance.as_sql_str(),
                &since_iso
            ])?;
            let mut idx: usize = 0;
            while let Some(row) = rows.next()? {
                let val_raw: f64 = row.get(1)?;
                let value =
                    FiniteF64::try_new(val_raw).map_err(|e| to_sql_conv_err(1, e.to_string()))?;

                if idx == 0 {
                    let ts_raw: String = row.get(0)?;
                    let t = UtcTimestamp::parse_rfc3339_strict(&ts_raw)
                        .map_err(|e| to_sql_conv_err(0, e.to_string()))?;
                    out.push(TimeSeriesPoint { t, value });
                } else if idx + 1 >= total_count {
                    let ts_raw: String = row.get(0)?;
                    let t = UtcTimestamp::parse_rfc3339_strict(&ts_raw)
                        .map_err(|e| to_sql_conv_err(0, e.to_string()))?;
                    last_pt = Some(TimeSeriesPoint { t, value });
                } else {
                    let m_idx = idx - 1;
                    while cur_b + 1 < n_buckets && m_idx >= cur_hi {
                        flush_bucket(&mut out, &mut b_min, &mut b_max)?;
                        cur_b += 1;
                        cur_hi = bucket_hi(cur_b);
                    }
                    let need_min = match &b_min {
                        None => true,
                        Some((_, prev_min, _)) => value < *prev_min,
                    };
                    let need_max = match &b_max {
                        None => true,
                        Some((_, prev_max, _)) => value >= *prev_max,
                    };
                    if need_min || need_max {
                        let ts_raw: String = row.get(0)?;
                        if need_min {
                            b_min = Some((m_idx, value, ts_raw.clone()));
                        }
                        if need_max {
                            b_max = Some((m_idx, value, ts_raw));
                        }
                    }
                }
                idx += 1;
            }
            flush_bucket(&mut out, &mut b_min, &mut b_max)?;
            if let Some(last) = last_pt {
                out.push(last);
            }

            Ok(SummarizedSeries {
                total_count,
                min_value: min_v,
                max_value: max_v,
                avg_value: avg_v,
                points: out,
            })
        })
        .map_err(CoreError::from)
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
        self.with_conn(|conn| {
            let sql = format!(
                "SELECT event_id, source_id, room_id, metric_id, value_status, value, unit,
                        provider_observed_at, gateway_received_at, time_basis, mapping_version,
                        data_provenance, source_event_identity, revision
                 FROM observation
                 WHERE room_id=?1 AND source_id=?2 AND metric_id=?3 AND data_provenance=?4
                   AND {SQL_EFFECTIVE_TIME_EXPR} >= ?5
                   AND {SQL_EFFECTIVE_TIME_EXPR} < ?6
                 ORDER BY {SQL_EFFECTIVE_TIME_EXPR} ASC"
            );
            let mut stmt = conn.prepare_cached(&sql)?;
            let rows = stmt.query_map(
                params![
                    room_id.as_str(),
                    source_id.as_str(),
                    metric.wire_id(),
                    provenance.as_sql_str(),
                    start_inclusive.to_rfc3339_millis_z(),
                    end_exclusive.to_rfc3339_millis_z(),
                ],
                hydrate_observation_row,
            )?;
            let mut out = Vec::new();
            for item in rows {
                out.push(item?);
            }
            Ok(out)
        })
        .map_err(CoreError::from)
    }

    fn local_receipt_timestamps(
        &self,
        room_id: &RoomId,
        metric: MetricId,
        start_inclusive: UtcTimestamp,
        end_inclusive: UtcTimestamp,
        provenance: DataProvenance,
    ) -> Result<Vec<UtcTimestamp>, CoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT gateway_received_at
                 FROM observation
                 WHERE room_id=?1 AND metric_id=?2 AND data_provenance=?3
                   AND value_status='OBSERVED'
                   AND provider_observed_at IS NULL
                   AND gateway_received_at >= ?4 AND gateway_received_at <= ?5
                 ORDER BY gateway_received_at ASC",
            )?;
            let rows = stmt.query_map(
                params![
                    room_id.as_str(),
                    metric.wire_id(),
                    provenance.as_sql_str(),
                    start_inclusive.to_rfc3339_millis_z(),
                    end_inclusive.to_rfc3339_millis_z(),
                ],
                |r| r.get::<_, String>(0),
            )?;
            let mut out = Vec::new();
            for item in rows {
                let raw = item?;
                out.push(UtcTimestamp::parse_rfc3339_strict(&raw)?);
            }
            Ok(out)
        })
        .map_err(CoreError::from)
    }

    fn verified_live_metrics(&self, source_id: &SourceId) -> Result<Vec<MetricId>, CoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT DISTINCT metric_id
                 FROM observation
                 WHERE source_id=?1 AND value_status='OBSERVED' AND data_provenance='LIVE'
                 ORDER BY metric_id ASC",
            )?;
            let rows = stmt.query_map([source_id.as_str()], |r| r.get::<_, String>(0))?;
            let mut out = Vec::new();
            for item in rows {
                let wire = item?;
                // Automatically filters out any historical excluded biometric rows in legacy DBs
                if let Ok(mid) = MetricId::from_wire_id(&wire) {
                    out.push(mid);
                }
            }
            Ok(out)
        })
        .map_err(CoreError::from)
    }

    fn display_settings(
        &self,
        room_id: &RoomId,
    ) -> Result<(u32, Vec<DisplayFieldSetting>), CoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT metric_id, enabled, display_order, label_zh, config_revision
                 FROM display_settings WHERE room_id=?1",
            )?;
            let rows = stmt.query_map([room_id.as_str()], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            })?;

            let mut stored: BTreeMap<MetricId, DisplayFieldSetting> = BTreeMap::new();
            let mut max_rev: u32 = 0;
            for row in rows {
                let (mid_raw, en_raw, ord_raw, lbl_raw, rev_raw) = row?;
                if let Ok(mid) = MetricId::from_wire_id(&mid_raw) {
                    if !mid.is_airgradient_space() {
                        continue;
                    }
                    let rev_u32 = u32::try_from(rev_raw).unwrap_or(0);
                    if rev_u32 > max_rev {
                        max_rev = rev_u32;
                    }
                    let ord_u8 = u8::try_from(ord_raw.clamp(1, 99)).unwrap_or(1);
                    let order = DisplayOrder::try_new(ord_u8)?;
                    let label = match SafeLabelZh::try_new(lbl_raw) {
                        Ok(valid) => valid,
                        Err(_) => SafeLabelZh::try_new(mid.spec().default_label_zh)?,
                    };
                    stored.insert(
                        mid,
                        DisplayFieldSetting {
                            metric_id: mid,
                            enabled: en_raw != 0,
                            display_order: order,
                            label_zh: label,
                        },
                    );
                }
            }

            // Merge with ALL_AG_METRICS catalog defaults (`store.py:238-255` parity)
            let mut merged = Vec::with_capacity(ALL_AG_METRICS.len());
            for mid in ALL_AG_METRICS {
                if let Some(saved) = stored.remove(&mid) {
                    merged.push(saved);
                } else {
                    let spec = mid.spec();
                    merged.push(DisplayFieldSetting {
                        metric_id: mid,
                        enabled: spec.default_enabled,
                        display_order: DisplayOrder::try_new(spec.default_order)?,
                        label_zh: SafeLabelZh::try_new(spec.default_label_zh)?,
                    });
                }
            }
            merged.sort_by_key(|s| (s.display_order.get(), s.metric_id.wire_id()));
            Ok((max_rev, merged))
        })
        .map_err(CoreError::from)
    }

    fn get_meta(&self, key: &str) -> Result<Option<String>, CoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached("SELECT value FROM meta WHERE key=?1")?;
            stmt.query_row([key], |r| r.get::<_, String>(0))
                .optional()
                .map_err(StorageError::from)
        })
        .map_err(CoreError::from)
    }

    fn counts(&self) -> Result<LedgerCounts, CoreError> {
        self.with_conn(|conn| {
            let sources = query_count(conn, "source_registration")?;
            let attempts = query_count(conn, "ingestion_attempt")?;
            let observations = query_count(conn, "observation")?;
            let evidence_entries = if table_exists(conn, "evidence_chain")? {
                query_count(conn, "evidence_chain")?
            } else {
                0
            };
            Ok(LedgerCounts {
                sources,
                attempts,
                observations,
                evidence_entries,
            })
        })
        .map_err(CoreError::from)
    }
}

fn query_count(conn: &Connection, table: &str) -> Result<u64, StorageError> {
    let sql = match table {
        "source_registration" => "SELECT COUNT(*) FROM source_registration",
        "ingestion_attempt" => "SELECT COUNT(*) FROM ingestion_attempt",
        "observation" => "SELECT COUNT(*) FROM observation",
        "evidence_chain" => "SELECT COUNT(*) FROM evidence_chain",
        _ => return Ok(0),
    };
    let n: i64 = conn.query_row(sql, [], |r| r.get(0))?;
    Ok(u64::try_from(n).unwrap_or(0))
}

fn collect_points<F>(
    rows: rusqlite::MappedRows<'_, F>,
) -> Result<Vec<TimeSeriesPoint>, StorageError>
where
    F: FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<TimeSeriesPoint>,
{
    let mut out = Vec::new();
    for item in rows {
        out.push(item?);
    }
    Ok(out)
}

fn to_sql_conv_err(col: usize, msg: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(col, rusqlite::types::Type::Text, msg.into().into())
}

fn hydrate_source_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SourceRegistration> {
    let src_raw: String = row.get(0)?;
    let provider: String = row.get(1)?;
    let device_class: String = row.get(2)?;
    let room_raw: String = row.get(3)?;
    let rev_raw: i64 = row.get(4)?;
    let configuration_version: String = row.get(5)?;
    let status_raw: String = row.get(6)?;
    let capability_version: String = row.get(7)?;
    let updated_raw: String = row.get(8)?;

    let source_id = SourceId::try_new(src_raw).map_err(|e| to_sql_conv_err(0, e.to_string()))?;
    let room_id = RoomId::try_new(room_raw).map_err(|e| to_sql_conv_err(3, e.to_string()))?;
    let rev_u32 = u32::try_from(rev_raw).map_err(|e| to_sql_conv_err(4, e.to_string()))?;
    let binding_revision =
        BindingRevision::try_new(rev_u32).map_err(|e| to_sql_conv_err(4, e.to_string()))?;
    let status =
        SourceDbStatus::from_sql_str(&status_raw).map_err(|e| to_sql_conv_err(6, e.to_string()))?;
    let updated_at = UtcTimestamp::parse_rfc3339_strict(&updated_raw)
        .map_err(|e| to_sql_conv_err(8, e.to_string()))?;

    Ok(SourceRegistration {
        source_id,
        provider,
        device_class,
        room_id,
        binding_revision,
        configuration_version,
        status,
        capability_version,
        updated_at,
    })
}

fn hydrate_attempt_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<IngestionAttemptRecord> {
    let att_raw: String = row.get(0)?;
    let src_raw: String = row.get(1)?;
    let start_raw: String = row.get(2)?;
    let resp_raw: Option<String> = row.get(3)?;
    let outcome: String = row.get(4)?;
    let http_i64: Option<i64> = row.get(5)?;
    let payload_sha256: Option<String> = row.get(6)?;
    let prov_raw: String = row.get(7)?;
    let written_i64: i64 = row.get(8)?;

    let attempt_id = AttemptId::try_new(att_raw).map_err(|e| to_sql_conv_err(0, e.to_string()))?;
    let source_id = SourceId::try_new(src_raw).map_err(|e| to_sql_conv_err(1, e.to_string()))?;
    let request_started_at = UtcTimestamp::parse_rfc3339_strict(&start_raw)
        .map_err(|e| to_sql_conv_err(2, e.to_string()))?;
    let response_received_at = match resp_raw {
        Some(s) => Some(
            UtcTimestamp::parse_rfc3339_strict(&s)
                .map_err(|e| to_sql_conv_err(3, e.to_string()))?,
        ),
        None => None,
    };
    let http_status = match http_i64 {
        Some(code) => Some(u16::try_from(code).map_err(|e| to_sql_conv_err(5, e.to_string()))?),
        None => None,
    };
    let data_provenance =
        DataProvenance::from_sql_str(&prov_raw).map_err(|e| to_sql_conv_err(7, e.to_string()))?;

    Ok(IngestionAttemptRecord {
        attempt_id,
        source_id,
        request_started_at,
        response_received_at,
        outcome,
        http_status,
        payload_sha256,
        data_provenance,
        observations_written: u32::try_from(written_i64).unwrap_or(0),
    })
}

pub(crate) fn hydrate_observation_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<ObservationRecord> {
    let ev_raw: String = row.get(0)?;
    let src_raw: String = row.get(1)?;
    let room_raw: String = row.get(2)?;
    let mid_raw: String = row.get(3)?;
    let status_raw: String = row.get(4)?;
    let val_opt: Option<f64> = row.get(5)?;
    let unit: String = row.get(6)?;
    let prov_ts_opt: Option<String> = row.get(7)?;
    let rx_ts_raw: String = row.get(8)?;
    let basis_raw: String = row.get(9)?;
    let mapping_version: String = row.get(10)?;
    let prov_raw: String = row.get(11)?;
    let source_event_identity: Option<String> = row.get(12)?;
    let rev_i64: i64 = row.get(13)?;

    let event_id =
        EventId::from_stored_hex(ev_raw).map_err(|e| to_sql_conv_err(0, e.to_string()))?;
    let source_id = SourceId::try_new(src_raw).map_err(|e| to_sql_conv_err(1, e.to_string()))?;
    let room_id = RoomId::try_new(room_raw).map_err(|e| to_sql_conv_err(2, e.to_string()))?;
    let metric_id =
        MetricId::from_wire_id(&mid_raw).map_err(|e| to_sql_conv_err(3, e.to_string()))?;
    let reading = ValueReading::from_sql_parts(&status_raw, val_opt)
        .map_err(|e| to_sql_conv_err(4, e.to_string()))?;
    let time = ObservationTime::from_sql_parts(prov_ts_opt.as_deref(), &rx_ts_raw, &basis_raw)
        .map_err(|e| to_sql_conv_err(7, e.to_string()))?;
    let data_provenance =
        DataProvenance::from_sql_str(&prov_raw).map_err(|e| to_sql_conv_err(11, e.to_string()))?;

    Ok(ObservationRecord {
        event_id,
        source_id,
        room_id,
        metric_id,
        reading,
        unit,
        time,
        mapping_version,
        data_provenance,
        source_event_identity,
        revision: u32::try_from(rev_i64).unwrap_or(1),
    })
}

fn hydrate_point_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TimeSeriesPoint> {
    let ts_raw: String = row.get(0)?;
    let val_raw: f64 = row.get(1)?;
    let t = UtcTimestamp::parse_rfc3339_strict(&ts_raw)
        .map_err(|e| to_sql_conv_err(0, e.to_string()))?;
    let value = FiniteF64::try_new(val_raw).map_err(|e| to_sql_conv_err(1, e.to_string()))?;
    Ok(TimeSeriesPoint { t, value })
}
