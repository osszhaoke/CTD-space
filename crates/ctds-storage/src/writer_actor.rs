//! Dedicated single-writer SQLite actor (`SqliteWriterActor`) implementing [`LedgerWriter`] and
//! [`AdminSettingsWriter`].
//!
//! Serializing all writes onto a single dedicated background thread over a bounded channel
//! eliminates `SQLITE_BUSY` write contention across concurrent connectors while committing
//! `(observations + ingestion_attempt + evidence_chain)` in one atomic `BEGIN IMMEDIATE` transaction.

use std::fs::{self, DirBuilder, Permissions};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use ctds_core::{AdminSettingsWriter, AppendReceipt, CoreError, LedgerWriter};
use ctds_governance::{validate_display_fields_patch, LoopbackAdminCap};
use ctds_ledger::{EvidenceChainEntry, EvidenceSigner, Sha256Digest};
use ctds_types::{
    AttemptId, DataProvenance, DisplayFieldSetting, IngestionAttemptRecord, ObservationRecord,
    RoomId, SourceDbStatus, SourceId, SourceRegistration, UtcTimestamp,
};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::config_fs::enforce_and_verify_0600;
use crate::error::StorageError;
use crate::reader_pool::hydrate_observation_row;
use crate::schema::{initialize_writable_connection, META_EVIDENCE_LINK_MIN_SEQ};

const WRITER_QUEUE_CAPACITY: usize = 256;

/// Protects Tokio's multi-threaded async worker pool whenever synchronous SQLite channel or file
/// operations are invoked from inside an async task, while remaining panic-free on single-threaded
/// `#[tokio::test]` runtimes and plain OS threads.
pub(crate) fn run_in_place_if_multithread<T, F>(op: F) -> T
where
    F: FnOnce() -> T,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return tokio::task::block_in_place(op);
        }
    }
    op()
}

enum WriterCommand {
    UpsertSource {
        reg: SourceRegistration,
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    SetSourceStatus {
        source_id: SourceId,
        status: SourceDbStatus,
        updated_at: UtcTimestamp,
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    AppendAttemptBatch {
        attempt: IngestionAttemptRecord,
        observations: Vec<ObservationRecord>,
        payload_jcs_hash: Option<Sha256Digest>,
        reply: mpsc::Sender<Result<AppendReceipt, StorageError>>,
    },
    SetMeta {
        key: String,
        value: String,
        reply: mpsc::Sender<Result<(), StorageError>>,
    },
    IncrementMetaU64 {
        key: String,
        delta: u64,
        reply: mpsc::Sender<Result<u64, StorageError>>,
    },
    SaveDisplaySettings {
        room_id: RoomId,
        fields: Vec<DisplayFieldSetting>,
        updated_at: UtcTimestamp,
        reply: mpsc::Sender<Result<u32, StorageError>>,
    },
    Shutdown {
        reply: mpsc::Sender<()>,
    },
}

/// Cloneable handle to the dedicated single-writer SQLite actor thread.
#[derive(Clone)]
pub struct SqliteWriterHandle {
    tx: SyncSender<WriterCommand>,
    join_slot: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl std::fmt::Debug for SqliteWriterHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteWriterHandle").finish_non_exhaustive()
    }
}

impl SqliteWriterHandle {
    /// Opens (or creates) a SQLite WAL ledger file at `db_path` (enforcing `0600` file permissions
    /// if newly created or writable), runs idempotent DDL initialization, and spawns the dedicated
    /// single-writer thread.
    ///
    /// # Errors
    /// Returns [`StorageError`] if `db_path` is a symlink, parent directory creation fails, or
    /// SQLite initialization fails.
    pub fn spawn_file(
        db_path: impl AsRef<Path>,
        signer: Option<Arc<dyn EvidenceSigner>>,
    ) -> Result<Self, StorageError> {
        let path: PathBuf = db_path.as_ref().to_path_buf();
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(StorageError::SymlinkOrSpecialFileRejected { path });
            }
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                let mut builder = DirBuilder::new();
                builder.recursive(true).mode(0o700);
                builder.create(parent).map_err(|source| StorageError::Io {
                    path: parent.to_path_buf(),
                    source,
                })?;
            }
        }

        let conn = Connection::open(&path)?;
        let _ = fs::set_permissions(&path, Permissions::from_mode(0o600));
        enforce_and_verify_0600(&path)?;
        initialize_writable_connection(&conn, false)?;
        Ok(Self::spawn_from_connection(conn, signer))
    }

    /// Spawns a single-writer actor backed by a private in-memory SQLite database (for isolated unit tests).
    ///
    /// # Errors
    /// Returns [`StorageError`] if SQLite in-memory initialization fails.
    pub fn spawn_in_memory(signer: Option<Arc<dyn EvidenceSigner>>) -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory()?;
        initialize_writable_connection(&conn, true)?;
        Ok(Self::spawn_from_connection(conn, signer))
    }

    fn spawn_from_connection(
        mut conn: Connection,
        signer: Option<Arc<dyn EvidenceSigner>>,
    ) -> Self {
        let (tx, rx) = mpsc::sync_channel::<WriterCommand>(WRITER_QUEUE_CAPACITY);
        let handle = thread::spawn(move || {
            let mut shutdown_reply = None;
            while let Ok(cmd) = rx.recv() {
                match cmd {
                    WriterCommand::UpsertSource { reg, reply } => {
                        let _ = reply.send(exec_upsert_source(&mut conn, &reg));
                    }
                    WriterCommand::SetSourceStatus {
                        source_id,
                        status,
                        updated_at,
                        reply,
                    } => {
                        let _ = reply.send(exec_set_source_status(
                            &mut conn, &source_id, status, updated_at,
                        ));
                    }
                    WriterCommand::AppendAttemptBatch {
                        attempt,
                        observations,
                        payload_jcs_hash,
                        reply,
                    } => {
                        let _ = reply.send(exec_append_attempt_batch(
                            &mut conn,
                            &attempt,
                            &observations,
                            payload_jcs_hash,
                            signer.as_deref(),
                        ));
                    }
                    WriterCommand::SetMeta { key, value, reply } => {
                        let _ = reply.send(exec_set_meta(&mut conn, &key, &value));
                    }
                    WriterCommand::IncrementMetaU64 { key, delta, reply } => {
                        let _ = reply.send(exec_increment_meta_u64(&mut conn, &key, delta));
                    }
                    WriterCommand::SaveDisplaySettings {
                        room_id,
                        fields,
                        updated_at,
                        reply,
                    } => {
                        let _ = reply.send(exec_save_display_settings(
                            &mut conn, &room_id, &fields, updated_at,
                        ));
                    }
                    WriterCommand::Shutdown { reply } => {
                        let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                        shutdown_reply = Some(reply);
                        break;
                    }
                }
            }
            drop(conn);
            if let Some(reply) = shutdown_reply {
                let _ = reply.send(());
            }
        });

        Self {
            tx,
            join_slot: Arc::new(Mutex::new(Some(handle))),
        }
    }

    /// Gracefully flushes queued writes and joins the background writer thread.
    pub fn shutdown(&self) {
        let (reply_tx, reply_rx) = mpsc::channel();
        if self
            .tx
            .send(WriterCommand::Shutdown { reply: reply_tx })
            .is_ok()
        {
            let _ = reply_rx.recv();
        }
        if let Ok(mut guard) = self.join_slot.lock() {
            if let Some(jh) = guard.take() {
                let _ = jh.join();
            }
        }
    }
}

impl LedgerWriter for SqliteWriterHandle {
    fn upsert_source(&self, reg: SourceRegistration) -> Result<(), CoreError> {
        run_in_place_if_multithread(|| {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(WriterCommand::UpsertSource {
                    reg,
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::WriterActorClosed)?;
            reply_rx
                .recv()
                .map_err(|_| StorageError::WriterActorClosed)?
                .map_err(CoreError::from)
        })
    }

    fn set_source_status(
        &self,
        source_id: &SourceId,
        status: SourceDbStatus,
        updated_at: UtcTimestamp,
    ) -> Result<(), CoreError> {
        run_in_place_if_multithread(|| {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(WriterCommand::SetSourceStatus {
                    source_id: source_id.clone(),
                    status,
                    updated_at,
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::WriterActorClosed)?;
            reply_rx
                .recv()
                .map_err(|_| StorageError::WriterActorClosed)?
                .map_err(CoreError::from)
        })
    }

    fn append_attempt_batch(
        &self,
        attempt: IngestionAttemptRecord,
        observations: Vec<ObservationRecord>,
        payload_jcs_hash: Option<Sha256Digest>,
    ) -> Result<AppendReceipt, CoreError> {
        run_in_place_if_multithread(|| {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(WriterCommand::AppendAttemptBatch {
                    attempt,
                    observations,
                    payload_jcs_hash,
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::WriterActorClosed)?;
            reply_rx
                .recv()
                .map_err(|_| StorageError::WriterActorClosed)?
                .map_err(CoreError::from)
        })
    }

    fn set_meta(&self, key: String, value: String) -> Result<(), CoreError> {
        run_in_place_if_multithread(|| {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(WriterCommand::SetMeta {
                    key,
                    value,
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::WriterActorClosed)?;
            reply_rx
                .recv()
                .map_err(|_| StorageError::WriterActorClosed)?
                .map_err(CoreError::from)
        })
    }

    fn increment_meta_u64(&self, key: String, delta: u64) -> Result<u64, CoreError> {
        run_in_place_if_multithread(|| {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(WriterCommand::IncrementMetaU64 {
                    key,
                    delta,
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::WriterActorClosed)?;
            reply_rx
                .recv()
                .map_err(|_| StorageError::WriterActorClosed)?
                .map_err(CoreError::from)
        })
    }
}

impl AdminSettingsWriter for SqliteWriterHandle {
    fn save_display_settings(
        &self,
        _cap: &LoopbackAdminCap,
        room_id: &RoomId,
        fields: Vec<DisplayFieldSetting>,
        updated_at: UtcTimestamp,
    ) -> Result<u32, CoreError> {
        validate_display_fields_patch(&fields)?;
        run_in_place_if_multithread(|| {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(WriterCommand::SaveDisplaySettings {
                    room_id: room_id.clone(),
                    fields,
                    updated_at,
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::WriterActorClosed)?;
            reply_rx
                .recv()
                .map_err(|_| StorageError::WriterActorClosed)?
                .map_err(CoreError::from)
        })
    }
}

fn exec_upsert_source(conn: &mut Connection, reg: &SourceRegistration) -> Result<(), StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(
        "INSERT INTO source_registration (
           source_id, provider, device_class, room_id, binding_revision,
           configuration_version, status, capability_version, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(source_id) DO UPDATE SET
           provider=excluded.provider,
           device_class=excluded.device_class,
           room_id=excluded.room_id,
           binding_revision=excluded.binding_revision,
           configuration_version=excluded.configuration_version,
           status=excluded.status,
           capability_version=excluded.capability_version,
           updated_at=excluded.updated_at",
        params![
            reg.source_id.as_str(),
            reg.provider,
            reg.device_class,
            reg.room_id.as_str(),
            i64::from(reg.binding_revision.get()),
            reg.configuration_version,
            reg.status.as_sql_str(),
            reg.capability_version,
            reg.updated_at.to_rfc3339_millis_z(),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

fn exec_set_source_status(
    conn: &mut Connection,
    source_id: &SourceId,
    status: SourceDbStatus,
    updated_at: UtcTimestamp,
) -> Result<(), StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(
        "UPDATE source_registration SET status=?1, updated_at=?2 WHERE source_id=?3",
        params![
            status.as_sql_str(),
            updated_at.to_rfc3339_millis_z(),
            source_id.as_str()
        ],
    )?;
    tx.commit()?;
    Ok(())
}

fn exec_append_attempt_batch(
    conn: &mut Connection,
    attempt: &IngestionAttemptRecord,
    observations: &[ObservationRecord],
    payload_jcs_hash: Option<Sha256Digest>,
    signer: Option<&dyn EvidenceSigner>,
) -> Result<AppendReceipt, StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

    // Fast idempotent short-circuit when the exact same attempt_id was already committed.
    if let Some(existing) = query_evidence_entry_by_attempt(&tx, &attempt.attempt_id)? {
        tx.commit()?;
        return Ok(AppendReceipt {
            attempt_id: attempt.attempt_id.clone(),
            observations_inserted: 0,
            evidence_entry: existing,
        });
    }

    let mut written: u32 = 0;
    let mut persisted_observations: Vec<ObservationRecord> = Vec::with_capacity(observations.len());
    {
        let mut obs_stmt = tx.prepare_cached(
            "INSERT INTO observation (
               event_id, source_id, room_id, metric_id, value_status, value, unit,
               provider_observed_at, gateway_received_at, time_basis, mapping_version,
               data_provenance, source_event_identity, revision
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
             ON CONFLICT(event_id) DO NOTHING",
        )?;
        let mut fetch_existing_stmt = tx.prepare_cached(
            "SELECT event_id, source_id, room_id, metric_id, value_status, value, unit,
                    provider_observed_at, gateway_received_at, time_basis, mapping_version,
                    data_provenance, source_event_identity, revision
             FROM observation WHERE event_id=?1",
        )?;
        for obs in observations {
            // Enforce new writes use full 64-hex natural-key SHA-256 EventIds
            if obs.event_id.is_legacy_short_digest() {
                return Err(StorageError::Types(ctds_types::TypesError::InvalidHexId {
                    kind: "new_write_event_id_must_be_64_hex",
                    len: obs.event_id.as_str().len(),
                }));
            }
            let (status_str, val_opt) = obs.reading.to_sql_parts();
            let prov_ts = obs
                .time
                .provider_observed_at()
                .map(UtcTimestamp::to_rfc3339_millis_z);
            let rx_ts = obs.time.gateway_received_at().to_rfc3339_millis_z();
            let changed = obs_stmt.execute(params![
                obs.event_id.as_str(),
                obs.source_id.as_str(),
                obs.room_id.as_str(),
                obs.metric_id.wire_id(),
                status_str,
                val_opt,
                obs.unit,
                prov_ts,
                rx_ts,
                obs.time.time_basis().as_sql_str(),
                obs.mapping_version,
                obs.data_provenance.as_sql_str(),
                obs.source_event_identity,
                i64::from(obs.revision),
            ])?;
            if changed > 0 {
                written = written.saturating_add(u32::try_from(changed).unwrap_or(0));
                persisted_observations.push(obs.clone());
            } else {
                // `ON CONFLICT(event_id) DO NOTHING`: hash the exact persisted row in `observation`
                // rather than the discarded in-memory struct so `observations_root_hash` is 100%
                // reconstructible from SQLite (`RT-02`).
                let stored = fetch_existing_stmt
                    .query_row([obs.event_id.as_str()], hydrate_observation_row)?;
                persisted_observations.push(stored);
            }
        }
    }

    let resp_iso = attempt
        .response_received_at
        .map(UtcTimestamp::to_rfc3339_millis_z);
    let payload_hex = payload_jcs_hash
        .map(Sha256Digest::to_hex)
        .or_else(|| attempt.payload_sha256.clone());

    let att_inserted = tx.execute(
        "INSERT INTO ingestion_attempt (
           attempt_id, source_id, request_started_at, response_received_at, outcome,
           http_status, payload_sha256, data_provenance, observations_written
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(attempt_id) DO NOTHING",
        params![
            attempt.attempt_id.as_str(),
            attempt.source_id.as_str(),
            attempt.request_started_at.to_rfc3339_millis_z(),
            resp_iso,
            attempt.outcome,
            attempt.http_status.map(i64::from),
            payload_hex,
            attempt.data_provenance.as_sql_str(),
            i64::from(written),
        ],
    )?;

    if att_inserted == 0 {
        if let Some(existing) = query_evidence_entry_by_attempt(&tx, &attempt.attempt_id)? {
            tx.commit()?;
            return Ok(AppendReceipt {
                attempt_id: attempt.attempt_id.clone(),
                observations_inserted: 0,
                evidence_entry: existing,
            });
        }
    }

    let tail: Option<(i64, String)> = tx
        .query_row(
            "SELECT seq, entry_hash FROM evidence_chain ORDER BY seq DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;

    let (prev_seq, prev_hash) = match tail {
        Some((seq_i64, hash_hex)) => {
            let seq_u64 = u64::try_from(seq_i64).unwrap_or(0);
            (seq_u64, Sha256Digest::from_hex(&hash_hex)?)
        }
        None => (0, Sha256Digest::GENESIS),
    };

    let recorded_at = attempt
        .response_received_at
        .unwrap_or(attempt.request_started_at);
    let entry = EvidenceChainEntry::build_next(
        prev_seq,
        prev_hash,
        attempt,
        &persisted_observations,
        payload_jcs_hash,
        recorded_at,
        signer,
    )?;

    let sig_hex = entry.ed25519_signature.map(hex::encode);
    let seq_i64 = i64::try_from(entry.seq).unwrap_or(i64::MAX);
    tx.execute(
        "INSERT INTO evidence_chain (
           seq, prev_entry_hash, attempt_id, source_id, data_provenance, recorded_at,
           outcome, payload_jcs_hash, observations_root_hash, entry_hash, ed25519_signature_hex
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            seq_i64,
            entry.prev_entry_hash.to_hex(),
            entry.attempt_id.as_str(),
            entry.source_id.as_str(),
            entry.provenance.as_sql_str(),
            entry.recorded_at.to_rfc3339_millis_z(),
            entry.outcome,
            entry.payload_jcs_hash.map(Sha256Digest::to_hex),
            entry.observations_root_hash.to_hex(),
            entry.entry_hash.to_hex(),
            sig_hex,
        ],
    )?;

    tx.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES (?1, ?2)",
        params![META_EVIDENCE_LINK_MIN_SEQ, entry.seq.to_string()],
    )?;

    if !persisted_observations.is_empty() {
        let mut link_stmt = tx.prepare_cached(
            "INSERT INTO evidence_observation_link(seq, ord, event_id) VALUES (?1, ?2, ?3)",
        )?;
        for (ord, p_obs) in persisted_observations.iter().enumerate() {
            let ord_i64 = i64::try_from(ord).unwrap_or(i64::MAX);
            link_stmt.execute(params![seq_i64, ord_i64, p_obs.event_id.as_str()])?;
        }
    }

    tx.commit()?;
    Ok(AppendReceipt {
        attempt_id: attempt.attempt_id.clone(),
        observations_inserted: written,
        evidence_entry: entry,
    })
}

fn query_evidence_entry_by_attempt(
    conn: &Connection,
    attempt_id: &AttemptId,
) -> Result<Option<EvidenceChainEntry>, StorageError> {
    conn.query_row(
        "SELECT seq, prev_entry_hash, attempt_id, source_id, data_provenance, recorded_at,
                outcome, payload_jcs_hash, observations_root_hash, entry_hash, ed25519_signature_hex
         FROM evidence_chain WHERE attempt_id=?1",
        [attempt_id.as_str()],
        hydrate_evidence_row,
    )
    .optional()
    .map_err(StorageError::from)
}

pub(crate) fn hydrate_evidence_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<EvidenceChainEntry> {
    let seq_i64: i64 = row.get(0)?;
    let prev_hex: String = row.get(1)?;
    let att_raw: String = row.get(2)?;
    let src_raw: String = row.get(3)?;
    let prov_raw: String = row.get(4)?;
    let rec_raw: String = row.get(5)?;
    let outcome: String = row.get(6)?;
    let payload_hex_opt: Option<String> = row.get(7)?;
    let obs_root_hex: String = row.get(8)?;
    let entry_hex: String = row.get(9)?;
    let sig_hex_opt: Option<String> = row.get(10)?;

    let to_sql_err = |msg: String| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, msg.into())
    };

    let seq = u64::try_from(seq_i64).map_err(|e| to_sql_err(e.to_string()))?;
    let prev_entry_hash =
        Sha256Digest::from_hex(&prev_hex).map_err(|e| to_sql_err(e.to_string()))?;
    let attempt_id = AttemptId::try_new(att_raw).map_err(|e| to_sql_err(e.to_string()))?;
    let source_id = SourceId::try_new(src_raw).map_err(|e| to_sql_err(e.to_string()))?;
    let provenance =
        DataProvenance::from_sql_str(&prov_raw).map_err(|e| to_sql_err(e.to_string()))?;
    let recorded_at =
        UtcTimestamp::parse_rfc3339_strict(&rec_raw).map_err(|e| to_sql_err(e.to_string()))?;
    let payload_jcs_hash = match payload_hex_opt {
        Some(h) => Some(Sha256Digest::from_hex(&h).map_err(|e| to_sql_err(e.to_string()))?),
        None => None,
    };
    let observations_root_hash =
        Sha256Digest::from_hex(&obs_root_hex).map_err(|e| to_sql_err(e.to_string()))?;
    let entry_hash = Sha256Digest::from_hex(&entry_hex).map_err(|e| to_sql_err(e.to_string()))?;
    let ed25519_signature = match sig_hex_opt {
        Some(sh) => {
            let mut buf = [0u8; 64];
            hex::decode_to_slice(&sh, &mut buf).map_err(|e| to_sql_err(e.to_string()))?;
            Some(buf)
        }
        None => None,
    };

    Ok(EvidenceChainEntry {
        seq,
        prev_entry_hash,
        attempt_id,
        source_id,
        provenance,
        recorded_at,
        outcome,
        payload_jcs_hash,
        observations_root_hash,
        entry_hash,
        ed25519_signature,
    })
}

fn exec_set_meta(conn: &mut Connection, key: &str, value: &str) -> Result<(), StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(
        "INSERT INTO meta(key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, value],
    )?;
    tx.commit()?;
    Ok(())
}

fn exec_increment_meta_u64(
    conn: &mut Connection,
    key: &str,
    delta: u64,
) -> Result<u64, StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let existing: Option<String> = tx
        .query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))
        .optional()?;
    let prev = existing.and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let updated = prev.saturating_add(delta);
    tx.execute(
        "INSERT INTO meta(key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, updated.to_string()],
    )?;
    tx.commit()?;
    Ok(updated)
}

fn exec_save_display_settings(
    conn: &mut Connection,
    room_id: &RoomId,
    fields: &[DisplayFieldSetting],
    updated_at: UtcTimestamp,
) -> Result<u32, StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current_rev: i64 = tx.query_row(
        "SELECT COALESCE(MAX(config_revision), 0) FROM display_settings WHERE room_id=?1",
        [room_id.as_str()],
        |r| r.get(0),
    )?;
    let next_rev_i64 = current_rev.saturating_add(1);
    let next_rev = u32::try_from(next_rev_i64).unwrap_or(u32::MAX);
    let updated_iso = updated_at.to_rfc3339_millis_z();

    {
        let mut stmt = tx.prepare_cached(
            "INSERT INTO display_settings (
               room_id, metric_id, enabled, display_order, label_zh,
               config_revision, local_operator_action, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'LOCAL_ADMIN_PATCH', ?7)
             ON CONFLICT(room_id, metric_id) DO UPDATE SET
               enabled=excluded.enabled,
               display_order=excluded.display_order,
               label_zh=excluded.label_zh,
               config_revision=excluded.config_revision,
               local_operator_action=excluded.local_operator_action,
               updated_at=excluded.updated_at",
        )?;
        for item in fields {
            stmt.execute(params![
                room_id.as_str(),
                item.metric_id.wire_id(),
                i64::from(u8::from(item.enabled)),
                i64::from(item.display_order.get()),
                item.label_zh.as_str(),
                i64::from(next_rev),
                updated_iso,
            ])?;
        }
    }

    tx.commit()?;
    Ok(next_rev)
}
