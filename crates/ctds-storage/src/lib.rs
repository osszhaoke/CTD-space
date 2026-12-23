//! # `ctds-storage` (Tier 3 — Local-First Append-Only SQLite Ledger & `0600` Config Store)
//!
//! Backward-compatible persistence implementation for `ctds.c01.store/0.1.0` plus the
//! hash-chained `evidence_chain` table, single-writer SQLite actor, immutable/WAL read pool,
//! and symlink-safe (`O_NOFOLLOW`) `0600` configuration I/O.
//!
//! ## Domain Invariants
//! 1. **Peer Tier Isolation**: `ctds-storage` has zero dependency edges to `ctds-connectors`
//!    or `ctds-http`.
//! 2. **Database-Enforced Append-Only**: `ingestion_attempt`, `observation`, and `evidence_chain`
//!    reject `UPDATE` and `DELETE` via 6 SQLite `BEFORE` triggers (`APPEND_ONLY`).
//! 3. **Fail-Closed Secret Permissions**: Private configuration persistence creates temp files
//!    born with `0600` + `O_NOFOLLOW`, refuses symlinks, and fails hard if `0600` cannot be verified.

#![deny(unsafe_code)]

pub mod config_fs;
pub mod error;
pub mod reader_pool;
pub mod schema;
pub mod writer_actor;

pub use config_fs::{
    compute_config_sha256, default_config_template_json, enforce_and_verify_0600,
    init_default_config_file, load_config_json_from_path, load_node_config_from_path,
    save_config_json_atomic, update_config_json_locked, zeroize_json_value, MAX_CONFIG_FILE_BYTES,
};
pub use error::StorageError;
pub use reader_pool::{LedgerVerificationReport, SqliteReadMode, SqliteReaderPool};
pub use schema::{
    initialize_writable_connection, table_exists, EVIDENCE_CHAIN_META_VERSION, LEDGER_DDL,
    META_EVIDENCE_LINK_MIN_SEQ, SQL_EFFECTIVE_TIME_EXPR, STORE_SCHEMA_VERSION,
};
pub use writer_actor::SqliteWriterHandle;

/// Architectural DAG tier of `ctds-storage`.
pub const DAG_TIER: u8 = 3;

/// Verifies that `ctds-storage` sits strictly above Tier 0, Tier 1, and Tier 2 crates.
#[must_use]
pub const fn verify_dag_order() -> bool {
    DAG_TIER > ctds_core::DAG_TIER
        && DAG_TIER > ctds_ledger::DAG_TIER
        && DAG_TIER > ctds_governance::DAG_TIER
        && DAG_TIER > ctds_types::DAG_TIER
}

#[cfg(test)]
mod tests {
    use std::fs::{self, Permissions};
    use std::io::Read;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::path::Path;
    use std::sync::Arc;

    use ctds_core::{
        AdminSettingsWriter, Clock, CoreQueryService, LedgerWriter, NodeConfig, QueryService,
        ReadOnlyStore,
    };
    use ctds_governance::{LoopbackAdminCap, ReadAccessCap};
    use ctds_ledger::{
        derive_event_id, verify_evidence_chain, Ed25519MemorySigner, EvidenceSigner,
        NaturalEventKey, Sha256Digest,
    };
    use ctds_types::{
        AttemptId, BindingRevision, DataProvenance, DisplayFieldSetting, DisplayOrder, FiniteF64,
        IngestionAttemptRecord, MetricId, ObservationRecord, ObservationTime, RoomId, SafeLabelZh,
        SourceDbStatus, SourceId, SourceRegistration, UtcTimestamp, ValueReading,
        AG_LOCAL_MAPPING_VERSION,
    };
    use rusqlite::Connection;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    use super::*;

    struct FixedClock(UtcTimestamp);
    impl Clock for FixedClock {
        fn now_utc(&self) -> UtcTimestamp {
            self.0
        }
    }

    fn compute_file_sha256(path: &Path) -> Result<[u8; 32], std::io::Error> {
        let mut f = fs::File::open(path)?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            if let Some(chunk) = buf.get(..n) {
                hasher.update(chunk);
            }
        }
        Ok(hasher.finalize().into())
    }

    #[test]
    fn storage_tier_and_schema_version_are_valid() {
        assert_eq!(DAG_TIER, 3);
        assert!(verify_dag_order());
        assert_eq!(STORE_SCHEMA_VERSION, "ctds.c01.store/0.1.0");
    }

    #[test]
    fn append_only_triggers_reject_update_and_delete_on_all_three_history_tables(
    ) -> Result<(), StorageError> {
        let dir = tempfile::tempdir().map_err(|source| StorageError::Io {
            path: std::env::temp_dir(),
            source,
        })?;
        let db_path = dir.path().join("trigger_test.sqlite3");

        let writer = SqliteWriterHandle::spawn_file(&db_path, None)?;
        let src = SourceId::try_new("ag-room-01")?;
        let room = RoomId::try_new("demo-room-01")?;
        let t0 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T10:00:00Z")?;
        let key = NaturalEventKey::LocalReceipt {
            protocol_tag: "http-local",
            receipt_ms: t0.as_unix_millis(),
        };
        let (ev_id, ident) = derive_event_id(&src, &key, MetricId::Pm25);
        let obs = ObservationRecord {
            event_id: ev_id,
            source_id: src.clone(),
            room_id: room,
            metric_id: MetricId::Pm25,
            reading: ValueReading::Observed(FiniteF64::try_new(15.2)?),
            unit: "µg/m³".to_owned(),
            time: ObservationTime::ReceiptOnly {
                gateway_received_at: t0,
            },
            mapping_version: AG_LOCAL_MAPPING_VERSION.to_owned(),
            data_provenance: DataProvenance::Live,
            source_event_identity: Some(ident),
            revision: 1,
        };
        let att = IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-trigger-1")?,
            source_id: src,
            request_started_at: t0,
            response_received_at: Some(t0),
            outcome: "OK".to_owned(),
            http_status: Some(200),
            payload_sha256: None,
            data_provenance: DataProvenance::Live,
            observations_written: 1,
        };
        writer.append_attempt_batch(att, vec![obs], None)?;
        writer.shutdown();

        // Direct raw connection attempting UPDATE/DELETE on observation, ingestion_attempt, and evidence_chain MUST abort with APPEND_ONLY!
        let raw_conn = Connection::open(&db_path)?;
        for bad_sql in [
            "UPDATE observation SET value = 99.0",
            "DELETE FROM observation",
            "UPDATE ingestion_attempt SET outcome = 'FAKE'",
            "DELETE FROM ingestion_attempt",
            "UPDATE evidence_chain SET outcome = 'FAKE'",
            "DELETE FROM evidence_chain",
        ] {
            let err = raw_conn.execute(bad_sql, []);
            assert!(
                err.as_ref()
                    .err()
                    .is_some_and(|e| e.to_string().contains("APPEND_ONLY")),
                "expected APPEND_ONLY abort for `{bad_sql}`, got {err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn writer_actor_and_reader_pool_roundtrip_signed_evidence_chain_and_admin_settings(
    ) -> Result<(), StorageError> {
        let dir = tempfile::tempdir().map_err(|source| StorageError::Io {
            path: std::env::temp_dir(),
            source,
        })?;
        let db_path = dir.path().join("ctds_test.sqlite3");

        let signer = Arc::new(Ed25519MemorySigner::from_seed_bytes(&[42u8; 32]));
        let pk = signer.public_key_bytes();
        let dyn_signer: Arc<dyn EvidenceSigner> = signer;

        let writer = SqliteWriterHandle::spawn_file(&db_path, Some(dyn_signer))?;
        let reader = SqliteReaderPool::open(&db_path, SqliteReadMode::LiveWal, 4)?;

        let cfg = NodeConfig::from_json_value(
            &json!({"source": {"mode": "LIVE", "base_url": "http://192.168.1.50"}}),
            false,
        )?;
        let t1 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:58:00Z")?;
        let t2 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:59:00Z")?;
        let now = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00Z")?;

        writer.upsert_source(SourceRegistration {
            source_id: cfg.source.source_id.clone(),
            provider: "airgradient".to_owned(),
            device_class: "ONE-9PSL".to_owned(),
            room_id: cfg.room_id.clone(),
            binding_revision: BindingRevision::initial(),
            configuration_version: "0.2.0".to_owned(),
            status: SourceDbStatus::Active,
            capability_version: "0.2.0".to_owned(),
            updated_at: t1,
        })?;

        let key1 = NaturalEventKey::LocalReceipt {
            protocol_tag: "http-local",
            receipt_ms: t1.as_unix_millis(),
        };
        let (ev1, id1) = derive_event_id(&cfg.source.source_id, &key1, MetricId::Pm25);
        let obs1 = ObservationRecord {
            event_id: ev1,
            source_id: cfg.source.source_id.clone(),
            room_id: cfg.room_id.clone(),
            metric_id: MetricId::Pm25,
            reading: ValueReading::Observed(FiniteF64::try_new(8.4)?),
            unit: "µg/m³".to_owned(),
            time: ObservationTime::ReceiptOnly {
                gateway_received_at: t1,
            },
            mapping_version: AG_LOCAL_MAPPING_VERSION.to_owned(),
            data_provenance: DataProvenance::Live,
            source_event_identity: Some(id1),
            revision: 1,
        };
        let att1 = IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-round-1")?,
            source_id: cfg.source.source_id.clone(),
            request_started_at: t1,
            response_received_at: Some(t1),
            outcome: "OK".to_owned(),
            http_status: Some(200),
            payload_sha256: None,
            data_provenance: DataProvenance::Live,
            observations_written: 1,
        };
        let r1 = writer.append_attempt_batch(
            att1.clone(),
            vec![obs1.clone()],
            Some(Sha256Digest::hash_bytes(b"{\"pm02\":8.4}")),
        )?;
        assert_eq!(r1.observations_inserted, 1);
        assert_eq!(r1.evidence_entry.seq, 1);

        // Re-submitting the exact same attempt + observation is 100% idempotent (0 new rows, seq stays 1)
        let r1_dup = writer.append_attempt_batch(att1, vec![obs1.clone()], None)?;
        assert_eq!(r1_dup.observations_inserted, 0);
        assert_eq!(r1_dup.evidence_entry.seq, 1);

        // Second attempt re-submitting the SAME natural-key observation inserts 0 duplicate observations
        // while advancing evidence_chain to seq 2
        let att2 = IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-round-2")?,
            source_id: cfg.source.source_id.clone(),
            request_started_at: t2,
            response_received_at: Some(t2),
            outcome: "OK".to_owned(),
            http_status: Some(200),
            payload_sha256: None,
            data_provenance: DataProvenance::Live,
            observations_written: 0,
        };
        let r2 = writer.append_attempt_batch(att2, vec![obs1], None)?;
        assert_eq!(r2.observations_inserted, 0);
        assert_eq!(r2.evidence_entry.seq, 2);

        // Verify persisted signed evidence chain AND cross-table observation/attempt bindings
        let chain = reader.read_evidence_chain()?;
        assert_eq!(chain.len(), 2);
        verify_evidence_chain(&chain, Some(&pk))?;
        let full_report = reader.verify_full_ledger(Some(&pk))?;
        assert_eq!(full_report.entries_verified, 2);
        assert_eq!(full_report.cross_table_attempts_verified, 2);
        assert_eq!(full_report.cross_table_obs_batches_verified, 2);

        // Save display settings via LoopbackAdminCap
        let admin_cap = LoopbackAdminCap::local_cli_operator();
        let rev = writer.save_display_settings(
            &admin_cap,
            &cfg.room_id,
            vec![DisplayFieldSetting {
                metric_id: MetricId::Pm25,
                enabled: true,
                display_order: DisplayOrder::try_new(1)?,
                label_zh: SafeLabelZh::try_new("细颗粒物")?,
            }],
            now,
        )?;
        assert_eq!(rev, 1);

        // Query end-to-end through CoreQueryService
        let svc = CoreQueryService::new(reader, cfg, Arc::new(FixedClock(now)), None);
        let read_cap = ReadAccessCap::local_in_process();
        let disp = svc.room_display(&read_cap, "demo-room-01")?;
        assert_eq!(disp.config_revision, 1);
        let pm = disp
            .metrics
            .iter()
            .find(|m| m.metric_id == "pm2_5")
            .ok_or_else(|| StorageError::Core(ctds_core::CoreError::Storage("no pm2_5".into())))?;
        assert_eq!(pm.label_zh, "细颗粒物");
        assert_eq!(pm.value, Some(8.4));

        writer.shutdown();
        Ok(())
    }

    #[test]
    fn config_fs_enforces_0600_atomic_write_and_rejects_symlinks() -> Result<(), StorageError> {
        let dir = tempfile::tempdir().map_err(|source| StorageError::Io {
            path: std::env::temp_dir(),
            source,
        })?;
        let cfg_path = dir.path().join("config.json");

        assert!(init_default_config_file(&cfg_path, false)?);
        let meta = fs::symlink_metadata(&cfg_path).map_err(|source| StorageError::Io {
            path: cfg_path.clone(),
            source,
        })?;
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);

        // Loosen permissions to 0o644 and verify `init_default_config_file(..., false)` tightens back to 0o600
        fs::set_permissions(&cfg_path, Permissions::from_mode(0o644)).map_err(|source| {
            StorageError::Io {
                path: cfg_path.clone(),
                source,
            }
        })?;
        assert!(!init_default_config_file(&cfg_path, false)?);
        let tightened = fs::symlink_metadata(&cfg_path).map_err(|source| StorageError::Io {
            path: cfg_path.clone(),
            source,
        })?;
        assert_eq!(tightened.permissions().mode() & 0o777, 0o600);

        let loaded = load_node_config_from_path(&cfg_path, false, false)?;
        assert_eq!(loaded.room_id.as_str(), "demo-room-01");

        // Symlink attack test: symlink pointing to target file MUST be rejected on both read and write
        let victim = dir.path().join("victim.txt");
        fs::write(&victim, b"DO_NOT_TOUCH").map_err(|source| StorageError::Io {
            path: victim.clone(),
            source,
        })?;
        let link_path = dir.path().join("symlink_config.json");
        symlink(&victim, &link_path).map_err(|source| StorageError::Io {
            path: link_path.clone(),
            source,
        })?;

        assert!(matches!(
            load_config_json_from_path(&link_path),
            Err(StorageError::SymlinkOrSpecialFileRejected { .. })
        ));
        assert!(matches!(
            save_config_json_atomic(&link_path, &default_config_template_json(), false),
            Err(StorageError::SymlinkOrSpecialFileRejected { .. })
        ));
        let victim_bytes = fs::read(&victim).map_err(|source| StorageError::Io {
            path: victim,
            source,
        })?;
        assert_eq!(victim_bytes, b"DO_NOT_TOUCH");
        Ok(())
    }

    #[test]
    fn real_ctds_c01_sqlite3_immutable_read_compatibility_and_zero_mutation(
    ) -> Result<(), StorageError> {
        let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .unwrap_or_else(|| Path::new("."));
        let real_db = workspace_root.join("var/ctds-c01/ctds_c01.sqlite3");
        if !real_db.is_file() {
            // Skip gracefully on clean CI runners without local var/ctds-c01 runtime DB
            return Ok(());
        }

        let has_live_wal = workspace_root
            .join("var/ctds-c01/ctds_c01.sqlite3-wal")
            .exists();
        let sha_before = compute_file_sha256(&real_db).map_err(|source| StorageError::Io {
            path: real_db.clone(),
            source,
        })?;

        {
            let pool = SqliteReaderPool::open(&real_db, SqliteReadMode::ImmutableSnapshot, 2)?;
            let schema_ver = pool.get_meta("schema_version")?;
            assert_eq!(schema_ver.as_deref(), Some(STORE_SCHEMA_VERSION));

            let counts = pool.counts()?;
            assert!(counts.observations > 0);
            assert!(counts.attempts > 0);
            // Unmigrated legacy C01 DB has no evidence_chain table yet -> must return 0 cleanly
            assert_eq!(
                pool.read_evidence_chain()?.len() as u64,
                counts.evidence_entries
            );

            let room = RoomId::try_new("demo-room-01")?;
            let bounds = pool.series_bounds(&room, MetricId::Pm25, DataProvenance::Live)?;
            assert!(bounds.count > 0);

            let mut cfg = NodeConfig::from_json_value(
                &json!({"source": {"mode": "LIVE", "base_url": "http://192.168.1.50"}}),
                false,
            )?;
            if let Some(max_t) = bounds.max_t {
                let svc =
                    CoreQueryService::new(pool, cfg.clone(), Arc::new(FixedClock(max_t)), None);
                let cap = ReadAccessCap::local_in_process();
                let disp = svc.room_display(&cap, cfg.room_id.as_str())?;
                assert_eq!(disp.room_id, "demo-room-01");
                cfg.stale_after_s = 180;
            }
        }

        if !has_live_wal {
            let sha_after = compute_file_sha256(&real_db).map_err(|source| StorageError::Io {
                path: real_db,
                source,
            })?;
            assert_eq!(
                sha_before, sha_after,
                "ImmutableSnapshot read pool MUST NEVER mutate a single byte of quiescent ctds_c01.sqlite3"
            );
        }
        Ok(())
    }

    #[test]
    fn sqlite_query_plans_use_covering_composite_indexes_without_table_scans_or_temp_btrees(
    ) -> Result<(), StorageError> {
        let conn = rusqlite::Connection::open_in_memory()?;
        conn.execute_batch(LEDGER_DDL)?;

        let queries = [
            (
                "latest_observation_observed",
                format!(
                    "EXPLAIN QUERY PLAN SELECT event_id FROM observation
                     WHERE room_id='demo-room-01' AND metric_id='co2' AND data_provenance='LIVE' AND value_status='OBSERVED'
                     ORDER BY {SQL_EFFECTIVE_TIME_EXPR} DESC LIMIT 1"
                ),
            ),
            (
                "latest_observation_any",
                format!(
                    "EXPLAIN QUERY PLAN SELECT event_id FROM observation
                     WHERE room_id='demo-room-01' AND metric_id='co2' AND data_provenance='LIVE'
                     ORDER BY {SQL_EFFECTIVE_TIME_EXPR} DESC LIMIT 1"
                ),
            ),
            (
                "series_desc_limit",
                format!(
                    "EXPLAIN QUERY PLAN SELECT {SQL_EFFECTIVE_TIME_EXPR} AS t, value FROM observation
                     WHERE room_id='demo-room-01' AND metric_id='co2' AND data_provenance='LIVE'
                       AND value_status='OBSERVED' AND {SQL_EFFECTIVE_TIME_EXPR} >= '2026-01-01T00:00:00.000Z'
                     ORDER BY {SQL_EFFECTIVE_TIME_EXPR} DESC LIMIT 288"
                ),
            ),
            (
                "verified_live_metrics",
                "EXPLAIN QUERY PLAN SELECT DISTINCT metric_id FROM observation
                 WHERE source_id='ag-room-01' AND value_status='OBSERVED' AND data_provenance='LIVE'
                 ORDER BY metric_id ASC"
                    .to_owned(),
            ),
            (
                "window_observations",
                format!(
                    "EXPLAIN QUERY PLAN SELECT event_id FROM observation
                     WHERE room_id='demo-room-01' AND source_id='ag-room-01' AND metric_id='co2' AND data_provenance='LIVE'
                       AND {SQL_EFFECTIVE_TIME_EXPR} >= '2026-11-08T11:00:00.000Z'
                       AND {SQL_EFFECTIVE_TIME_EXPR} < '2026-11-08T12:00:00.000Z'
                     ORDER BY {SQL_EFFECTIVE_TIME_EXPR} ASC"
                ),
            ),
            (
                "last_success_attempt",
                "EXPLAIN QUERY PLAN SELECT attempt_id FROM ingestion_attempt
                 WHERE source_id='ag-room-01' AND data_provenance='LIVE'
                   AND outcome IN ('OK', 'MQTT_OK', 'MQTT_DUPLICATE')
                 ORDER BY request_started_at DESC, rowid DESC LIMIT 1"
                    .to_owned(),
            ),
        ];

        for (name, eqp_sql) in queries {
            let mut stmt = conn.prepare(&eqp_sql)?;
            let details: Vec<String> = stmt
                .query_map([], |row| row.get::<_, String>(3))?
                .collect::<Result<Vec<_>, _>>()?;
            let joined = details.join(" | ");
            assert!(
                !joined.contains("SCAN observation"),
                "{name} must never full-scan observation: {joined}"
            );
            assert!(
                !joined.contains("USE TEMP B-TREE"),
                "{name} must never materialize a temporary sort/distinct B-Tree: {joined}"
            );
        }
        Ok(())
    }

    #[test]
    fn verify_full_ledger_proves_duplicate_natural_keys_and_detects_cross_table_tampering(
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        use ctds_ledger::{Ed25519MemorySigner, EvidenceSigner, LedgerError};

        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("tamper_audit.sqlite3");
        let signer = Ed25519MemorySigner::from_seed_bytes(&[0x5A_u8; 32]);
        let vk = signer.public_key_bytes();

        let writer = SqliteWriterHandle::spawn_file(&db_path, Some(Arc::new(signer)))?;
        let reader = SqliteReaderPool::open(&db_path, SqliteReadMode::LiveWal, 2)?;

        let src = SourceId::try_new("ag-room-01")?;
        let room = RoomId::try_new("demo-room-01")?;
        let t1 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00Z")?;
        let t2 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:05Z")?;

        // Batch 1 inserts observation with natural-key EventId
        let nat_key = NaturalEventKey::LocalReceipt {
            protocol_tag: "mqtt-local",
            receipt_ms: t1.as_unix_millis(),
        };
        let (ev_id, ident) = derive_event_id(&src, &nat_key, MetricId::Co2);
        let obs1 = ObservationRecord {
            event_id: ev_id.clone(),
            source_id: src.clone(),
            room_id: room.clone(),
            metric_id: MetricId::Co2,
            reading: ValueReading::Observed(FiniteF64::try_new(420.0)?),
            unit: "ppm".to_owned(),
            time: ObservationTime::ReceiptOnly {
                gateway_received_at: t1,
            },
            mapping_version: "ag-local-v1".to_owned(),
            data_provenance: DataProvenance::Live,
            source_event_identity: Some(ident.clone()),
            revision: 1,
        };
        let att1 = IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-cross-1")?,
            source_id: src.clone(),
            request_started_at: t1,
            response_received_at: Some(t1),
            outcome: "OK".to_owned(),
            http_status: Some(200),
            payload_sha256: Some("d".repeat(64)),
            data_provenance: DataProvenance::Live,
            observations_written: 1,
        };
        let rec1 = writer.append_attempt_batch(
            att1,
            vec![obs1],
            Some(Sha256Digest::from_hex(&"d".repeat(64))?),
        )?;
        assert_eq!(rec1.observations_inserted, 1);

        // Batch 2 arrives with the SAME EventId (`ON CONFLICT DO NOTHING`) but a different timestamp & value.
        // `observations_root_hash` MUST commit to the persisted observation (`420.0 @ t1`), not the discarded duplicate!
        let obs2_dup = ObservationRecord {
            event_id: ev_id,
            source_id: src.clone(),
            room_id: room,
            metric_id: MetricId::Co2,
            reading: ValueReading::Observed(FiniteF64::try_new(999.0)?),
            unit: "ppm".to_owned(),
            time: ObservationTime::ReceiptOnly {
                gateway_received_at: t2,
            },
            mapping_version: "ag-local-v1".to_owned(),
            data_provenance: DataProvenance::Live,
            source_event_identity: Some("id-co2-1".to_owned()),
            revision: 1,
        };
        let att2 = IngestionAttemptRecord {
            attempt_id: AttemptId::try_new("att-cross-2")?,
            source_id: src,
            request_started_at: t2,
            response_received_at: Some(t2),
            outcome: "MQTT_DUPLICATE".to_owned(),
            http_status: None,
            payload_sha256: Some("d".repeat(64)),
            data_provenance: DataProvenance::Live,
            observations_written: 0,
        };
        let rec2 = writer.append_attempt_batch(
            att2,
            vec![obs2_dup],
            Some(Sha256Digest::from_hex(&"d".repeat(64))?),
        )?;
        assert_eq!(rec2.observations_inserted, 0);

        let report = reader.verify_full_ledger(Some(&vk))?;
        assert_eq!(report.entries_verified, 2);
        assert_eq!(report.cross_table_attempts_verified, 2);
        assert_eq!(report.cross_table_obs_batches_verified, 2);
        assert!(report.signature_verified);

        drop(reader);
        writer.shutdown();

        // Simulate privileged offline attacker dropping `no_update_observation` trigger, mutating `observation.value`,
        // and restoring the trigger without touching `evidence_chain`.
        {
            let raw_conn = rusqlite::Connection::open(&db_path)?;
            raw_conn.execute_batch(
                "DROP TRIGGER no_update_observation;
                 UPDATE observation SET value = 888.0;
                 CREATE TRIGGER no_update_observation
                 BEFORE UPDATE ON observation
                 BEGIN
                     SELECT RAISE(ABORT, 'APPEND_ONLY_VIOLATION: observation cannot be updated');
                 END;",
            )?;
        }

        let tampered_reader =
            SqliteReaderPool::open(&db_path, SqliteReadMode::ImmutableSnapshot, 1)?;
        let err = tampered_reader.verify_full_ledger(Some(&vk));
        assert!(
            matches!(
                err,
                Err(StorageError::Ledger(LedgerError::CrossTableMismatch {
                    seq: 1,
                    ..
                }))
            ),
            "expected CrossTableMismatch on tampered observation row, got: {err:?}"
        );
        Ok(())
    }
}
