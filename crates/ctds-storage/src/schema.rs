//! Backward-compatible SQLite DDL (`ctds.c01.store/0.1.0`) plus additive `evidence_chain` ledger
//! table and 6 database-enforced `APPEND_ONLY` triggers.

use rusqlite::Connection;

use crate::error::StorageError;

/// Backward-compatible baseline SQLite schema version (`meta.schema_version`).
pub const STORE_SCHEMA_VERSION: &str = "ctds.c01.store/0.1.0";

/// Additive evidence-chain extension version (`meta.evidence_chain_version`).
pub const EVIDENCE_CHAIN_META_VERSION: &str = "ctds.evidence-chain/0.2.0";

/// `meta` watermark key recording the first `evidence_chain.seq` linked in `evidence_observation_link`.
pub const META_EVIDENCE_LINK_MIN_SEQ: &str = "evidence_obs_link_min_seq";

/// Unified SQL effective timestamp expression (`[AMBIGUITY-07] = A`: `provider_observed_at` always
/// takes precedence over `gateway_received_at` when non-null across all metric domains).
pub const SQL_EFFECTIVE_TIME_EXPR: &str = "COALESCE(provider_observed_at, gateway_received_at)";

/// Complete idempotent DDL initializing the 5 legacy `ctds.c01.store/0.1.0` tables, the additive
/// `evidence_chain` table, indexes, and all 6 `APPEND_ONLY` `BEFORE UPDATE`/`BEFORE DELETE` triggers.
pub const LEDGER_DDL: &str = r"
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS source_registration (
  source_id TEXT PRIMARY KEY,
  provider TEXT NOT NULL,
  device_class TEXT NOT NULL,
  room_id TEXT NOT NULL,
  binding_revision INTEGER NOT NULL,
  configuration_version TEXT NOT NULL,
  status TEXT NOT NULL,
  capability_version TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ingestion_attempt (
  attempt_id TEXT PRIMARY KEY,
  source_id TEXT NOT NULL,
  request_started_at TEXT NOT NULL,
  response_received_at TEXT,
  outcome TEXT NOT NULL,
  http_status INTEGER,
  payload_sha256 TEXT,
  data_provenance TEXT NOT NULL CHECK (data_provenance IN ('LIVE','REPLAY','SYNTHETIC')),
  observations_written INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ix_attempt_src_time ON ingestion_attempt(source_id, request_started_at);
CREATE INDEX IF NOT EXISTS ix_attempt_src_prov_time ON ingestion_attempt(
  source_id,
  data_provenance,
  request_started_at
);
CREATE INDEX IF NOT EXISTS ix_attempt_src_prov_outcome_time ON ingestion_attempt(
  source_id,
  data_provenance,
  outcome,
  request_started_at
);

CREATE TABLE IF NOT EXISTS observation (
  event_id TEXT PRIMARY KEY,
  source_id TEXT NOT NULL,
  room_id TEXT NOT NULL,
  metric_id TEXT NOT NULL,
  value_status TEXT NOT NULL CHECK (value_status IN ('OBSERVED','EXPLICIT_NULL','NOT_PROVIDED','INVALID','NO_OBSERVATION')),
  value REAL,
  unit TEXT NOT NULL,
  provider_observed_at TEXT,
  gateway_received_at TEXT NOT NULL,
  time_basis TEXT NOT NULL,
  mapping_version TEXT NOT NULL,
  data_provenance TEXT NOT NULL CHECK (data_provenance IN ('LIVE','REPLAY','SYNTHETIC')),
  source_event_identity TEXT,
  revision INTEGER NOT NULL DEFAULT 1,
  CHECK ((value_status = 'OBSERVED') = (value IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS ix_obs_room_metric_time ON observation(room_id, metric_id, gateway_received_at);
CREATE INDEX IF NOT EXISTS ix_obs_room_metric_coalesce_time ON observation(
  room_id,
  metric_id,
  COALESCE(provider_observed_at, gateway_received_at)
);
CREATE INDEX IF NOT EXISTS ix_obs_room_metric_prov_status_time ON observation(
  room_id,
  metric_id,
  data_provenance,
  value_status,
  COALESCE(provider_observed_at, gateway_received_at)
);
CREATE INDEX IF NOT EXISTS ix_obs_room_metric_prov_time ON observation(
  room_id,
  metric_id,
  data_provenance,
  COALESCE(provider_observed_at, gateway_received_at)
);
CREATE INDEX IF NOT EXISTS ix_obs_src_prov_status_metric ON observation(
  source_id,
  data_provenance,
  value_status,
  metric_id
);
CREATE INDEX IF NOT EXISTS ix_obs_room_src_metric_prov_time ON observation(
  room_id,
  source_id,
  metric_id,
  data_provenance,
  COALESCE(provider_observed_at, gateway_received_at)
);
CREATE INDEX IF NOT EXISTS ix_obs_room_metric_prov_status_rxtime ON observation(
  room_id,
  metric_id,
  data_provenance,
  value_status,
  gateway_received_at
);

CREATE TABLE IF NOT EXISTS display_settings (
  room_id TEXT NOT NULL,
  metric_id TEXT NOT NULL,
  enabled INTEGER NOT NULL,
  display_order INTEGER NOT NULL,
  label_zh TEXT NOT NULL,
  config_revision INTEGER NOT NULL,
  local_operator_action TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (room_id, metric_id)
);

CREATE TABLE IF NOT EXISTS evidence_chain (
  seq INTEGER PRIMARY KEY,
  prev_entry_hash TEXT NOT NULL,
  attempt_id TEXT NOT NULL UNIQUE,
  source_id TEXT NOT NULL,
  data_provenance TEXT NOT NULL CHECK (data_provenance IN ('LIVE','REPLAY','SYNTHETIC')),
  recorded_at TEXT NOT NULL,
  outcome TEXT NOT NULL,
  payload_jcs_hash TEXT,
  observations_root_hash TEXT NOT NULL,
  entry_hash TEXT NOT NULL,
  ed25519_signature_hex TEXT
);

CREATE TABLE IF NOT EXISTS evidence_observation_link (
  seq INTEGER NOT NULL,
  ord INTEGER NOT NULL,
  event_id TEXT NOT NULL,
  PRIMARY KEY (seq, ord)
);

CREATE TRIGGER IF NOT EXISTS no_update_observation BEFORE UPDATE ON observation
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;
CREATE TRIGGER IF NOT EXISTS no_delete_observation BEFORE DELETE ON observation
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;

CREATE TRIGGER IF NOT EXISTS no_update_attempt BEFORE UPDATE ON ingestion_attempt
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;
CREATE TRIGGER IF NOT EXISTS no_delete_attempt BEFORE DELETE ON ingestion_attempt
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;

CREATE TRIGGER IF NOT EXISTS no_update_evidence_chain BEFORE UPDATE ON evidence_chain
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;
CREATE TRIGGER IF NOT EXISTS no_delete_evidence_chain BEFORE DELETE ON evidence_chain
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;

CREATE TRIGGER IF NOT EXISTS no_update_evidence_obs_link BEFORE UPDATE ON evidence_observation_link
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;
CREATE TRIGGER IF NOT EXISTS no_delete_evidence_obs_link BEFORE DELETE ON evidence_observation_link
  BEGIN SELECT RAISE(ABORT, 'APPEND_ONLY'); END;
";

/// Applies WAL/durability pragmas and idempotent schema migrations on a writable connection.
///
/// Preserves existing `ctds.c01.store/0.1.0` rows in place without altering historical rows.
///
/// # Errors
/// Returns [`StorageError::Sqlite`] if pragma configuration or DDL execution fails.
pub fn initialize_writable_connection(
    conn: &Connection,
    in_memory: bool,
) -> Result<(), StorageError> {
    conn.pragma_update(None, "busy_timeout", 5_000_i64)?;
    if !in_memory {
        let _: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
    }
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.execute_batch(LEDGER_DDL)?;
    conn.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', ?1)",
        [STORE_SCHEMA_VERSION],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES ('evidence_chain_version', ?1)",
        [EVIDENCE_CHAIN_META_VERSION],
    )?;
    Ok(())
}

/// Checks whether a table exists in `sqlite_master` (used on `?mode=ro&immutable=1` legacy DBs
/// where additive tables like `evidence_chain` may not have been created yet).
///
/// # Errors
/// Returns [`StorageError::Sqlite`] if querying `sqlite_master` fails.
pub fn table_exists(conn: &Connection, table_name: &str) -> Result<bool, StorageError> {
    let mut stmt = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
    )?;
    let exists: i64 = stmt.query_row([table_name], |r| r.get(0))?;
    Ok(exists != 0)
}
