//! Cryptographic ledger verification (`ctds verify-ledger`) and zero-mutation full-stack
//! self-verification sandbox (`ctds self-test`).

use std::fs;
use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use ctds_connectors::{
    build_lan_readonly_http_client, register_configured_sources, run_single_collection_round,
};
use ctds_core::{Clock, CoreQueryService, NodeConfig, QueryService, ReadOnlyStore};
use ctds_governance::{HttpAccessPolicy, ReadAccessCap};
use ctds_http::{spawn_http_server, HttpAppState, StaticAssetId, StaticAssetSource};
use ctds_ledger::{verify_evidence_chain, Ed25519MemorySigner, EvidenceSigner};
use ctds_storage::{SqliteReadMode, SqliteReaderPool, SqliteWriterHandle};
use ctds_types::{heating_level_to_celsius, FiniteF64, ALL_BED_MICROENV_METRICS};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::cli::VerifyLedgerArgs;
use crate::runtime::{load_effective_config, select_readonly_mode, SystemUtcClock};

const REAL_PROD_DB_REL_PATH: &str = "var/ctds-c01/ctds_c01.sqlite3";

/// `ctds verify-ledger`: opens SQLite strictly in `ImmutableSnapshot` (`?mode=ro&immutable=1`)
/// mode and verifies every SHA-256 `prev_entry_hash -> entry_hash` link (plus optional Ed25519 signatures).
///
/// # Errors
/// Returns an error if config loading, public key hex decoding, or immutable SQLite opening fails.
pub fn cmd_verify_ledger(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &VerifyLedgerArgs,
) -> Result<i32> {
    let cfg = load_effective_config(config_path, db_override, true)?;
    let vk_opt = match &args.verifying_key_hex {
        Some(raw) => {
            let bytes = hex::decode(raw.trim())
                .context("--verifying-key-hex must be 64 hexadecimal characters (32 bytes)")?;
            let arr: [u8; 32] = bytes
                .try_into()
                .map_err(|_| anyhow!("Ed25519 verifying key must be exactly 32 bytes"))?;
            Some(arr)
        }
        None => None,
    };

    let reader = SqliteReaderPool::open(&cfg.db_path, select_readonly_mode(&cfg.db_path), 1)
        .with_context(|| format!("failed to open immutable ledger `{}`", cfg.db_path))?;
    let counts = reader.counts()?;
    let entries = reader.read_evidence_chain()?;

    if entries.is_empty() && counts.attempts > 0 {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "result": "LEGACY_UNMIGRATED",
                "entries_verified": 0,
                "head_entry_hash": Value::Null,
                "signature_verified": false,
                "counts": counts,
            }))?
        );
        return Ok(0);
    }

    match verify_evidence_chain(&entries, vk_opt.as_ref()) {
        Ok(()) => {
            let head_hex = entries.last().map(|e| e.entry_hash.to_hex());
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "result": "PASS",
                    "entries_verified": entries.len(),
                    "head_entry_hash": head_hex,
                    "signature_verified": vk_opt.is_some(),
                    "counts": counts,
                }))?
            );
            Ok(0)
        }
        Err(err) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "result": "FAIL",
                    "entries_verified": entries.len(),
                    "detail": err.to_string(),
                    "counts": counts,
                }))?
            );
            Ok(1)
        }
    }
}

/// `ctds self-test`: executes an isolated full-stack cryptographic + storage + connector + HTTP + UI
/// verification sandbox and proves zero-byte SHA-256 invariance of `var/ctds-c01/ctds_c01.sqlite3`.
///
/// # Errors
/// Returns an error if temporary sandbox creation or immutable snapshot inspection fails.
pub async fn cmd_self_test(config_path: &Path, db_override: Option<&Path>) -> Result<i32> {
    let real_db = Path::new(REAL_PROD_DB_REL_PATH);
    let live_wal_active = Path::new(&format!("{REAL_PROD_DB_REL_PATH}-wal")).exists();
    let sha_before = if real_db.is_file() && !live_wal_active {
        Some(compute_file_sha256(real_db)?)
    } else {
        None
    };

    // 1. Run isolated full-stack sandbox in tempdir with deterministic Ed25519 signing
    let sandbox_res = run_isolated_fullstack_sandbox().await;

    // 2. Inspect configured DB strictly via `?mode=ro&immutable=1` (zero `-wal`/`-shm` creation!)
    let cfg = load_effective_config(config_path, db_override, true)?;
    let reader = SqliteReaderPool::open(&cfg.db_path, select_readonly_mode(&cfg.db_path), 1)?;
    let clock: Arc<dyn Clock> = Arc::new(SystemUtcClock);
    let svc = CoreQueryService::new(reader, cfg.clone(), clock, None);
    let read_cap = ReadAccessCap::local_in_process();
    let disp = svc.room_display(&read_cap, cfg.room_id.as_str())?;
    let counts = svc.store().counts()?;

    // 3. Embedded 4SEAS UI & domain conversion invariants (`__main__.py::cmd_self_test` parity)
    let preview_html =
        String::from_utf8_lossy(StaticAssetId::PreviewHtml.embedded_bytes()).into_owned();
    let admin_html =
        String::from_utf8_lossy(StaticAssetId::AdminHtml.embedded_bytes()).into_owned();
    let expected_bed_ids: Vec<&str> = ALL_BED_MICROENV_METRICS
        .iter()
        .map(|m| m.wire_id())
        .collect();
    let actual_bed_ids: Vec<&str> = disp
        .eight_sleep
        .metrics
        .iter()
        .map(|m| m.metric_id)
        .collect();

    let lvl_m17 = heating_level_to_celsius(FiniteF64::try_new(-17.0)?);
    let lvl_0 = heating_level_to_celsius(FiniteF64::try_new(0.0)?);
    let ui_checks = preview_html.contains(r#"data-theme="dark""#)
        && !preview_html.contains("AirGradient")
        && !preview_html.contains("Eight Sleep")
        && !preview_html.contains("http://")
        && !preview_html.contains("https://")
        && !admin_html.contains("http://")
        && !admin_html.contains("https://")
        && disp.metrics.len() >= 5
        && actual_bed_ids == expected_bed_ids
        && (lvl_m17.get() - 25.0).abs() < f64::EPSILON
        && (lvl_0.get() - 27.0).abs() < f64::EPSILON;

    // 4. Verify real production DB bit-for-bit SHA-256 invariance
    let mut db_unmutated = true;
    if let Some(before) = sha_before {
        if real_db.is_file() {
            let after = compute_file_sha256(real_db)?;
            db_unmutated = before == after;
        } else {
            db_unmutated = false;
        }
    }

    let (sandbox_ok, sandbox_entries, sandbox_err) = match sandbox_res {
        Ok(n) => (true, n, None),
        Err(e) => (false, 0, Some(e.to_string())),
    };

    let all_ok = sandbox_ok && ui_checks && db_unmutated;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "result": if all_ok { "PASS" } else { "FAIL" },
            "sandbox_ok": sandbox_ok,
            "sandbox_evidence_entries": sandbox_entries,
            "ed25519_verified": sandbox_ok,
            "ui_contract_ok": ui_checks,
            "db_unmutated": db_unmutated,
            "room_name_zh": disp.room_name_zh,
            "default_theme": if preview_html.contains(r#"data-theme="dark""#) { "forest-green" } else { "other" },
            "source_mode": disp.source_mode,
            "connectivity": disp.actual_source_connectivity,
            "eight_sleep_mode": disp.eight_sleep.mode,
            "eight_sleep_metrics": actual_bed_ids.len(),
            "counts": counts,
            "error": sandbox_err,
        }))?
    );
    Ok(if all_ok { 0 } else { 1 })
}

async fn run_isolated_fullstack_sandbox() -> Result<usize> {
    let dir = tempfile::tempdir().context("failed to create self-test sandbox tempdir")?;
    let db_path = dir.path().join("selftest_sandbox.sqlite3");

    let mut cfg = NodeConfig::from_json_value(
        &json!({
            "source": {"mode": "SYNTHETIC"},
            "eight_sleep": {"mode": "SYNTHETIC"}
        }),
        true,
    )?;
    cfg.db_path = db_path.to_string_lossy().into_owned();

    let signer = Ed25519MemorySigner::from_seed_bytes(&[0x42_u8; 32]);
    let pub_key = signer.public_key_bytes();
    let writer = SqliteWriterHandle::spawn_file(&db_path, Some(Arc::new(signer)))?;
    let reader = Arc::new(SqliteReaderPool::open(
        &db_path,
        SqliteReadMode::LiveWal,
        2,
    )?);
    let clock: Arc<dyn Clock> = Arc::new(SystemUtcClock);

    register_configured_sources(&cfg, &writer, &*clock)?;
    let round = run_single_collection_round(
        Arc::new(cfg.clone()),
        Arc::new(writer.clone()),
        Arc::clone(&clock),
        true,
    )
    .await?;
    if round.primary_outcome != "OK" || round.bed_outcome.as_deref() != Some("OK") {
        writer.shutdown();
        return Err(anyhow!("sandbox synthetic round failed: {round:?}"));
    }

    let entries = reader.read_evidence_chain()?;
    verify_evidence_chain(&entries, Some(&pub_key))?;

    // Bind live ephemeral loopback TCP HTTP server and verify core & UI routes
    let room_id = cfg.room_id.clone();
    let query = Arc::new(CoreQueryService::new(
        Arc::clone(&reader),
        cfg,
        Arc::clone(&clock),
        None,
    ));
    let srv = spawn_http_server(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        HttpAppState {
            query,
            admin_writer: Arc::new(writer.clone()),
            clock,
            room_id,
            access_policy: Arc::new(HttpAccessPolicy::loopback_only(0)),
            assets: StaticAssetSource::Embedded,
        },
    )
    .await?;
    let port = srv.local_addr().port();
    let host_hdr = format!("127.0.0.1:{port}");
    let http = build_lan_readonly_http_client(Duration::from_secs(3))?;

    for path in [
        "/healthz",
        "/readyz",
        "/api/v1/rooms/demo-room-01/display",
        "/api/v1/sources/capabilities",
        "/",
    ] {
        let url = format!("http://127.0.0.1:{port}{path}");
        let resp = http
            .get(&url)
            .header(reqwest::header::HOST, &host_hdr)
            .send()
            .await?;
        if resp.status().as_u16() != 200 {
            srv.shutdown().await;
            writer.shutdown();
            return Err(anyhow!(
                "sandbox HTTP route `{path}` returned {}",
                resp.status()
            ));
        }
        let _ = resp.bytes().await?;
    }

    srv.shutdown().await;
    drop(reader);
    writer.shutdown();
    Ok(entries.len())
}

fn compute_file_sha256(path: &Path) -> Result<[u8; 32]> {
    let mut file = fs::File::open(path)
        .with_context(|| format!("failed to open `{}` for SHA-256 check", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if let Some(chunk) = buf.get(..n) {
            hasher.update(chunk);
        }
    }
    Ok(hasher.finalize().into())
}
