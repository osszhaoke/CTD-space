//! Operator binding, single-pass collection, cloud backfill sync, and read-only status commands.
//!
//! All secret inputs (`password`, `api_token`, `client_secret`) are read via hidden terminal
//! prompts (`rpassword`) or `stdin` pipes (never CLI flags!) and persisted exclusively via
//! born-`0600` atomic writes (`ctds_storage::save_config_json_atomic`).

use std::fs::OpenOptions;
use std::io::{self, BufRead, BufReader, IsTerminal, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use ctds_connectors::{
    build_external_https_client, discover_airgradient_explicit_cli, register_configured_sources,
    run_single_collection_round, sync_cloud_backfill_once, AirGradientCloudClient,
    CloudSyncTracker, CloudWindowEndpoint,
};
use ctds_core::{Clock, CloudSyncStatusProvider, ReadOnlyStore, SouthboundProtocol};
use ctds_storage::{
    default_config_template_json, enforce_and_verify_0600, init_default_config_file,
    load_config_json_from_path, update_config_json_locked, zeroize_json_value, SqliteReadMode,
    SqliteReaderPool, SqliteWriterHandle,
};
#[cfg(feature = "eight-sleep")]
use ctds_types::ALL_BED_MICROENV_METRICS;
use ctds_types::{CloudApiToken, CloudLocationId, ALL_AG_METRICS};
use serde_json::{json, Map, Value};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::cli::{
    BedModeArg, BindCloudArgs, BindEightSleepArgs, BindMqttArgs, CollectArgs, MqttModeArg,
    SyncCloudArgs,
};
use crate::runtime::{
    is_sandbox_mode, load_effective_config, select_readonly_mode, SystemUtcClock,
};

/// `ctds init-config`: creates a `0600` `SYNTHETIC` + `READY` template if absent; never overwrites.
///
/// # Errors
/// Returns an error if `config_path` is a symlink or `0600` permissions cannot be verified.
pub fn cmd_init_config(config_path: &Path) -> Result<i32> {
    let created = init_default_config_file(config_path, false)
        .with_context(|| format!("failed to initialize config at `{}`", config_path.display()))?;
    if created {
        println!("written SYNTHETIC template: {}", config_path.display());
    } else {
        println!("exists, not overwritten: {}", config_path.display());
    }
    Ok(0)
}

/// `ctds migrate-config`: validates, normalizes, and re-saves `config_path` atomically with `0600`.
///
/// # Errors
/// Returns an error if `config_path` is malformed or fails permission enforcement.
pub fn cmd_migrate_config(config_path: &Path) -> Result<i32> {
    if !config_path.exists() {
        println!("{}", json!({"migrated": false, "reason": "FILE_NOT_FOUND"}));
        return Ok(1);
    }
    let mut migrated = false;
    let mut es_mode = "READY".to_owned();
    update_config_json_locked(config_path, is_sandbox_mode(), |doc| {
        if let Some(es_obj) = doc
            .as_object_mut()
            .and_then(|r| r.get_mut("eight_sleep"))
            .and_then(Value::as_object_mut)
        {
            if es_obj.get("side").and_then(Value::as_str) != Some("solo") {
                es_obj.insert("side".to_owned(), Value::String("solo".to_owned()));
                migrated = true;
            }
            if let Some(m) = es_obj.get("mode").and_then(Value::as_str) {
                es_mode = m.to_owned();
            }
        }
        Ok(())
    })?;
    enforce_and_verify_0600(config_path)?;
    println!(
        "{}",
        json!({
            "migrated": migrated,
            "permissions": "0600",
            "mode": es_mode
        })
    );
    Ok(0)
}

/// `ctds auto-bind`: explicit CLI-only LAN discovery (`[AMBIGUITY-05] = A`), updating `config.json`
/// while protecting existing `LIVE` MQTT bindings and executing one initial collection round.
///
/// # Errors
/// Returns an error if config validation or SQLite persistence fails.
pub async fn cmd_auto_bind(config_path: &Path, db_override: Option<&Path>) -> Result<i32> {
    let sandbox = is_sandbox_mode();
    let mut initial_doc = load_or_default_json(config_path)?;
    let existing_mode = initial_doc
        .get("source")
        .and_then(|s| s.get("mode"))
        .and_then(Value::as_str)
        .unwrap_or("SYNTHETIC")
        .to_owned();
    let existing_proto = initial_doc
        .get("source")
        .and_then(|s| s.get("protocol"))
        .and_then(Value::as_str)
        .unwrap_or("http")
        .to_owned();
    let existing_url = initial_doc
        .get("source")
        .and_then(|s| s.get("base_url"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    zeroize_json_value(&mut initial_doc);

    let mut discovered = false;
    let mut binding_updated = false;
    let mut metrics_count = 0usize;

    // Never clobber an active LIVE MQTT binding during HTTP auto-bind (`mqtt_adapter` parity!)
    let found_opt = if !(existing_mode == "LIVE" && existing_proto == "mqtt") {
        discover_airgradient_explicit_cli(existing_url.as_deref(), None, Duration::from_secs(2), 16)
            .await?
    } else {
        None
    };

    let mut es_mode = "READY".to_owned();
    update_config_json_locked(config_path, sandbox, |doc| {
        let cur_mode = doc
            .get("source")
            .and_then(|s| s.get("mode"))
            .and_then(Value::as_str)
            .unwrap_or("SYNTHETIC")
            .to_owned();
        let cur_proto = doc
            .get("source")
            .and_then(|s| s.get("protocol"))
            .and_then(Value::as_str)
            .unwrap_or("http")
            .to_owned();
        let cur_url = doc
            .get("source")
            .and_then(|s| s.get("base_url"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        if !(cur_mode == "LIVE" && cur_proto == "mqtt") {
            if let Some(ref found) = found_opt {
                discovered = true;
                metrics_count = found.metrics_count;
                if let Some(src_obj) = doc
                    .as_object_mut()
                    .and_then(|r| r.get_mut("source"))
                    .and_then(Value::as_object_mut)
                {
                    let prev_rev = src_obj
                        .get("binding_revision")
                        .and_then(Value::as_u64)
                        .unwrap_or(1);
                    let url_changed =
                        cur_url.as_deref() != Some(found.base_url.as_str()) || cur_mode != "LIVE";
                    src_obj.insert("mode".to_owned(), Value::String("LIVE".to_owned()));
                    src_obj.insert("protocol".to_owned(), Value::String("http".to_owned()));
                    src_obj.insert("base_url".to_owned(), Value::String(found.base_url.clone()));
                    if url_changed {
                        binding_updated = true;
                        src_obj.insert("binding_revision".to_owned(), json!(prev_rev + 1));
                    }
                }
            }
        }
        if let Some(m) = doc
            .get("eight_sleep")
            .and_then(|e| e.get("mode"))
            .and_then(Value::as_str)
        {
            es_mode = m.to_owned();
        }
        Ok(())
    })?;

    let cfg = load_effective_config(config_path, db_override, false)?;

    let writer = SqliteWriterHandle::spawn_file(&cfg.db_path, None)?;
    let reader = SqliteReaderPool::open(&cfg.db_path, SqliteReadMode::LiveWal, 2)?;
    let clock: Arc<dyn Clock> = Arc::new(SystemUtcClock);
    register_configured_sources(&cfg, &writer, &*clock)?;

    let before_counts = reader.counts()?;
    let should_collect = discovered
        || (cfg.source.mode.provenance().as_sql_str() == "SYNTHETIC"
            && before_counts.observations == 0);

    let collect_outcome = if should_collect {
        let summary = run_single_collection_round(
            Arc::new(cfg.clone()),
            Arc::new(writer.clone()),
            Arc::clone(&clock),
            sandbox,
        )
        .await?;
        Some(summary.primary_outcome)
    } else {
        None
    };

    let after_counts = reader.counts()?;
    drop(reader);
    writer.shutdown();

    println!(
        "{}",
        serde_json::to_string(&json!({
            "discovered": discovered,
            "mode": cfg.source.mode.provenance().as_sql_str(),
            "eight_sleep_mode": es_mode,
            "room_name_zh": cfg.room_name_zh.as_str(),
            "binding_updated": binding_updated,
            "binding_revision": cfg.source.binding_revision.get(),
            "metrics_count": metrics_count,
            "collect_outcome": collect_outcome,
            "counts": after_counts,
        }))?
    );
    Ok(0)
}

/// `ctds bind-mqtt`: binds AirGradient ONE 8PSL local read-only MQTT (`listen` or `subscribe`).
///
/// # Errors
/// Returns an error if broker/sensor parameters fail validation or `0600` config persistence fails.
pub fn cmd_bind_mqtt(config_path: &Path, args: &BindMqttArgs) -> Result<i32> {
    if args.mqtt_mode == MqttModeArg::Subscribe && args.broker_url.is_none() {
        return Err(anyhow!(
            "--broker-url is required when --mqtt-mode subscribe"
        ));
    }
    let password_opt = if args.username.is_some() {
        Some(read_secret_input(
            args.password_stdin,
            "请输入 MQTT 密码: ",
        )?)
    } else {
        None
    };

    let mut next_rev = 2_u64;
    update_config_json_locked(config_path, is_sandbox_mode(), |doc| {
        let src_obj = ensure_child_object_core(doc, "source")?;
        let prev_rev = src_obj
            .get("binding_revision")
            .and_then(Value::as_u64)
            .unwrap_or(1);

        src_obj.insert("mode".to_owned(), Value::String("LIVE".to_owned()));
        src_obj.insert("protocol".to_owned(), Value::String("mqtt".to_owned()));
        match args.mqtt_mode {
            MqttModeArg::Listen => {
                src_obj.insert("mqtt_mode".to_owned(), Value::String("listen".to_owned()));
                src_obj.insert(
                    "mqtt_listen_host".to_owned(),
                    Value::String(args.listen_host.clone()),
                );
                src_obj.insert("mqtt_listen_port".to_owned(), json!(args.listen_port));
            }
            MqttModeArg::Subscribe => {
                let url = args.broker_url.as_deref().unwrap_or("");
                src_obj.insert(
                    "mqtt_mode".to_owned(),
                    Value::String("subscribe".to_owned()),
                );
                src_obj.insert(
                    "mqtt_broker_url".to_owned(),
                    Value::String(url.trim().to_owned()),
                );
            }
        }

        if let Some(ref sid) = args.sensor_id {
            src_obj.insert(
                "mqtt_expected_sensor_id".to_owned(),
                Value::String(sid.trim().to_owned()),
            );
        }
        if let Some(ref user) = args.username {
            src_obj.insert(
                "mqtt_username".to_owned(),
                Value::String(user.trim().to_owned()),
            );
        }
        if let Some(ref pw) = password_opt {
            src_obj.insert(
                "mqtt_password".to_owned(),
                Value::String(pw.as_str().to_owned()),
            );
        }
        next_rev = prev_rev + 1;
        src_obj.insert("binding_revision".to_owned(), json!(next_rev));
        Ok(())
    })?;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "mode": "LIVE",
            "protocol": "mqtt",
            "mqtt_mode": match args.mqtt_mode {
                MqttModeArg::Listen => "listen",
                MqttModeArg::Subscribe => "subscribe",
            },
            "auth_configured": args.username.is_some(),
            "sensor_filter_configured": args.sensor_id.is_some(),
            "binding_revision": next_rev,
            "outcome": "BOUND",
        }))?
    );
    Ok(0)
}

/// `ctds bind-cloud`: configures, checks, or disables AirGradient Cloud Public API v1 historical backfill.
///
/// # Errors
/// Returns an error if config validation or `0600` persistence fails.
pub async fn cmd_bind_cloud(config_path: &Path, args: &BindCloudArgs) -> Result<i32> {
    let sandbox = is_sandbox_mode();

    if args.check {
        let cfg = load_effective_config(config_path, None, true)?;
        let (Some(loc_id), Some(tok)) = (
            cfg.source.cloud_backfill.location_id,
            cfg.source.cloud_backfill.api_token.clone(),
        ) else {
            println!(
                "{}",
                json!({
                    "enabled": cfg.source.cloud_backfill.enabled,
                    "ok": false,
                    "outcome": "NO_CREDENTIALS"
                })
            );
            return Ok(1);
        };
        let (ok, outcome, scope_hash) = probe_ag_cloud(
            &cfg.source.cloud_backfill.api_base_url,
            loc_id,
            tok,
            sandbox,
        )
        .await?;
        println!(
            "{}",
            json!({
                "enabled": cfg.source.cloud_backfill.enabled,
                "ok": ok,
                "outcome": outcome,
                "scope_hash": scope_hash,
            })
        );
        return Ok(if ok { 0 } else { 1 });
    }

    if args.disable_cloud {
        update_config_json_locked(config_path, sandbox, |doc| {
            let src_obj = ensure_child_object_core(doc, "source")?;
            src_obj.insert("cloud_backfill_enabled".to_owned(), Value::Bool(false));
            Ok(())
        })?;
        println!("{}", json!({"enabled": false, "outcome": "DISABLED"}));
        return Ok(0);
    }

    let loc_raw = match args.location_id {
        Some(id) => id,
        None => {
            let line = prompt_required_visible_line("请输入 AirGradient Location ID: ")?;
            line.parse::<u32>()
                .context("Location ID must be a positive 32-bit integer")?
        }
    };
    let loc_id = CloudLocationId::try_new(loc_raw)?;
    let raw_tok = read_secret_input(args.token_stdin, "请输入 AirGradient API Token: ")?;
    let api_tok = CloudApiToken::try_new(raw_tok.as_str())?;

    update_config_json_locked(config_path, sandbox, |doc| {
        let src_obj = ensure_child_object_core(doc, "source")?;
        let prev_rev = src_obj
            .get("binding_revision")
            .and_then(Value::as_u64)
            .unwrap_or(1);
        src_obj.insert("cloud_location_id".to_owned(), json!(loc_id.get()));
        src_obj.insert(
            "cloud_api_token".to_owned(),
            Value::String(api_tok.expose_token().to_owned()),
        );
        src_obj.insert("cloud_backfill_enabled".to_owned(), Value::Bool(true));
        src_obj.insert("binding_revision".to_owned(), json!(prev_rev + 1));
        if let Some(ref earliest) = args.earliest_date {
            src_obj.insert(
                "cloud_earliest_date".to_owned(),
                Value::String(earliest.trim().to_owned()),
            );
        }
        if let Some(ref base) = args.cloud_base_url {
            src_obj.insert(
                "cloud_api_base_url".to_owned(),
                Value::String(base.trim().to_owned()),
            );
        }
        Ok(())
    })?;

    let cfg = load_effective_config(config_path, None, false)?;
    let (ok, outcome, scope_hash) = probe_ag_cloud(
        &cfg.source.cloud_backfill.api_base_url,
        loc_id,
        api_tok,
        sandbox,
    )
    .await?;

    println!(
        "{}",
        json!({
            "enabled": true,
            "location_id_configured": true,
            "token_configured": true,
            "scope_hash": scope_hash,
            "ok": ok,
            "outcome": outcome,
        })
    );
    Ok(if ok { 0 } else { 2 })
}

async fn probe_ag_cloud(
    base_url: &str,
    loc_id: CloudLocationId,
    api_tok: CloudApiToken,
    sandbox: bool,
) -> Result<(bool, &'static str, String)> {
    let http = build_external_https_client(Duration::from_secs(10), sandbox)?;
    let client = AirGradientCloudClient::new(http, base_url.to_owned(), loc_id, api_tok, sandbox)?;
    let scope_hash = client.scope_hash().as_str().to_owned();
    let now = SystemUtcClock.now_utc();
    let start = now.checked_add_secs(-900).unwrap_or(now);
    match client
        .fetch_window(CloudWindowEndpoint::Raw, start, now)
        .await
    {
        Ok(_) => Ok((true, "OK", scope_hash)),
        Err(ctds_connectors::ConnectorError::AuthRejected { .. }) => {
            Ok((false, "CLOUD_AUTH_REJECTED", scope_hash))
        }
        Err(ctds_connectors::ConnectorError::RateLimited { .. }) => {
            Ok((false, "CLOUD_RATE_LIMITED", scope_hash))
        }
        Err(_) => Ok((false, "CLOUD_NO_CONNECTION", scope_hash)),
    }
}

/// `ctds sync-cloud-history`: runs one resumable AirGradient Cloud backfill & gap-heal pass.
///
/// # Errors
/// Returns an error if storage cannot be opened.
pub async fn cmd_sync_cloud_history(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &SyncCloudArgs,
) -> Result<i32> {
    let sandbox = is_sandbox_mode();
    let cfg = load_effective_config(config_path, db_override, false)?;
    let (Some(loc_id), Some(tok)) = (
        cfg.source.cloud_backfill.location_id,
        cfg.source.cloud_backfill.api_token.clone(),
    ) else {
        println!(
            "{}",
            json!({"enabled": cfg.source.cloud_backfill.enabled, "state": "DISABLED", "outcome": "NO_CREDENTIALS"})
        );
        return Ok(1);
    };

    let writer = SqliteWriterHandle::spawn_file(&cfg.db_path, None)?;
    let reader = SqliteReaderPool::open(&cfg.db_path, SqliteReadMode::LiveWal, 2)?;
    let clock = SystemUtcClock;
    register_configured_sources(&cfg, &writer, &clock)?;

    let http = build_external_https_client(Duration::from_secs(15), sandbox)?;
    let client = AirGradientCloudClient::new(
        http,
        cfg.source.cloud_backfill.api_base_url.clone(),
        loc_id,
        tok.clone(),
        sandbox,
    )?;
    let cancel = CancellationToken::new();

    let res = sync_cloud_backfill_once(
        &reader,
        &writer,
        &cfg,
        &client,
        &clock,
        &cancel,
        Duration::from_millis(100),
        args.max_past_windows,
    )
    .await;
    drop(reader);
    writer.shutdown();

    match res {
        Ok(summary) => {
            println!(
                "{}",
                json!({
                    "enabled": true,
                    "state": summary.state,
                    "full_backfill_done": summary.full_backfill_done,
                    "windows_scanned": summary.windows_scanned,
                    "observations_written": summary.observations_written,
                    "outcome": "OK",
                })
            );
            Ok(0)
        }
        Err(ctds_connectors::ConnectorError::AuthRejected { .. }) => {
            println!(
                "{}",
                json!({"enabled": true, "state": "AUTH_REQUIRED", "outcome": "CLOUD_AUTH_REJECTED"})
            );
            Ok(2)
        }
        Err(ctds_connectors::ConnectorError::RateLimited { .. }) => {
            println!(
                "{}",
                json!({"enabled": true, "state": "RATE_LIMITED", "outcome": "CLOUD_RATE_LIMITED"})
            );
            Ok(2)
        }
        Err(e) => {
            tracing::warn!(error = %e, "sync-cloud-history failed");
            println!(
                "{}",
                json!({"enabled": true, "state": "ERROR", "outcome": "CLOUD_ERROR"})
            );
            Ok(2)
        }
    }
}

/// `ctds bind-eight-sleep`: configures or checks the non-biometric bed microenvironment connector.
///
/// # Errors
/// Returns an error if config validation or `0600` persistence fails.
pub async fn cmd_bind_eight_sleep(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &BindEightSleepArgs,
) -> Result<i32> {
    let sandbox = is_sandbox_mode();
    if args.check {
        return check_existing_bed_credentials(config_path, sandbox).await;
    }

    let mut doc = load_or_default_json(config_path)?;
    {
        let es_obj = ensure_child_object(&mut doc, "eight_sleep")?;
        if let Some(ref tz) = args.tz {
            es_obj.insert("timezone".to_owned(), Value::String(tz.trim().to_owned()));
        }
        if let Some(ref b) = args.base_url {
            es_obj.insert("base_url".to_owned(), Value::String(b.trim().to_owned()));
        }
        if let Some(ref a) = args.auth_url {
            es_obj.insert("auth_url".to_owned(), Value::String(a.trim().to_owned()));
        }
    }

    match args.mode {
        BedModeArg::Ready | BedModeArg::Synthetic => {
            let mut next_rev = 2_u64;
            update_config_json_locked(config_path, sandbox, |doc_locked| {
                let es_obj = ensure_child_object_core(doc_locked, "eight_sleep")?;
                if let Some(ref tz) = args.tz {
                    es_obj.insert("timezone".to_owned(), Value::String(tz.trim().to_owned()));
                }
                if let Some(ref b) = args.base_url {
                    es_obj.insert("base_url".to_owned(), Value::String(b.trim().to_owned()));
                }
                if let Some(ref a) = args.auth_url {
                    es_obj.insert("auth_url".to_owned(), Value::String(a.trim().to_owned()));
                }
                let prev = es_obj
                    .get("binding_revision")
                    .and_then(Value::as_u64)
                    .unwrap_or(1);
                es_obj.insert(
                    "mode".to_owned(),
                    Value::String(args.mode.as_config_str().to_owned()),
                );
                next_rev = prev + 1;
                es_obj.insert("binding_revision".to_owned(), json!(next_rev));
                Ok(())
            })?;
            zeroize_json_value(&mut doc);
            let cfg = load_effective_config(config_path, db_override, false)?;
            let writer = SqliteWriterHandle::spawn_file(&cfg.db_path, None)?;
            let reader = SqliteReaderPool::open(&cfg.db_path, SqliteReadMode::LiveWal, 2)?;
            let clock = SystemUtcClock;
            register_configured_sources(&cfg, &writer, &clock)?;
            let outcome = if args.mode == BedModeArg::Synthetic {
                ctds_connectors::ingest_synthetic_bed_once(&cfg, &writer, &clock, 0)?;
                "OK"
            } else {
                "READY"
            };
            let counts = reader.counts()?;
            drop(reader);
            writer.shutdown();
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "eight_sleep_mode": args.mode.as_config_str(),
                    "authenticated": false,
                    "binding_revision": next_rev,
                    "outcome": outcome,
                    "counts": counts,
                }))?
            );
            Ok(0)
        }
        BedModeArg::Live => {
            let res = bind_bed_live_mode(config_path, db_override, &mut doc, args, sandbox).await;
            zeroize_json_value(&mut doc);
            res
        }
    }
}

#[cfg(not(feature = "eight-sleep"))]
async fn check_existing_bed_credentials(_config_path: &Path, _sandbox: bool) -> Result<i32> {
    println!(
        "{}",
        json!({
            "authenticated": false,
            "device_ok": false,
            "outcome": "FEATURE_DISABLED",
            "detail": "rebuild with `--features eight-sleep` to enable live bed microenvironment polling"
        })
    );
    Ok(1)
}

#[cfg(feature = "eight-sleep")]
async fn check_existing_bed_credentials(config_path: &Path, sandbox: bool) -> Result<i32> {
    if !config_path.exists() {
        println!(
            "{}",
            json!({"authenticated": false, "device_ok": false, "outcome": "NO_CONFIG"})
        );
        return Ok(1);
    }
    let cfg = load_effective_config(config_path, None, false)?;
    let http = build_external_https_client(Duration::from_secs(10), sandbox)?;
    let client = ctds_connectors::eight_sleep::live::BedMicroenvClient::from_config(
        http,
        &cfg.bed_microenv,
        None,
        None,
        sandbox,
    )?;
    let now = SystemUtcClock.now_utc();
    match client.discover_ids(now).await {
        Ok((uid, did)) => {
            println!(
                "{}",
                json!({
                    "authenticated": true,
                    "device_ok": !uid.is_empty() && !did.is_empty(),
                    "outcome": "OK"
                })
            );
            Ok(0)
        }
        Err(ctds_connectors::ConnectorError::AuthRejected { .. }) => {
            println!(
                "{}",
                json!({"authenticated": false, "device_ok": false, "outcome": "AUTH_REJECTED"})
            );
            Ok(1)
        }
        Err(ctds_connectors::ConnectorError::RateLimited { .. }) => {
            println!(
                "{}",
                json!({"authenticated": false, "device_ok": false, "outcome": "RATE_LIMITED"})
            );
            Ok(1)
        }
        Err(_) => {
            println!(
                "{}",
                json!({"authenticated": false, "device_ok": false, "outcome": "NO_CONNECTION"})
            );
            Ok(1)
        }
    }
}

#[cfg(not(feature = "eight-sleep"))]
async fn bind_bed_live_mode(
    _config_path: &Path,
    _db_override: Option<&Path>,
    _doc: &mut Value,
    _args: &BindEightSleepArgs,
    _sandbox: bool,
) -> Result<i32> {
    println!(
        "{}",
        json!({
            "outcome": "FEATURE_DISABLED",
            "detail": "this binary was built without `--features eight-sleep`; rebuild with `--features eight-sleep` or use `--mode READY` / `--mode SYNTHETIC`"
        })
    );
    Ok(1)
}

#[cfg(feature = "eight-sleep")]
async fn bind_bed_live_mode(
    config_path: &Path,
    db_override: Option<&Path>,
    doc: &mut Value,
    args: &BindEightSleepArgs,
    sandbox: bool,
) -> Result<i32> {
    let email = match args.email {
        Some(ref e) => e.trim().to_owned(),
        None => prompt_optional_visible_line("请输入 Eight Sleep 注册邮箱（留空保持 READY）: ")?,
    };
    if email.is_empty() {
        update_config_json_locked(config_path, sandbox, |doc_locked| {
            let es_obj = ensure_child_object_core(doc_locked, "eight_sleep")?;
            es_obj.insert("mode".to_owned(), Value::String("READY".to_owned()));
            Ok(())
        })?;
        println!(
            "{}",
            json!({"eight_sleep_mode": "READY", "authenticated": false, "outcome": "SKIPPED"})
        );
        return Ok(0);
    }

    let password = read_secret_input(args.password_stdin, "请输入 Eight Sleep 登录密码: ")?;
    if password.is_empty() {
        return Err(anyhow!("Eight Sleep password must not be empty"));
    }
    let existing_cid = doc
        .get("eight_sleep")
        .and_then(|e| e.get("client_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned);
    let existing_csec = doc
        .get("eight_sleep")
        .and_then(|e| e.get("client_secret"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(|s| Zeroizing::new(s.to_owned()));

    let env_cid = std::env::var("CTDS_ES_CLIENT_ID")
        .or_else(|_| std::env::var("CTDS_EIGHT_SLEEP_CLIENT_ID"))
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let env_csec = std::env::var("CTDS_ES_CLIENT_SECRET")
        .or_else(|_| std::env::var("CTDS_EIGHT_SLEEP_CLIENT_SECRET"))
        .ok()
        .map(|s| Zeroizing::new(s.trim().to_owned()))
        .filter(|s| !s.is_empty());

    let client_id = match (&args.client_id, env_cid, existing_cid) {
        (Some(cid), _, _) => cid.trim().to_owned(),
        (None, Some(cid), _) => cid,
        (None, None, Some(cid)) => cid,
        (None, None, None) => prompt_required_visible_line(
            "请输入 Eight Sleep OAuth client_id: ",
        )
        .context(
            "Eight Sleep LIVE OAuth requires client_id (pass --client-id, set CTDS_ES_CLIENT_ID, or run in an interactive terminal)",
        )?,
    };
    let client_secret = match (args.client_secret_stdin, env_csec, existing_csec) {
        (true, _, _) => read_secret_input(true, "")?,
        (false, Some(sec), _) => sec,
        (false, None, Some(sec)) if args.client_id.is_none() => sec,
        (false, None, _) => read_secret_input(
            false,
            "请输入 Eight Sleep OAuth client_secret: ",
        )
        .context(
            "Eight Sleep LIVE OAuth requires client_secret (pass --client-secret-stdin, set CTDS_ES_CLIENT_SECRET, or run in an interactive terminal)",
        )?,
    };
    if client_id.is_empty() || client_secret.is_empty() {
        return Err(anyhow!(
            "Eight Sleep OAuth client_id and client_secret must both be non-empty"
        ));
    }

    {
        let es_obj = ensure_child_object(doc, "eight_sleep")?;
        let prev = es_obj
            .get("binding_revision")
            .and_then(Value::as_u64)
            .unwrap_or(1);
        es_obj.insert("mode".to_owned(), Value::String("LIVE".to_owned()));
        es_obj.insert("email".to_owned(), Value::String(email.clone()));
        es_obj.insert(
            "password".to_owned(),
            Value::String(password.as_str().to_owned()),
        );
        es_obj.insert("client_id".to_owned(), Value::String(client_id.clone()));
        es_obj.insert(
            "client_secret".to_owned(),
            Value::String(client_secret.as_str().to_owned()),
        );
        es_obj.remove("bearer_token");
        es_obj.remove("refresh_token");
        es_obj.insert("binding_revision".to_owned(), json!(prev + 1));
    }

    // Validate before touching network
    let temp_cfg = ctds_core::NodeConfig::from_json_value(doc, sandbox)?;
    let http = build_external_https_client(Duration::from_secs(12), sandbox)?;
    let client = ctds_connectors::eight_sleep::live::BedMicroenvClient::from_config(
        http,
        &temp_cfg.bed_microenv,
        None,
        None,
        sandbox,
    )?;

    let clock = SystemUtcClock;
    let now = clock.now_utc();
    let _ = client.refresh_or_authenticate(now).await?;
    let (uid, did) = client.discover_ids(now).await?;
    let snap_opt = client.session_snapshot();

    let mut next_rev = 2_u64;
    update_config_json_locked(config_path, sandbox, |doc_locked| {
        let es_obj = ensure_child_object_core(doc_locked, "eight_sleep")?;
        let prev = es_obj
            .get("binding_revision")
            .and_then(Value::as_u64)
            .unwrap_or(1);
        if let Some(ref tz) = args.tz {
            es_obj.insert("timezone".to_owned(), Value::String(tz.trim().to_owned()));
        }
        if let Some(ref b) = args.base_url {
            es_obj.insert("base_url".to_owned(), Value::String(b.trim().to_owned()));
        }
        if let Some(ref a) = args.auth_url {
            es_obj.insert("auth_url".to_owned(), Value::String(a.trim().to_owned()));
        }
        es_obj.insert("mode".to_owned(), Value::String("LIVE".to_owned()));
        es_obj.insert("email".to_owned(), Value::String(email.clone()));
        es_obj.insert(
            "password".to_owned(),
            Value::String(password.as_str().to_owned()),
        );
        es_obj.insert("client_id".to_owned(), Value::String(client_id.clone()));
        es_obj.insert(
            "client_secret".to_owned(),
            Value::String(client_secret.as_str().to_owned()),
        );
        if let Some(ref snap) = snap_opt {
            if let Some(ref b) = snap.bearer_token {
                es_obj.insert(
                    "bearer_token".to_owned(),
                    Value::String(b.expose_secret().to_owned()),
                );
            }
            if let Some(ref r) = snap.refresh_token {
                es_obj.insert(
                    "refresh_token".to_owned(),
                    Value::String(r.expose_secret().to_owned()),
                );
            }
            if let Some(exp) = snap.token_expires_at {
                es_obj.insert("token_expires_at".to_owned(), json!(exp));
            }
        }
        es_obj.insert("user_id".to_owned(), Value::String(uid.clone()));
        es_obj.insert("device_id".to_owned(), Value::String(did.clone()));
        next_rev = prev + 1;
        es_obj.insert("binding_revision".to_owned(), json!(next_rev));
        Ok(())
    })?;

    let cfg = load_effective_config(config_path, db_override, false)?;
    let writer = SqliteWriterHandle::spawn_file(&cfg.db_path, None)?;
    let reader = SqliteReaderPool::open(&cfg.db_path, SqliteReadMode::LiveWal, 2)?;
    register_configured_sources(&cfg, &writer, &clock)?;
    let poll = ctds_connectors::eight_sleep::live::poll_bed_microenv_live_once(
        &client, &cfg, &writer, &clock,
    )
    .await?;

    let mut metric_status = Map::new();
    for mid in ALL_BED_MICROENV_METRICS {
        let st = reader
            .latest_observation(
                &cfg.room_id,
                mid,
                false,
                cfg.bed_microenv
                    .mode
                    .active_provenance()
                    .unwrap_or(ctds_types::DataProvenance::Live),
            )?
            .map_or("NOT_PROVIDED", |o| o.reading.status().as_sql_str());
        metric_status.insert(mid.wire_id().to_owned(), Value::String(st.to_owned()));
    }
    let counts = reader.counts()?;
    drop(reader);
    writer.shutdown();

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "eight_sleep_mode": "LIVE",
            "authenticated": true,
            "user_id_configured": true,
            "device_id_configured": true,
            "outcome": poll.outcome,
            "binding_revision": next_rev,
            "metric_status": metric_status,
            "counts": counts,
        }))?
    );
    Ok(if poll.outcome == "OK" { 0 } else { 2 })
}

/// `ctds collect [--once]` / `ctds collect-once`: executes one bounded collection round.
///
/// # Errors
/// Returns an error if config loading or SQLite persistence fails.
pub async fn cmd_collect(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &CollectArgs,
) -> Result<i32> {
    let _ = args.once;
    let mut cfg = load_effective_config(config_path, db_override, false)?;
    if let Some(wait_s) = args.wait_seconds {
        cfg.timeout_s = u32::from(wait_s.clamp(1, 300));
    }

    let writer = SqliteWriterHandle::spawn_file(&cfg.db_path, None)?;
    let reader = SqliteReaderPool::open(&cfg.db_path, SqliteReadMode::LiveWal, 2)?;
    let clock: Arc<dyn Clock> = Arc::new(SystemUtcClock);

    let summary = run_single_collection_round(
        Arc::new(cfg.clone()),
        Arc::new(writer.clone()),
        clock,
        is_sandbox_mode(),
    )
    .await?;

    let provenance = cfg.source.mode.provenance();
    let last = reader.latest_attempt(&cfg.source.source_id, provenance, true)?;
    let mut metric_status = Map::new();
    if matches!(summary.primary_outcome.as_str(), "OK" | "MQTT_OK") {
        for mid in ALL_AG_METRICS {
            let st = reader
                .latest_observation(&cfg.room_id, mid, false, provenance)?
                .map(|o| Value::String(o.reading.status().as_sql_str().to_owned()))
                .unwrap_or(Value::Null);
            metric_status.insert(mid.wire_id().to_owned(), st);
        }
    }
    let counts = reader.counts()?;
    drop(reader);
    writer.shutdown();

    let proto_str = match cfg.source.protocol {
        SouthboundProtocol::Http => "http",
        SouthboundProtocol::Mqtt => "mqtt",
    };
    println!(
        "{}",
        serde_json::to_string(&json!({
            "mode": provenance.as_sql_str(),
            "protocol": proto_str,
            "outcome": summary.primary_outcome,
            "bed_outcome": summary.bed_outcome,
            "http_status": last.and_then(|a| a.http_status),
            "metric_status": metric_status,
            "counts": counts,
        }))?
    );
    Ok(
        if matches!(summary.primary_outcome.as_str(), "OK" | "MQTT_OK") {
            0
        } else {
            2
        },
    )
}

/// `ctds status`: opens the ledger strictly in `ImmutableSnapshot` (`?mode=ro&immutable=1`) mode
/// and prints table counts, latest attempt outcome, and cloud backfill progress.
///
/// # Errors
/// Returns an error if config validation or immutable SQLite opening fails.
pub fn cmd_status(config_path: &Path, db_override: Option<&Path>) -> Result<i32> {
    let cfg = load_effective_config(config_path, db_override, true)?;
    let reader = SqliteReaderPool::open(&cfg.db_path, select_readonly_mode(&cfg.db_path), 1)?;
    let provenance = cfg.source.mode.provenance();
    let last = reader.latest_attempt(&cfg.source.source_id, provenance, true)?;
    let cloud = CloudSyncTracker::from_store(&cfg, &reader).cloud_sync_snapshot();
    let counts = reader.counts()?;

    println!(
        "{}",
        serde_json::to_string(&json!({
            "counts": counts,
            "latest_outcome": last.as_ref().map(|a| a.outcome.as_str()),
            "latest_at": last.as_ref().map(|a| a.request_started_at.to_rfc3339_millis_z()),
            "cloud_backfill": cloud,
        }))?
    );
    Ok(0)
}

fn load_or_default_json(config_path: &Path) -> Result<Value> {
    if config_path.exists() {
        Ok(load_config_json_from_path(config_path)?)
    } else {
        Ok(default_config_template_json())
    }
}

fn ensure_child_object_core<'a>(
    doc: &'a mut Value,
    key: &str,
) -> std::result::Result<&'a mut Map<String, Value>, ctds_core::CoreError> {
    let root = doc
        .as_object_mut()
        .ok_or_else(|| ctds_core::CoreError::ConfigInvalid {
            detail: "config root must be a JSON object".to_owned(),
        })?;
    if !root.contains_key(key) {
        root.insert(key.to_owned(), Value::Object(Map::new()));
    }
    root.get_mut(key)
        .and_then(Value::as_object_mut)
        .ok_or_else(|| ctds_core::CoreError::ConfigInvalid {
            detail: format!("config `{key}` must be a JSON object"),
        })
}

fn ensure_child_object<'a>(doc: &'a mut Value, key: &str) -> Result<&'a mut Map<String, Value>> {
    ensure_child_object_core(doc, key).map_err(Into::into)
}

/// Reads an optional visible terminal line (`""` allowed on user Enter), preferring `/dev/tty`
/// when `stdin` is redirected (e.g. `--password-stdin`) and failing cleanly on non-interactive EOF.
#[cfg(feature = "eight-sleep")]
fn prompt_optional_visible_line(prompt: &str) -> Result<String> {
    let (line, n_bytes) = read_interactive_visible_line(prompt)?;
    if n_bytes == 0 {
        return Err(anyhow!(
            "interactive terminal input unavailable (EOF); pass explicit CLI flags instead"
        ));
    }
    Ok(line)
}

/// Reads a required non-empty visible terminal line, preferring `/dev/tty` when `stdin` is redirected.
fn prompt_required_visible_line(prompt: &str) -> Result<String> {
    let (line, n_bytes) = read_interactive_visible_line(prompt)?;
    if n_bytes == 0 || line.is_empty() {
        return Err(anyhow!("required input was empty or stdin reached EOF"));
    }
    Ok(line)
}

fn read_interactive_visible_line(prompt: &str) -> Result<(String, usize)> {
    if io::stdin().is_terminal() {
        print!("{prompt}");
        io::stdout().flush()?;
        let mut line = String::new();
        let n = io::stdin().lock().read_line(&mut line)?;
        return Ok((line.trim().to_owned(), n));
    }
    if let Ok(mut tty) = OpenOptions::new().read(true).write(true).open("/dev/tty") {
        tty.write_all(prompt.as_bytes())?;
        tty.flush()?;
        let mut reader = BufReader::new(tty);
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        return Ok((line.trim().to_owned(), n));
    }
    Err(anyhow!(
        "no controlling terminal available for interactive prompt"
    ))
}

fn read_secret_input(from_stdin: bool, prompt: &str) -> Result<Zeroizing<String>> {
    if from_stdin {
        let mut buf = Zeroizing::new(String::new());
        let n = io::stdin().lock().read_line(&mut buf)?;
        if n == 0 {
            return Err(anyhow!(
                "expected secret line on stdin, but stdin reached EOF"
            ));
        }
        let trimmed = Zeroizing::new(buf.trim().to_owned());
        Ok(trimmed)
    } else {
        let pw = Zeroizing::new(rpassword::prompt_password(prompt)?);
        let trimmed = Zeroizing::new(pw.trim().to_owned());
        Ok(trimmed)
    }
}
