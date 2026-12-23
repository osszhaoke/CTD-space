//! Runtime composition helpers: system UTC clock, file-mtime `ConfigReloader`, `0600` OAuth token
//! persister, environment-derived `HttpAccessPolicy`, and foreground `ctds serve` lifecycle.

use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::{anyhow, Context, Result};
use ctds_connectors::{
    register_configured_sources, spawn_supervisor, CloudSyncTracker, ConfigReloader, SupervisorDeps,
};
use ctds_core::{
    Clock, CloudSyncStatusProvider, CoreError, CoreQueryService, NodeConfig, SharedNodeConfig,
};
use ctds_governance::{HttpAccessPolicy, IpCidr};
use ctds_http::{spawn_http_server, HttpAppState, StaticAssetSource};
use ctds_ledger::{Ed25519MemorySigner, EvidenceSigner};
use ctds_storage::{
    compute_config_sha256, enforce_and_verify_0600, init_default_config_file,
    load_node_config_from_path, SqliteReadMode, SqliteReaderPool, SqliteWriterHandle,
};
use ctds_types::UtcTimestamp;
use zeroize::Zeroizing;

#[cfg(feature = "eight-sleep")]
use ctds_storage::update_config_json_locked;

use crate::cli::{ServeArgs, DEFAULT_CONFIG_REL_PATH};

/// Real system UTC clock implementing [`Clock`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemUtcClock;

impl Clock for SystemUtcClock {
    fn now_utc(&self) -> UtcTimestamp {
        let ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        UtcTimestamp::from_unix_millis(ms).unwrap_or(UtcTimestamp::UNIX_EPOCH)
    }
}

/// Returns `true` when `CTDS_TEST_SANDBOX=1` is active (permits loopback mock HTTP endpoints in tests).
#[must_use]
pub fn is_sandbox_mode() -> bool {
    std::env::var("CTDS_TEST_SANDBOX").as_deref() == Ok("1")
}

/// Selects [`SqliteReadMode::LiveWal`] when a live `<db_path>-wal` sidecar already exists on disk,
/// and [`SqliteReadMode::ImmutableSnapshot`] (`?mode=ro&immutable=1`, zero `-wal`/`-shm` creation)
/// when inspecting a quiescent or frozen database.
#[must_use]
pub fn select_readonly_mode(db_path: &str) -> SqliteReadMode {
    if Path::new(&format!("{db_path}-wal")).exists() {
        SqliteReadMode::LiveWal
    } else {
        SqliteReadMode::ImmutableSnapshot
    }
}

/// Resolves the private configuration path (`--config` or `var/ctds-c01/config.json`).
#[must_use]
pub fn resolve_config_path(cli_config: Option<&Path>) -> PathBuf {
    cli_config.map_or_else(|| PathBuf::from(DEFAULT_CONFIG_REL_PATH), Path::to_path_buf)
}

/// Anchors a relative `db_path` against the workspace/bundle root inferred from `config_path`
/// so Finder `.command` launches and cross-directory CLI invocations never create a split-brain DB.
#[must_use]
pub fn anchor_relative_db_path(config_path: &Path, db_path: &str) -> String {
    if db_path.is_empty() || db_path == ":memory:" {
        return db_path.to_owned();
    }
    let p = Path::new(db_path);
    if p.is_absolute() {
        return db_path.to_owned();
    }
    let Some(cfg_dir) = config_path.parent().filter(|d| !d.as_os_str().is_empty()) else {
        return db_path.to_owned();
    };
    if cfg_dir.ends_with("var/ctds-c01") {
        if let Some(root) = cfg_dir.parent().and_then(Path::parent) {
            if !root.as_os_str().is_empty() {
                return root.join(p).to_string_lossy().into_owned();
            }
        }
        return db_path.to_owned();
    }
    if config_path.is_absolute() {
        return cfg_dir.join(p).to_string_lossy().into_owned();
    }
    db_path.to_owned()
}

/// Loads [`NodeConfig`] from `config_path` and applies optional `--db-path` override.
///
/// # Errors
/// Returns an error if `config_path` fails symlink/permission/schema validation.
pub fn load_effective_config(
    config_path: &Path,
    db_override: Option<&Path>,
    allow_missing_default: bool,
) -> Result<NodeConfig> {
    let mut cfg = load_node_config_from_path(config_path, is_sandbox_mode(), allow_missing_default)
        .with_context(|| {
            format!(
                "failed to load configuration from `{}`",
                config_path.display()
            )
        })?;
    if let Some(db) = db_override {
        cfg.db_path = db.to_string_lossy().into_owned();
    } else {
        cfg.db_path = anchor_relative_db_path(config_path, &cfg.db_path);
    }
    Ok(cfg)
}

/// File-backed [`ConfigReloader`] watching the SHA-256 content digest of `config.json` to hot-resume
/// `AuthPaused` sources when an operator runs `ctds bind-*`.
///
/// `last_sha256` is updated **only** after `load_node_config_from_path` validates the new file,
/// guaranteeing same-second equal-length edits are detected and transient parse errors never poison reloads.
#[derive(Debug)]
pub struct FileConfigReloader {
    config_path: PathBuf,
    db_override: Option<PathBuf>,
    sandbox_mode: bool,
    last_sha256: Mutex<Option<[u8; 32]>>,
}

impl FileConfigReloader {
    /// Creates a new `FileConfigReloader` seeded with the current SHA-256 digest of `config_path`.
    #[must_use]
    pub fn new(config_path: PathBuf, db_override: Option<PathBuf>, sandbox_mode: bool) -> Self {
        let initial = compute_config_sha256(&config_path).ok();
        Self {
            config_path,
            db_override,
            sandbox_mode,
            last_sha256: Mutex::new(initial),
        }
    }
}

impl ConfigReloader for FileConfigReloader {
    fn reload_if_changed(&self) -> std::result::Result<Option<NodeConfig>, CoreError> {
        let Ok(cur_sha) = compute_config_sha256(&self.config_path) else {
            return Ok(None);
        };
        let unchanged = match self.last_sha256.lock() {
            Ok(guard) => *guard == Some(cur_sha),
            Err(_) => return Ok(None),
        };
        if unchanged {
            return Ok(None);
        }
        let mut cfg = load_node_config_from_path(&self.config_path, self.sandbox_mode, false)?;
        if let Some(ref db) = self.db_override {
            cfg.db_path = db.to_string_lossy().into_owned();
        } else {
            cfg.db_path = anchor_relative_db_path(&self.config_path, &cfg.db_path);
        }
        if let Ok(mut guard) = self.last_sha256.lock() {
            *guard = Some(cur_sha);
        }
        Ok(Some(cfg))
    }
}

/// Cross-process locked, atomic `0600` disk persister synchronizing refreshed OAuth tokens into `config.json`
/// when compiled with `--features eight-sleep`.
#[cfg(feature = "eight-sleep")]
#[derive(Debug)]
pub struct FileBedAuthPersister {
    config_path: PathBuf,
    sandbox_mode: bool,
    write_lock: Mutex<()>,
}

#[cfg(feature = "eight-sleep")]
impl FileBedAuthPersister {
    /// Constructs a new `FileBedAuthPersister` targeting `config_path`.
    #[must_use]
    pub const fn new(config_path: PathBuf, sandbox_mode: bool) -> Self {
        Self {
            config_path,
            sandbox_mode,
            write_lock: Mutex::new(()),
        }
    }
}

#[cfg(feature = "eight-sleep")]
impl ctds_connectors::eight_sleep::live::BedAuthStatePersister for FileBedAuthPersister {
    fn persist_auth_session(&self, session: &ctds_connectors::eight_sleep::live::BedAuthSession) {
        let Ok(_guard) = self.write_lock.lock() else {
            return;
        };
        let res = update_config_json_locked(&self.config_path, self.sandbox_mode, |doc| {
            if let Some(es_obj) = doc
                .as_object_mut()
                .and_then(|root| root.get_mut("eight_sleep"))
                .and_then(serde_json::Value::as_object_mut)
            {
                if let Some(ref b) = session.bearer_token {
                    es_obj.insert(
                        "bearer_token".to_owned(),
                        serde_json::Value::String(b.expose_secret().to_owned()),
                    );
                }
                if let Some(ref r) = session.refresh_token {
                    es_obj.insert(
                        "refresh_token".to_owned(),
                        serde_json::Value::String(r.expose_secret().to_owned()),
                    );
                }
                if let Some(exp) = session.token_expires_at {
                    es_obj.insert("token_expires_at".to_owned(), serde_json::json!(exp));
                }
                if let Some(ref uid) = session.user_id {
                    es_obj.insert(
                        "user_id".to_owned(),
                        serde_json::Value::String(uid.expose_secret().to_owned()),
                    );
                }
                if let Some(ref did) = session.device_id {
                    es_obj.insert(
                        "device_id".to_owned(),
                        serde_json::Value::String(did.expose_secret().to_owned()),
                    );
                }
            }
            Ok(())
        });
        if let Err(e) = res {
            tracing::warn!(error = %e, "failed to persist refreshed bed OAuth session to config.json");
        }
    }
}

/// Loads an optional 32-byte Ed25519 ledger signer from `--signing-key-file` (requiring `0600`)
/// or `CTDS_ED25519_SEED_HEX`.
///
/// # Errors
/// Returns an error if the seed file has insecure permissions or invalid 64-hex encoding.
pub fn load_optional_ed25519_signer(
    signing_key_file: Option<&Path>,
) -> Result<Option<Arc<dyn EvidenceSigner>>> {
    let raw_hex = if let Some(path) = signing_key_file {
        enforce_and_verify_0600(path).with_context(|| {
            format!(
                "Ed25519 signing key file `{}` must be a regular 0600 file",
                path.display()
            )
        })?;
        Zeroizing::new(
            fs::read_to_string(path)
                .with_context(|| format!("failed reading signing key file `{}`", path.display()))?,
        )
    } else if let Ok(env_hex) = std::env::var("CTDS_ED25519_SEED_HEX") {
        let wrapped = Zeroizing::new(env_hex);
        if wrapped.trim().is_empty() {
            return Ok(None);
        }
        wrapped
    } else {
        return Ok(None);
    };

    let decoded = Zeroizing::new(
        hex::decode(raw_hex.trim())
            .context("Ed25519 signing seed must be 64 hexadecimal characters (32 bytes)")?,
    );
    if decoded.len() != 32 {
        return Err(anyhow!(
            "Ed25519 signing seed must be exactly 32 bytes (64 hex chars)"
        ));
    }
    let mut seed = [0u8; 32];
    seed.copy_from_slice(&decoded);
    let signer = Ed25519MemorySigner::from_seed_bytes(&seed);
    seed.fill(0);
    Ok(Some(Arc::new(signer)))
}

/// Builds the northbound [`HttpAccessPolicy`] from CLI flags and explicit container/LAN env vars.
///
/// # Errors
/// Returns an error if `CTDS_ALLOWED_NETWORKS` contains an invalid CIDR block.
pub fn build_http_access_policy(
    bind_ip: IpAddr,
    listen_port: u16,
    cli_lan_flag: bool,
) -> Result<HttpAccessPolicy> {
    let in_container = std::env::var("CTDS_IN_CONTAINER").as_deref() == Ok("1")
        || Path::new("/.dockerenv").exists()
        || Path::new("/run/.containerenv").exists();
    let allow_lan_read = cli_lan_flag || std::env::var("CTDS_ALLOW_LAN").as_deref() == Ok("1");

    let mut extra_allowed_networks = Vec::new();
    if let Ok(nets) = std::env::var("CTDS_ALLOWED_NETWORKS") {
        for item in nets.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let cidr = IpCidr::parse(item)
                .with_context(|| format!("invalid CIDR `{item}` in CTDS_ALLOWED_NETWORKS"))?;
            extra_allowed_networks.push(cidr);
        }
    }

    let extra_allowed_hosts = std::env::var("CTDS_ALLOWED_HOSTS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();

    let extra_allowed_origins = std::env::var("CTDS_ALLOWED_ORIGINS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();

    Ok(HttpAccessPolicy {
        listen_port,
        bind_wildcard: bind_ip.is_unspecified(),
        in_container,
        allow_lan_read,
        extra_allowed_networks,
        extra_allowed_hosts,
        extra_allowed_origins,
    })
}

/// Runs the foreground `ctds serve` / `ctds run` node until `SIGINT` or `SIGTERM`.
///
/// # Errors
/// Returns an error on invalid config, database open failure, or TCP port bind failure.
pub async fn run_serve_foreground(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &ServeArgs,
) -> Result<()> {
    if !config_path.exists() {
        let _ = init_default_config_file(config_path, false).with_context(|| {
            format!(
                "failed to initialize default config at `{}`",
                config_path.display()
            )
        })?;
    }

    let mut cfg = load_effective_config(config_path, db_override, false)?;
    if let Some(p) = args.port {
        cfg.listen_port = p;
    }

    let allow_lan = args.lan || std::env::var("CTDS_ALLOW_LAN").as_deref() == Ok("1");
    let host_str = args
        .host
        .clone()
        .or_else(|| std::env::var("CTDS_LISTEN_HOST").ok())
        .unwrap_or_else(|| {
            if allow_lan {
                "0.0.0.0".to_owned()
            } else {
                "127.0.0.1".to_owned()
            }
        });
    let bind_ip: IpAddr = host_str
        .parse()
        .with_context(|| format!("invalid bind host IP `{host_str}`"))?;

    let signer = load_optional_ed25519_signer(args.signing_key_file.as_deref())?;
    let writer_handle = SqliteWriterHandle::spawn_file(&cfg.db_path, signer)
        .with_context(|| format!("failed to open writable ledger `{}`", cfg.db_path))?;
    let reader_pool = Arc::new(
        SqliteReaderPool::open(&cfg.db_path, SqliteReadMode::LiveWal, 4)
            .with_context(|| format!("failed to open read-only WAL pool `{}`", cfg.db_path))?,
    );
    let clock: Arc<dyn Clock> = Arc::new(SystemUtcClock);

    let cfg_arc = Arc::new(cfg);
    let shared_cfg = SharedNodeConfig::from_arc(Arc::clone(&cfg_arc));
    register_configured_sources(&cfg_arc, &writer_handle, &*clock)
        .context("failed to register configured sources")?;

    let mut cfg_sync_task: Option<tokio::task::JoinHandle<()>> = None;
    let (supervisor_opt, cloud_provider): (
        Option<ctds_connectors::SupervisorHandle>,
        Option<Arc<dyn CloudSyncStatusProvider>>,
    ) = if args.serve_only {
        let tracker = Arc::new(CloudSyncTracker::from_store(&cfg_arc, &*reader_pool));
        (None, Some(tracker))
    } else {
        let reloader = Arc::new(FileConfigReloader::new(
            config_path.to_path_buf(),
            db_override.map(Path::to_path_buf),
            is_sandbox_mode(),
        ));
        #[cfg(feature = "eight-sleep")]
        let bed_persister: Option<
            Arc<dyn ctds_connectors::eight_sleep::live::BedAuthStatePersister>,
        > = Some(Arc::new(FileBedAuthPersister::new(
            config_path.to_path_buf(),
            is_sandbox_mode(),
        )));

        let sup = spawn_supervisor(SupervisorDeps {
            initial_config: Arc::clone(&cfg_arc),
            reader: Arc::clone(&reader_pool) as Arc<dyn ctds_core::ReadOnlyStore>,
            writer: Arc::new(writer_handle.clone()),
            clock: Arc::clone(&clock),
            reloader,
            #[cfg(feature = "eight-sleep")]
            bed_persister,
            sandbox_mode: is_sandbox_mode(),
            tick_interval: Duration::from_secs(1),
        })
        .context("failed to spawn background multi-source supervisor")?;
        let tracker = sup.cloud_tracker();
        let mut cfg_rx = sup.config_updates();
        let shared_for_task = shared_cfg.clone();
        cfg_sync_task = Some(tokio::spawn(async move {
            while cfg_rx.changed().await.is_ok() {
                let next = Arc::clone(&cfg_rx.borrow_and_update());
                shared_for_task.replace(next);
            }
        }));
        (Some(sup), Some(tracker))
    };

    let policy = build_http_access_policy(bind_ip, cfg_arc.listen_port, allow_lan)?;
    let assets = match &args.static_dir {
        Some(dir) => StaticAssetSource::OverrideDir(dir.clone()),
        None => StaticAssetSource::Embedded,
    };
    let room_id = cfg_arc.room_id.clone();
    let mode_str = cfg_arc.source.mode.provenance().as_sql_str();
    let listen_port = cfg_arc.listen_port;

    let query_service = Arc::new(CoreQueryService::with_shared_config(
        Arc::clone(&reader_pool),
        shared_cfg,
        Arc::clone(&clock),
        cloud_provider,
    ));
    let http_state = HttpAppState {
        query: query_service,
        admin_writer: Arc::new(writer_handle.clone()),
        clock,
        room_id,
        access_policy: Arc::new(policy),
        assets,
    };

    let bind_addr = SocketAddr::new(bind_ip, listen_port);
    let http_srv = spawn_http_server(bind_addr, http_state)
        .await
        .context("failed to start northbound HTTP server")?;
    let actual_addr = http_srv.local_addr();
    let display_host = if actual_addr.ip().is_unspecified() {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        actual_addr.ip()
    };

    println!(
        "display: http://{display_host}:{}/ (四海极奢看板)  admin: /admin  mode={mode_str}",
        actual_addr.port()
    );
    if allow_lan || actual_addr.ip().is_unspecified() {
        println!(
            "lan: 局域网设备可通过本机 IP 只读访问 (例如 http://<本机IP>:{}/)",
            actual_addr.port()
        );
    }

    wait_for_shutdown_signal().await;

    http_srv.shutdown().await;
    if let Some(sup) = supervisor_opt {
        sup.shutdown().await;
    }
    if let Some(sync_jh) = cfg_sync_task {
        let _ = sync_jh.await;
    }
    drop(reader_pool);
    writer_handle.shutdown();
    println!("stopped");
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
