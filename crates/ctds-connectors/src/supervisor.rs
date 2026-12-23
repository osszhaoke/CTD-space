//! Multi-source fault-isolated async `tokio` supervisor (`SupervisorHandle`) and single-round runner.
//!
//! Replaces `collector.py` with three completely isolated state-machine loops:
//! 1. **Primary AirGradient Loop** (`Http`, `Mqtt` `Listen`/`Subscribe`, or `Synthetic`);
//! 2. **AirGradient Cloud Backfill Loop** (independent backoff; wakes on `>=270s` local MQTT gaps);
//! 3. **Bed Microenvironment Loop** (`Ready` placeholder, `Synthetic`, or feature-gated `Live`).
//!
//! A failure, rate limit (`429`), or credential pause (`AuthPaused`) on Cloud or Bed Microenvironment
//! **never** blocks, delays, or pauses primary AirGradient room sensing, and incrementing
//! `binding_revision` in `config.json` hot-resumes an `AuthPaused` source via [`ConfigReloader`].

use std::sync::Arc;
use std::time::Duration;

use ctds_core::{
    BedConnectorMode, Clock, CoreError, LedgerWriter, MqttReceiveMode, NodeConfig, ReadOnlyStore,
    SourceOperatingMode, SouthboundProtocol,
};
use ctds_governance::{
    classify_http_status, is_poll_due, lifecycle_db_status, step_source_lifecycle, BackoffPolicy,
    ClassifyFailure, FailureAction, SourceEvent, SourceLifecycleState,
};
use ctds_types::{SourceDbStatus, SourceRegistration};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use crate::ag_cloud::{
    sync_cloud_backfill_once, AirGradientCloudClient, CloudSyncTracker, GAP_HEAL_THRESHOLD_SECS,
};
use crate::ag_http::poll_ag_local_http_once;
use crate::eight_sleep::ingest_synthetic_bed_once;
use crate::error::ConnectorError;
use crate::mqtt_codec::{
    record_mqtt_attempt, MqttDeduplicator, MqttOutcomeNotice, MQTT_AUTH_REJECTED,
    MQTT_DISCONNECTED, MQTT_DUPLICATE, MQTT_OK,
};
use crate::mqtt_listener::{start_mqtt_readonly_listener, MqttListenerOptions};
use crate::mqtt_subscriber::{start_mqtt_readonly_subscriber, MqttSubscriberOptions};
use crate::synthetic::{ingest_synthetic_ag_once, SyntheticCase};
use crate::tls::{build_external_https_client, build_lan_readonly_http_client};

/// Injectable hot-reload port allowing the supervisor to detect `binding_revision` increments in
/// `config.json` without `ctds-connectors` depending on `ctds-storage::config_fs`.
pub trait ConfigReloader: Send + Sync {
    /// Returns `Ok(Some(new_cfg))` when `config.json` changed on disk, or `Ok(None)` if unchanged.
    ///
    /// # Errors
    /// Returns [`CoreError`] if the modified config file failed parsing/validation.
    fn reload_if_changed(&self) -> Result<Option<NodeConfig>, CoreError>;
}

/// No-op [`ConfigReloader`] for static in-memory configurations.
#[derive(Debug, Default)]
pub struct StaticConfigReloader;

impl ConfigReloader for StaticConfigReloader {
    fn reload_if_changed(&self) -> Result<Option<NodeConfig>, CoreError> {
        Ok(None)
    }
}

/// Summary outcome returned by [`run_single_collection_round`] (`ctds collect --once`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleRoundSummary {
    /// Primary AirGradient outcome code (`"OK"`, `"MQTT_OK"`, `"NO_CONNECTION"`, etc.).
    pub primary_outcome: String,
    /// Optional bed microenvironment outcome (`None` when in `READY` mode).
    pub bed_outcome: Option<String>,
}

/// Registers initial `source_registration` rows for both the primary AirGradient source and the
/// bed microenvironment descriptor (`collector.register` parity).
///
/// # Errors
/// Returns [`ConnectorError`] if `LedgerWriter` persistence fails.
pub fn register_configured_sources(
    cfg: &NodeConfig,
    writer: &dyn LedgerWriter,
    clock: &dyn Clock,
) -> Result<(), ConnectorError> {
    let now = clock.now_utc();
    let ag_class = match cfg.source.protocol {
        SouthboundProtocol::Http => "ONE-9PSL",
        SouthboundProtocol::Mqtt => "ONE-MQTT",
    };
    writer.upsert_source(SourceRegistration {
        source_id: cfg.source.source_id.clone(),
        provider: "airgradient".to_owned(),
        device_class: ag_class.to_owned(),
        room_id: cfg.room_id.clone(),
        binding_revision: cfg.source.binding_revision,
        configuration_version: "ctds.c01.config/0.2.0".to_owned(),
        status: SourceDbStatus::Active,
        capability_version: "ctds.c01.catalog/0.2.0".to_owned(),
        updated_at: now,
    })?;

    let bed_status = match cfg.bed_microenv.mode {
        BedConnectorMode::Ready => SourceDbStatus::ReadyNotConnected,
        BedConnectorMode::Synthetic => SourceDbStatus::Active,
        BedConnectorMode::Live => {
            if cfg!(feature = "eight-sleep") {
                SourceDbStatus::Active
            } else {
                SourceDbStatus::ReadyNotConnected
            }
        }
    };
    writer.upsert_source(SourceRegistration {
        source_id: cfg.bed_microenv.source_id.clone(),
        provider: "eight_sleep".to_owned(),
        device_class: "Pod 6".to_owned(),
        room_id: cfg.room_id.clone(),
        binding_revision: cfg.bed_microenv.binding_revision,
        configuration_version: "ctds.c01.config/0.2.0".to_owned(),
        status: bed_status,
        capability_version: "ctds.c01.eight-sleep.microenv/0.2.0".to_owned(),
        updated_at: now,
    })?;
    Ok(())
}

/// Executes one bounded collection round (`ctds collect --once` CLI support).
///
/// # Errors
/// Returns [`ConnectorError`] on unrecoverable client setup or ledger failure.
pub async fn run_single_collection_round(
    cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    sandbox_mode: bool,
) -> Result<SingleRoundSummary, ConnectorError> {
    register_configured_sources(&cfg, &*writer, &*clock)?;

    let primary_outcome = match cfg.source.mode {
        SourceOperatingMode::Synthetic => {
            ingest_synthetic_ag_once(&cfg, &*writer, &*clock, SyntheticCase::Observed)?;
            "OK".to_owned()
        }
        SourceOperatingMode::Live => match cfg.source.protocol {
            SouthboundProtocol::Http => {
                let client =
                    build_lan_readonly_http_client(Duration::from_secs(u64::from(cfg.timeout_s)))?;
                let mut last_code = "NO_CONNECTION";
                let attempts = usize::from(cfg.retries) + 1;
                for i in 0..attempts {
                    let res = poll_ag_local_http_once(&client, &cfg, &*writer, &*clock).await?;
                    last_code = res.outcome;
                    if res.outcome == "OK" || res.outcome == "AUTH_REJECTED" {
                        break;
                    }
                    if i + 1 < attempts {
                        sleep(Duration::from_millis(250)).await;
                    }
                }
                last_code.to_owned()
            }
            SouthboundProtocol::Mqtt => {
                run_bounded_single_mqtt_wait(
                    Arc::clone(&cfg),
                    Arc::clone(&writer),
                    Arc::clone(&clock),
                )
                .await?
            }
        },
    };

    let bed_outcome = run_single_bed_round(&cfg, &*writer, &*clock, 0, sandbox_mode).await?;

    Ok(SingleRoundSummary {
        primary_outcome,
        bed_outcome,
    })
}

async fn run_bounded_single_mqtt_wait(
    cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
) -> Result<String, ConnectorError> {
    let dedup = Arc::new(MqttDeduplicator::new(
        cfg.source.mqtt_dedup_window_s.get(),
        120.0,
        256,
    ));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let wait_dur = Duration::from_secs(u64::from(cfg.timeout_s));

    match cfg.source.mqtt_mode {
        MqttReceiveMode::Listen => {
            let listener = start_mqtt_readonly_listener(
                Arc::clone(&cfg),
                Arc::clone(&writer),
                Arc::clone(&clock),
                dedup,
                cancel,
                MqttListenerOptions {
                    outcome_tx: Some(tx),
                    ..MqttListenerOptions::default()
                },
            )
            .await?;
            let got = timeout(wait_dur, rx.recv()).await.ok().flatten();
            listener.stop().await;
            match got {
                Some(notice) => Ok(notice.outcome.to_owned()),
                None => {
                    let now = clock.now_utc();
                    record_mqtt_attempt(
                        &*writer,
                        &cfg,
                        MQTT_DISCONNECTED,
                        now,
                        None,
                        None,
                        cfg.source.mode.provenance(),
                    )?;
                    Ok(MQTT_DISCONNECTED.to_owned())
                }
            }
        }
        MqttReceiveMode::Subscribe => {
            let sub = start_mqtt_readonly_subscriber(
                Arc::clone(&cfg),
                Arc::clone(&writer),
                Arc::clone(&clock),
                dedup,
                cancel,
                MqttSubscriberOptions {
                    outcome_tx: Some(tx),
                    ..MqttSubscriberOptions::default()
                },
            )?;
            let got = timeout(wait_dur, rx.recv()).await.ok().flatten();
            sub.stop().await;
            match got {
                Some(notice) => Ok(notice.outcome.to_owned()),
                None => Ok(MQTT_DISCONNECTED.to_owned()),
            }
        }
    }
}

async fn run_single_bed_round(
    cfg: &NodeConfig,
    writer: &dyn LedgerWriter,
    clock: &dyn Clock,
    step_idx: u32,
    sandbox_mode: bool,
) -> Result<Option<String>, ConnectorError> {
    match cfg.bed_microenv.mode {
        BedConnectorMode::Ready => Ok(None),
        BedConnectorMode::Synthetic => {
            ingest_synthetic_bed_once(cfg, writer, clock, step_idx)?;
            Ok(Some("OK".to_owned()))
        }
        BedConnectorMode::Live => {
            #[cfg(feature = "eight-sleep")]
            {
                let http = build_external_https_client(
                    Duration::from_secs(u64::from(cfg.timeout_s).max(10)),
                    sandbox_mode,
                )?;
                let client = crate::eight_sleep::live::BedMicroenvClient::from_config(
                    http,
                    &cfg.bed_microenv,
                    None,
                    None,
                    sandbox_mode,
                )?;
                let res = crate::eight_sleep::live::poll_bed_microenv_live_once(
                    &client, cfg, writer, clock,
                )
                .await?;
                Ok(Some(res.outcome.to_owned()))
            }
            #[cfg(not(feature = "eight-sleep"))]
            {
                let _ = sandbox_mode;
                tracing::warn!(
                    "eight_sleep.mode=LIVE configured, but binary was built without `eight-sleep` feature; keeping READY_NOT_CONNECTED"
                );
                Ok(None)
            }
        }
    }
}

/// Handle managing the background multi-source supervisor tasks.
pub struct SupervisorHandle {
    cancel: CancellationToken,
    cloud_tracker: Arc<CloudSyncTracker>,
    cfg_rx: watch::Receiver<Arc<NodeConfig>>,
    tasks: Vec<JoinHandle<()>>,
}

impl std::fmt::Debug for SupervisorHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SupervisorHandle")
            .field("task_count", &self.tasks.len())
            .finish_non_exhaustive()
    }
}

impl SupervisorHandle {
    /// Returns the shared [`CloudSyncTracker`] (injectable into `CoreQueryService` as `CloudSyncStatusProvider`).
    #[must_use]
    pub fn cloud_tracker(&self) -> Arc<CloudSyncTracker> {
        Arc::clone(&self.cloud_tracker)
    }

    /// Subscribes to validated hot-reloaded [`NodeConfig`] revisions broadcast by the supervisor
    /// (used to keep northbound `SharedNodeConfig` query snapshots in sync without restart).
    #[must_use]
    pub fn config_updates(&self) -> watch::Receiver<Arc<NodeConfig>> {
        self.cfg_rx.clone()
    }

    /// Signals graceful shutdown across all supervised source loops and awaits completion.
    pub async fn shutdown(self) {
        self.cancel.cancel();
        for t in self.tasks {
            let _ = t.await;
        }
    }
}

/// Dependencies required to launch [`spawn_supervisor`].
pub struct SupervisorDeps {
    /// Initial validated node configuration.
    pub initial_config: Arc<NodeConfig>,
    /// Read-only ledger query port (used by cloud backfill cursor & local twin deduplication).
    pub reader: Arc<dyn ReadOnlyStore>,
    /// Append-only ledger writer port.
    pub writer: Arc<dyn LedgerWriter>,
    /// Injectable UTC clock.
    pub clock: Arc<dyn Clock>,
    /// Hot-reload configuration watcher (`StaticConfigReloader` if fixed).
    pub reloader: Arc<dyn ConfigReloader>,
    /// Optional live `eight-sleep` auth token persister.
    #[cfg(feature = "eight-sleep")]
    pub bed_persister: Option<Arc<dyn crate::eight_sleep::live::BedAuthStatePersister>>,
    /// Sandbox test flag (allows loopback HTTP mock cloud/8slp endpoints in integration tests).
    pub sandbox_mode: bool,
    /// Rapid loop tick interval (default `1s` in production; e.g. `50ms` in tests).
    pub tick_interval: Duration,
}

/// Registers configured sources and spawns isolated background tasks for primary AirGradient,
/// AirGradient Cloud backfill, and Bed Microenvironment collection.
///
/// # Errors
/// Returns [`ConnectorError`] if initial source registration fails.
pub fn spawn_supervisor(deps: SupervisorDeps) -> Result<SupervisorHandle, ConnectorError> {
    register_configured_sources(&deps.initial_config, &*deps.writer, &*deps.clock)?;

    let cancel = CancellationToken::new();
    let cloud_tracker = Arc::new(CloudSyncTracker::from_store(
        &deps.initial_config,
        &*deps.reader,
    ));
    let (cfg_tx, cfg_rx) = watch::channel(Arc::clone(&deps.initial_config));
    let mut tasks = Vec::with_capacity(4);

    // 0. Centralized Config Hot-Reload Broadcaster (prevents competing reloaders from stealing mtime diffs)
    tasks.push(tokio::spawn(run_config_watcher_loop(
        Arc::clone(&deps.reloader),
        cfg_tx,
        cancel.child_token(),
        deps.tick_interval,
    )));

    // 1. Primary AirGradient Task
    tasks.push(tokio::spawn(run_primary_ag_loop(
        Arc::clone(&deps.initial_config),
        Arc::clone(&deps.writer),
        Arc::clone(&deps.clock),
        cfg_rx.clone(),
        Arc::clone(&cloud_tracker),
        cancel.child_token(),
        deps.tick_interval,
    )));

    // 2. AirGradient Cloud Backfill Task (fault-isolated; always supervised so `bind-cloud` /
    //    `enabled` toggles and credential rebinds hot-apply without a daemon restart)
    tasks.push(tokio::spawn(run_cloud_backfill_loop(
        Arc::clone(&deps.initial_config),
        Arc::clone(&deps.reader),
        Arc::clone(&deps.writer),
        Arc::clone(&deps.clock),
        Arc::clone(&cloud_tracker),
        cfg_rx.clone(),
        cancel.child_token(),
        deps.sandbox_mode,
    )));

    // 3. Bed Microenvironment Task (fault-isolated!)
    #[cfg(feature = "eight-sleep")]
    let bed_persister = deps.bed_persister.clone();
    #[cfg(not(feature = "eight-sleep"))]
    let bed_persister: Option<()> = None;

    tasks.push(tokio::spawn(run_bed_microenv_loop(
        Arc::clone(&deps.initial_config),
        Arc::clone(&deps.writer),
        Arc::clone(&deps.clock),
        cfg_rx.clone(),
        bed_persister,
        cancel.child_token(),
        deps.sandbox_mode,
        deps.tick_interval,
    )));

    Ok(SupervisorHandle {
        cancel,
        cloud_tracker,
        cfg_rx,
        tasks,
    })
}

async fn run_config_watcher_loop(
    reloader: Arc<dyn ConfigReloader>,
    cfg_tx: watch::Sender<Arc<NodeConfig>>,
    cancel: CancellationToken,
    tick_interval: Duration,
) {
    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            () = sleep(tick_interval) => {
                if let Ok(Some(new_cfg)) = reloader.reload_if_changed() {
                    let _ = cfg_tx.send(Arc::new(new_cfg));
                }
            }
        }
    }
}

fn opt_secret_changed(
    old_sec: Option<&ctds_types::SecretString>,
    new_sec: Option<&ctds_types::SecretString>,
) -> bool {
    match (old_sec, new_sec) {
        (None, None) => false,
        (Some(_), None) | (None, Some(_)) => true,
        (Some(a), Some(b)) => {
            !ctds_governance::verify_constant_time_secret(a, b.expose_secret().as_bytes())
        }
    }
}

fn mqtt_binding_changed(old_cfg: &NodeConfig, new_cfg: &NodeConfig) -> bool {
    old_cfg.source.binding_revision != new_cfg.source.binding_revision
        || old_cfg.source.source_id != new_cfg.source.source_id
        || old_cfg.room_id != new_cfg.room_id
        || old_cfg.source.mqtt_mode != new_cfg.source.mqtt_mode
        || old_cfg.source.mqtt_listen_host != new_cfg.source.mqtt_listen_host
        || old_cfg.source.mqtt_listen_port != new_cfg.source.mqtt_listen_port
        || old_cfg.source.mqtt_broker_url != new_cfg.source.mqtt_broker_url
        || old_cfg.source.mqtt_expected_sensor_id != new_cfg.source.mqtt_expected_sensor_id
        || old_cfg.source.mqtt_username != new_cfg.source.mqtt_username
        || opt_secret_changed(
            old_cfg.source.mqtt_password.as_ref(),
            new_cfg.source.mqtt_password.as_ref(),
        )
}

#[cfg(feature = "eight-sleep")]
fn bed_client_config_changed(old_cfg: &NodeConfig, new_cfg: &NodeConfig) -> bool {
    old_cfg.bed_microenv.binding_revision != new_cfg.bed_microenv.binding_revision
        || old_cfg.bed_microenv.mode != new_cfg.bed_microenv.mode
        || old_cfg.bed_microenv.source_id != new_cfg.bed_microenv.source_id
        || old_cfg.bed_microenv.base_url != new_cfg.bed_microenv.base_url
        || old_cfg.bed_microenv.auth_url != new_cfg.bed_microenv.auth_url
        || old_cfg.bed_microenv.timezone != new_cfg.bed_microenv.timezone
        || old_cfg.timeout_s != new_cfg.timeout_s
        || opt_secret_changed(
            old_cfg.bed_microenv.email.as_ref(),
            new_cfg.bed_microenv.email.as_ref(),
        )
        || opt_secret_changed(
            old_cfg.bed_microenv.password.as_ref(),
            new_cfg.bed_microenv.password.as_ref(),
        )
        || opt_secret_changed(
            old_cfg.bed_microenv.client_id.as_ref(),
            new_cfg.bed_microenv.client_id.as_ref(),
        )
        || opt_secret_changed(
            old_cfg.bed_microenv.client_secret.as_ref(),
            new_cfg.bed_microenv.client_secret.as_ref(),
        )
        || opt_secret_changed(
            old_cfg.bed_microenv.bearer_token.as_ref(),
            new_cfg.bed_microenv.bearer_token.as_ref(),
        )
        || opt_secret_changed(
            old_cfg.bed_microenv.refresh_token.as_ref(),
            new_cfg.bed_microenv.refresh_token.as_ref(),
        )
}

async fn run_primary_ag_loop(
    mut cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    mut cfg_rx: watch::Receiver<Arc<NodeConfig>>,
    cloud_tracker: Arc<CloudSyncTracker>,
    cancel: CancellationToken,
    tick_interval: Duration,
) {
    let mut state = step_source_lifecycle(
        SourceLifecycleState::Unregistered,
        SourceEvent::RegisteredActive {
            revision: cfg.source.binding_revision,
        },
        BackoffPolicy::standard(u64::from(cfg.poll_interval_s), u64::from(cfg.max_backoff_s)),
    );

    while !cancel.is_cancelled() {
        if cfg.source.mode == SourceOperatingMode::Live
            && cfg.source.protocol == SouthboundProtocol::Mqtt
        {
            run_supervised_mqtt_session(
                &mut cfg,
                &writer,
                &clock,
                &mut cfg_rx,
                &cloud_tracker,
                &cancel,
            )
            .await;
            let policy = BackoffPolicy::standard(
                u64::from(cfg.poll_interval_s),
                u64::from(cfg.max_backoff_s),
            );
            state = step_source_lifecycle(
                state,
                SourceEvent::ConfigRebound {
                    new_revision: cfg.source.binding_revision,
                    active_mode: true,
                },
                policy,
            );
            continue;
        }

        let Ok(http_client) =
            build_lan_readonly_http_client(Duration::from_secs(u64::from(cfg.timeout_s)))
        else {
            return;
        };

        loop {
            if cancel.is_cancelled() {
                return;
            }
            let policy = BackoffPolicy::standard(
                u64::from(cfg.poll_interval_s),
                u64::from(cfg.max_backoff_s),
            );
            if cfg_rx.has_changed().unwrap_or(false) {
                let new_cfg = Arc::clone(&cfg_rx.borrow_and_update());
                if new_cfg.room_id != cfg.room_id
                    || new_cfg.room_name_zh != cfg.room_name_zh
                    || new_cfg.source.source_id != cfg.source.source_id
                {
                    let _ = register_configured_sources(&new_cfg, &*writer, &*clock);
                }
                let next_policy = BackoffPolicy::standard(
                    u64::from(new_cfg.poll_interval_s),
                    u64::from(new_cfg.max_backoff_s),
                );
                let new_rev = new_cfg.source.binding_revision;
                let prev_status = lifecycle_db_status(&state);
                state = step_source_lifecycle(
                    state,
                    SourceEvent::ConfigRebound {
                        new_revision: new_rev,
                        active_mode: true,
                    },
                    next_policy,
                );
                let next_status = lifecycle_db_status(&state);
                if prev_status != next_status {
                    if let Some(st) = next_status {
                        let _ = writer.set_source_status(
                            &new_cfg.source.source_id,
                            st,
                            clock.now_utc(),
                        );
                    }
                }
                let switched_to_mqtt = new_cfg.source.mode == SourceOperatingMode::Live
                    && new_cfg.source.protocol == SouthboundProtocol::Mqtt;
                let timeout_changed = new_cfg.timeout_s != cfg.timeout_s;
                cfg = new_cfg;
                if switched_to_mqtt || timeout_changed {
                    break;
                }
            }

            let now = clock.now_utc();
            if is_poll_due(&state, now) {
                let evt = match cfg.source.mode {
                    SourceOperatingMode::Synthetic => {
                        match ingest_synthetic_ag_once(
                            &cfg,
                            &*writer,
                            &*clock,
                            SyntheticCase::Observed,
                        ) {
                            Ok(_) => SourceEvent::IngestSucceeded {
                                at: clock.now_utc(),
                            },
                            Err(_) => SourceEvent::IngestFailed {
                                at: clock.now_utc(),
                                action: FailureAction::TransientBackoff,
                            },
                        }
                    }
                    SourceOperatingMode::Live => {
                        match poll_ag_local_http_once(&http_client, &cfg, &*writer, &*clock).await {
                            Ok(res) if res.outcome == "OK" => SourceEvent::IngestSucceeded {
                                at: clock.now_utc(),
                            },
                            Ok(res) => {
                                let action = match res.http_status {
                                    Some(code) => classify_http_status(code, false, false, None),
                                    None => FailureAction::TransientBackoff,
                                };
                                SourceEvent::IngestFailed {
                                    at: clock.now_utc(),
                                    action,
                                }
                            }
                            Err(e) => SourceEvent::IngestFailed {
                                at: clock.now_utc(),
                                action: e.failure_action(),
                            },
                        }
                    }
                };
                state = step_source_lifecycle(state, evt, policy);
            }

            tokio::select! {
                () = cancel.cancelled() => return,
                () = sleep(tick_interval) => {}
            }
        }
    }
}

async fn run_supervised_mqtt_session(
    cfg: &mut Arc<NodeConfig>,
    writer: &Arc<dyn LedgerWriter>,
    clock: &Arc<dyn Clock>,
    cfg_rx: &mut watch::Receiver<Arc<NodeConfig>>,
    cloud_tracker: &Arc<CloudSyncTracker>,
    cancel: &CancellationToken,
) {
    let mut backoff_s = 2_u64;
    while !cancel.is_cancelled() {
        if cfg.source.mode != SourceOperatingMode::Live
            || cfg.source.protocol != SouthboundProtocol::Mqtt
        {
            return;
        }

        let dedup = Arc::new(MqttDeduplicator::new(
            cfg.source.mqtt_dedup_window_s.get(),
            120.0,
            256,
        ));
        let (tx, mut rx) = mpsc::unbounded_channel::<MqttOutcomeNotice>();
        let session_cancel = cancel.child_token();

        let started = match cfg.source.mqtt_mode {
            MqttReceiveMode::Listen => start_mqtt_readonly_listener(
                Arc::clone(cfg),
                Arc::clone(writer),
                Arc::clone(clock),
                dedup,
                session_cancel.clone(),
                MqttListenerOptions {
                    outcome_tx: Some(tx),
                    ..MqttListenerOptions::default()
                },
            )
            .await
            .map(|h| (Some(h), None)),
            MqttReceiveMode::Subscribe => start_mqtt_readonly_subscriber(
                Arc::clone(cfg),
                Arc::clone(writer),
                Arc::clone(clock),
                dedup,
                session_cancel.clone(),
                MqttSubscriberOptions {
                    outcome_tx: Some(tx),
                    ..MqttSubscriberOptions::default()
                },
            )
            .map(|h| (None, Some(h))),
        };

        let (listener_opt, sub_opt) = match started {
            Ok(pair) => {
                backoff_s = 2;
                pair
            }
            Err(e) => {
                tracing::warn!(error = %e, backoff_s, "MQTT receiver start failed; backing off");
                let now = clock.now_utc();
                let _ = record_mqtt_attempt(
                    &**writer,
                    cfg,
                    MQTT_DISCONNECTED,
                    now,
                    None,
                    None,
                    cfg.source.mode.provenance(),
                );
                tokio::select! {
                    () = cancel.cancelled() => break,
                    res = cfg_rx.changed() => {
                        if res.is_ok() {
                            *cfg = Arc::clone(&cfg_rx.borrow_and_update());
                            backoff_s = 2;
                        }
                        continue;
                    }
                    () = sleep(Duration::from_secs(backoff_s)) => {}
                }
                backoff_s = (backoff_s * 2).min(u64::from(cfg.max_backoff_s));
                continue;
            }
        };

        let inactivity_dur = Duration::from_secs(u64::from(cfg.source.mqtt_inactivity_s));
        let mut last_ok_ts: Option<ctds_types::UtcTimestamp> = None;
        let mut auth_paused = false;
        let mut exit_mqtt_mode = false;

        loop {
            if auth_paused {
                // Wait quietly while AuthPaused until operator increments binding_revision!
                tokio::select! {
                    () = cancel.cancelled() => break,
                    res = cfg_rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                        let new_cfg = Arc::clone(&cfg_rx.borrow_and_update());
                        let switched_out = new_cfg.source.mode != SourceOperatingMode::Live
                            || new_cfg.source.protocol != SouthboundProtocol::Mqtt;
                        if switched_out || new_cfg.source.binding_revision > cfg.source.binding_revision {
                            let _ = writer.set_source_status(
                                &new_cfg.source.source_id,
                                SourceDbStatus::Active,
                                clock.now_utc(),
                            );
                            *cfg = new_cfg;
                            exit_mqtt_mode = switched_out;
                            break; // Restart receiver (or exit to HTTP/Synthetic) with rebound credentials!
                        }
                    }
                }
                continue;
            }

            enum MqttWaitEvent {
                Cancelled,
                ConfigChanged,
                Outcome(Option<MqttOutcomeNotice>),
                InactivityTimeout,
            }

            let evt = tokio::select! {
                () = cancel.cancelled() => MqttWaitEvent::Cancelled,
                res = cfg_rx.changed() => {
                    if res.is_ok() {
                        MqttWaitEvent::ConfigChanged
                    } else {
                        MqttWaitEvent::Cancelled
                    }
                }
                res = timeout(inactivity_dur, rx.recv()) => match res {
                    Ok(opt) => MqttWaitEvent::Outcome(opt),
                    Err(_) => MqttWaitEvent::InactivityTimeout,
                },
            };

            match evt {
                MqttWaitEvent::Cancelled => break,
                MqttWaitEvent::ConfigChanged => {
                    let new_cfg = Arc::clone(&cfg_rx.borrow_and_update());
                    if new_cfg.room_id != cfg.room_id
                        || new_cfg.room_name_zh != cfg.room_name_zh
                        || new_cfg.source.source_id != cfg.source.source_id
                    {
                        let _ = register_configured_sources(&new_cfg, &**writer, &**clock);
                    }
                    let switched_out = new_cfg.source.mode != SourceOperatingMode::Live
                        || new_cfg.source.protocol != SouthboundProtocol::Mqtt;
                    let needs_rebind = switched_out || mqtt_binding_changed(cfg, &new_cfg);
                    *cfg = new_cfg;
                    if needs_rebind {
                        exit_mqtt_mode = switched_out;
                        session_cancel.cancel();
                        break;
                    }
                }
                MqttWaitEvent::Outcome(Some(notice)) => {
                    if matches!(notice.outcome, MQTT_OK | MQTT_DUPLICATE) {
                        if let Some(prev) = last_ok_ts {
                            if notice.at.signed_secs_since(prev) >= GAP_HEAL_THRESHOLD_SECS {
                                cloud_tracker.trigger_gap_check();
                            }
                        }
                        last_ok_ts = Some(notice.at);
                    } else if notice.outcome == MQTT_AUTH_REJECTED {
                        auth_paused = true;
                        session_cancel.cancel();
                    }
                }
                MqttWaitEvent::Outcome(None) => break,
                MqttWaitEvent::InactivityTimeout => {
                    // Inactivity timeout: record honest MQTT_DISCONNECTED attempt
                    let now = clock.now_utc();
                    let _ = record_mqtt_attempt(
                        &**writer,
                        cfg,
                        MQTT_DISCONNECTED,
                        now,
                        None,
                        None,
                        cfg.source.mode.provenance(),
                    );
                }
            }
        }

        if let Some(l) = listener_opt {
            l.stop().await;
        }
        if let Some(s) = sub_opt {
            s.stop().await;
        }
        if exit_mqtt_mode {
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_cloud_backfill_loop(
    mut cfg: Arc<NodeConfig>,
    reader: Arc<dyn ReadOnlyStore>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    tracker: Arc<CloudSyncTracker>,
    mut cfg_rx: watch::Receiver<Arc<NodeConfig>>,
    cancel: CancellationToken,
    sandbox_mode: bool,
) {
    let mut backoff_s = 30_u64;

    while !cancel.is_cancelled() {
        if cfg_rx.has_changed().unwrap_or(false) {
            cfg = Arc::clone(&cfg_rx.borrow_and_update());
        }

        let (true, Some(loc_id), Some(api_tok)) = (
            cfg.source.cloud_backfill.enabled,
            cfg.source.cloud_backfill.location_id,
            cfg.source.cloud_backfill.api_token.as_ref(),
        ) else {
            tracker.update_from_store(false, "DISABLED", None, &*reader);
            tokio::select! {
                () = cancel.cancelled() => break,
                res = cfg_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                    cfg = Arc::clone(&cfg_rx.borrow_and_update());
                    backoff_s = 30;
                }
            }
            continue;
        };

        let Ok(http) = build_external_https_client(
            Duration::from_secs(u64::from(cfg.timeout_s).saturating_mul(2).max(10)),
            sandbox_mode,
        ) else {
            return;
        };
        let Ok(client) = AirGradientCloudClient::new(
            http,
            cfg.source.cloud_backfill.api_base_url.clone(),
            loc_id,
            api_tok.clone(),
            sandbox_mode,
        ) else {
            return;
        };

        tracker.update_from_store(true, "SYNCING", None, &*reader);
        let res = sync_cloud_backfill_once(
            &*reader,
            &*writer,
            &cfg,
            &client,
            &*clock,
            &cancel,
            Duration::from_millis(150),
            None,
        )
        .await;

        let gap_interval =
            Duration::from_secs(u64::from(cfg.source.cloud_backfill.gap_check_interval_s));

        let wait_dur = match res {
            Ok(summary) => {
                backoff_s = 30;
                tracker.update_from_store(true, summary.state, None, &*reader);
                gap_interval
            }
            Err(ConnectorError::AuthRejected { .. }) => {
                tracker.update_from_store(
                    true,
                    "AUTH_PAUSED",
                    Some("CLOUD_AUTH_REJECTED".to_owned()),
                    &*reader,
                );
                let paused_rev = cfg.source.binding_revision;
                // Wait quietly while AUTH_PAUSED without affecting local MQTT/HTTP, and auto-resume
                // if operator runs `ctds bind-cloud` (incrementing `source.binding_revision`).
                loop {
                    tokio::select! {
                        () = cancel.cancelled() => return,
                        res = cfg_rx.changed() => {
                            if res.is_err() {
                                return;
                            }
                            let new_cfg = Arc::clone(&cfg_rx.borrow_and_update());
                            if !new_cfg.source.cloud_backfill.enabled
                                || new_cfg.source.binding_revision > paused_rev
                            {
                                cfg = new_cfg;
                                backoff_s = 30;
                                break;
                            }
                        }
                    }
                }
                continue;
            }
            Err(ConnectorError::RateLimited { retry_after }) => {
                let cool = retry_after
                    .unwrap_or(Duration::from_secs(900))
                    .max(Duration::from_secs(900));
                tracker.update_from_store(
                    true,
                    "RATE_LIMITED",
                    Some("CLOUD_RATE_LIMITED".to_owned()),
                    &*reader,
                );
                cool
            }
            Err(_) => {
                tracker.update_from_store(true, "ERROR", Some("CLOUD_ERROR".to_owned()), &*reader);
                let d = Duration::from_secs(backoff_s);
                backoff_s = (backoff_s * 2).min(u64::from(cfg.max_backoff_s).min(300));
                d
            }
        };

        tokio::select! {
            () = cancel.cancelled() => break,
            () = tracker.notified() => {}
            res = cfg_rx.changed() => {
                if res.is_ok() {
                    cfg = Arc::clone(&cfg_rx.borrow_and_update());
                }
            }
            () = sleep(wait_dur) => {}
        }
    }
}

#[cfg(feature = "eight-sleep")]
type OptBedPersister = Option<Arc<dyn crate::eight_sleep::live::BedAuthStatePersister>>;
#[cfg(not(feature = "eight-sleep"))]
type OptBedPersister = Option<()>;

#[allow(clippy::too_many_arguments)]
async fn run_bed_microenv_loop(
    mut cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    mut cfg_rx: watch::Receiver<Arc<NodeConfig>>,
    bed_persister: OptBedPersister,
    cancel: CancellationToken,
    sandbox_mode: bool,
    tick_interval: Duration,
) {
    let init_policy =
        BackoffPolicy::standard(u64::from(cfg.poll_interval_s), u64::from(cfg.max_backoff_s));
    let init_evt = match cfg.bed_microenv.mode {
        BedConnectorMode::Ready => SourceEvent::RegisteredReady {
            revision: cfg.bed_microenv.binding_revision,
        },
        BedConnectorMode::Synthetic => SourceEvent::RegisteredActive {
            revision: cfg.bed_microenv.binding_revision,
        },
        BedConnectorMode::Live => {
            if cfg!(feature = "eight-sleep") {
                SourceEvent::RegisteredActive {
                    revision: cfg.bed_microenv.binding_revision,
                }
            } else {
                SourceEvent::RegisteredReady {
                    revision: cfg.bed_microenv.binding_revision,
                }
            }
        }
    };
    let mut state =
        step_source_lifecycle(SourceLifecycleState::Unregistered, init_evt, init_policy);
    let mut step_idx: u32 = 0;

    #[cfg(feature = "eight-sleep")]
    let mut live_client = build_bed_live_client(&cfg, bed_persister.clone(), sandbox_mode);
    #[cfg(not(feature = "eight-sleep"))]
    let _ = (&bed_persister, sandbox_mode);

    loop {
        if cancel.is_cancelled() {
            break;
        }
        let mut policy =
            BackoffPolicy::standard(u64::from(cfg.poll_interval_s), u64::from(cfg.max_backoff_s));

        if cfg_rx.has_changed().unwrap_or(false) {
            let new_cfg = Arc::clone(&cfg_rx.borrow_and_update());
            if new_cfg.room_id != cfg.room_id
                || new_cfg.bed_microenv.source_id != cfg.bed_microenv.source_id
                || new_cfg.bed_microenv.timezone != cfg.bed_microenv.timezone
            {
                let _ = register_configured_sources(&new_cfg, &*writer, &*clock);
            }
            policy = BackoffPolicy::standard(
                u64::from(new_cfg.poll_interval_s),
                u64::from(new_cfg.max_backoff_s),
            );
            let active_mode = match new_cfg.bed_microenv.mode {
                BedConnectorMode::Ready => false,
                BedConnectorMode::Synthetic => true,
                BedConnectorMode::Live => cfg!(feature = "eight-sleep"),
            };
            let prev_status = lifecycle_db_status(&state);
            #[cfg(feature = "eight-sleep")]
            let rebuild_client = bed_client_config_changed(&cfg, &new_cfg);
            state = step_source_lifecycle(
                state,
                SourceEvent::ConfigRebound {
                    new_revision: new_cfg.bed_microenv.binding_revision,
                    active_mode,
                },
                policy,
            );
            let next_status = lifecycle_db_status(&state);
            if prev_status != next_status {
                if let Some(st) = next_status {
                    let _ = writer.set_source_status(
                        &new_cfg.bed_microenv.source_id,
                        st,
                        clock.now_utc(),
                    );
                }
            }
            cfg = new_cfg;
            #[cfg(feature = "eight-sleep")]
            if rebuild_client {
                live_client = build_bed_live_client(&cfg, bed_persister.clone(), sandbox_mode);
            }
        }

        let now = clock.now_utc();
        if is_poll_due(&state, now) {
            let evt = match cfg.bed_microenv.mode {
                BedConnectorMode::Ready => None,
                BedConnectorMode::Synthetic => {
                    step_idx = step_idx.wrapping_add(1);
                    match ingest_synthetic_bed_once(&cfg, &*writer, &*clock, step_idx) {
                        Ok(_) => Some(SourceEvent::IngestSucceeded {
                            at: clock.now_utc(),
                        }),
                        Err(_) => Some(SourceEvent::IngestFailed {
                            at: clock.now_utc(),
                            action: FailureAction::TransientBackoff,
                        }),
                    }
                }
                BedConnectorMode::Live => {
                    #[cfg(feature = "eight-sleep")]
                    {
                        if let Some(ref client) = live_client {
                            match crate::eight_sleep::live::poll_bed_microenv_live_once(
                                client, &cfg, &*writer, &*clock,
                            )
                            .await
                            {
                                Ok(res) if res.outcome == "OK" => {
                                    Some(SourceEvent::IngestSucceeded {
                                        at: clock.now_utc(),
                                    })
                                }
                                Ok(res) if res.outcome == "AUTH_REJECTED" => {
                                    Some(SourceEvent::IngestFailed {
                                        at: clock.now_utc(),
                                        action: FailureAction::PauseSourceAuth,
                                    })
                                }
                                Ok(res) if res.outcome == "RATE_LIMITED" => {
                                    Some(SourceEvent::IngestFailed {
                                        at: clock.now_utc(),
                                        action: FailureAction::RateLimitCooldown {
                                            retry_after: res.retry_after,
                                        },
                                    })
                                }
                                Ok(_) | Err(_) => Some(SourceEvent::IngestFailed {
                                    at: clock.now_utc(),
                                    action: FailureAction::TransientBackoff,
                                }),
                            }
                        } else {
                            Some(SourceEvent::IngestFailed {
                                at: clock.now_utc(),
                                action: FailureAction::TransientBackoff,
                            })
                        }
                    }
                    #[cfg(not(feature = "eight-sleep"))]
                    {
                        None
                    }
                }
            };
            if let Some(e) = evt {
                state = step_source_lifecycle(state, e, policy);
            }
        }

        tokio::select! {
            () = cancel.cancelled() => break,
            () = sleep(tick_interval) => {}
        }
    }
}

#[cfg(feature = "eight-sleep")]
fn build_bed_live_client(
    cfg: &NodeConfig,
    persister: OptBedPersister,
    sandbox_mode: bool,
) -> Option<crate::eight_sleep::live::BedMicroenvClient> {
    let http = build_external_https_client(
        Duration::from_secs(u64::from(cfg.timeout_s).max(10)),
        sandbox_mode,
    )
    .ok()?;
    crate::eight_sleep::live::BedMicroenvClient::from_config(
        http,
        &cfg.bed_microenv,
        None,
        persister,
        sandbox_mode,
    )
    .ok()
}
