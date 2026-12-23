//! # `ctds-cli` (Tier 4 — Composition Root, CLI & Background Daemon Controller)
//!
//! Single-binary entrypoint (`ctds`) wiring `ctds-storage`, `ctds-connectors`, and `ctds-http`
//! over `ctds-core`, `ctds-governance`, `ctds-ledger`, and `ctds-types`.
//!
//! This binary crate is the **only** crate in the workspace permitted to depend on `anyhow`.

#![deny(unsafe_code)]

pub mod bind;
pub mod cli;
pub mod daemon;
pub mod diag;
pub mod runtime;
pub mod selftest;

use std::process::ExitCode;

use anyhow::{ensure, Result};
use clap::Parser;
use tracing_subscriber::EnvFilter;

use crate::cli::{Cli, Commands};
use crate::runtime::{resolve_config_path, run_serve_foreground};

/// Architectural DAG tier of `ctds-cli`.
pub const DAG_TIER: u8 = 4;

/// Validates the 5-tier topological invariant across all workspace crates.
///
/// # Errors
/// Returns an error if any lower-tier crate violates the strict DAG ordering invariant.
pub fn validate_workspace_dag() -> Result<()> {
    ensure!(
        ctds_ledger::verify_dag_order(),
        "ctds-ledger DAG tier violation"
    );
    ensure!(
        ctds_governance::verify_dag_order(),
        "ctds-governance DAG tier violation"
    );
    ensure!(
        ctds_core::verify_dag_order(),
        "ctds-core DAG tier violation"
    );
    ensure!(
        ctds_storage::verify_dag_order(),
        "ctds-storage DAG tier violation"
    );
    ensure!(
        ctds_connectors::verify_dag_order(),
        "ctds-connectors DAG tier violation"
    );
    ensure!(
        ctds_http::verify_dag_order(),
        "ctds-http DAG tier violation"
    );
    ensure!(
        DAG_TIER > ctds_storage::DAG_TIER
            && DAG_TIER > ctds_connectors::DAG_TIER
            && DAG_TIER > ctds_http::DAG_TIER,
        "ctds-cli must remain at Tier 4 above all Tier 3 adapters"
    );
    Ok(())
}

fn init_tracing(verbose: bool) {
    use std::io::IsTerminal;
    let default_level = if verbose { "debug" } else { "info" };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_level));
    let is_tty = std::io::stderr().is_terminal();
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_ansi(is_tty)
        .with_writer(std::io::stderr)
        .try_init();
}

async fn dispatch(cli: Cli) -> Result<i32> {
    let config_path = resolve_config_path(cli.config.as_deref());
    let db_override = cli.db_path.as_deref();

    match &cli.command {
        Commands::Serve(args) => {
            run_serve_foreground(&config_path, db_override, args).await?;
            Ok(0)
        }
        Commands::Collect(args) => bind::cmd_collect(&config_path, db_override, args).await,
        Commands::InitConfig => bind::cmd_init_config(&config_path),
        Commands::MigrateConfig => bind::cmd_migrate_config(&config_path),
        Commands::AutoBind => bind::cmd_auto_bind(&config_path, db_override).await,
        Commands::BindMqtt(args) => bind::cmd_bind_mqtt(&config_path, args),
        Commands::BindCloud(args) => bind::cmd_bind_cloud(&config_path, args).await,
        Commands::SyncCloudHistory(args) => {
            bind::cmd_sync_cloud_history(&config_path, db_override, args).await
        }
        Commands::BindEightSleep(args) => {
            bind::cmd_bind_eight_sleep(&config_path, db_override, args).await
        }
        Commands::Status => bind::cmd_status(&config_path, db_override),
        Commands::Service(args) => daemon::cmd_service(&config_path, db_override, args).await,
        Commands::VerifyLedger(args) => {
            selftest::cmd_verify_ledger(&config_path, db_override, args)
        }
        Commands::SelfTest => selftest::cmd_self_test(&config_path, db_override).await,
        Commands::Diag(args) => diag::cmd_diag(&config_path, db_override, args).await,
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    init_tracing(cli.verbose);

    if let Err(err) = validate_workspace_dag() {
        eprintln!("FATAL_DAG_ERROR: {err:#}");
        return ExitCode::from(70);
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("FATAL_RUNTIME_ERROR: {err}");
            return ExitCode::from(71);
        }
    };

    match rt.block_on(dispatch(cli)) {
        Ok(code) => ExitCode::from(u8::try_from(code.clamp(0, 255)).unwrap_or(1)),
        Err(err) => {
            eprintln!("ERROR: {err:#}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use anyhow::Result;
    use clap::Parser;
    use ctds_connectors::ConfigReloader;

    use super::{
        bind,
        cli::{
            BedModeArg, BindEightSleepArgs, BindMqttArgs, Cli, CollectArgs, Commands, MqttModeArg,
            VerifyLedgerArgs,
        },
        runtime::FileConfigReloader,
        selftest, validate_workspace_dag, DAG_TIER,
    };

    #[test]
    fn full_workspace_dag_topology_is_valid() {
        assert_eq!(DAG_TIER, 4);
        assert!(validate_workspace_dag().is_ok());
    }

    #[test]
    fn cli_arg_parser_supports_all_commands_and_legacy_aliases() -> Result<()> {
        let c1 = Cli::try_parse_from(["ctds", "--config", "/tmp/c.json", "run", "--lan"])?;
        assert!(matches!(c1.command, Commands::Serve(ref s) if s.lan));

        let c2 = Cli::try_parse_from(["ctds", "collect-once", "--wait-seconds", "5"])?;
        assert!(matches!(c2.command, Commands::Collect(ref a) if a.wait_seconds == Some(5)));

        let c3 = Cli::try_parse_from(["ctds", "bind-airgradient-cloud", "--check"])?;
        assert!(matches!(c3.command, Commands::BindCloud(ref a) if a.check));

        let c4 = Cli::try_parse_from(["ctds", "service", "status"])?;
        assert!(matches!(c4.command, Commands::Service(_)));

        let c5 = Cli::try_parse_from(["ctds", "verify-ledger"])?;
        assert!(matches!(c5.command, Commands::VerifyLedger(_)));
        Ok(())
    }

    #[tokio::test]
    async fn cli_end_to_end_init_migrate_collect_verify_ledger_status_and_selftest() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("config.json");
        let db_path = dir.path().join("ctds_e2e.sqlite3");

        // 1. init-config creates born-0600 template and never overwrites on repeat
        assert_eq!(bind::cmd_init_config(&cfg_path)?, 0);
        let mode = fs::symlink_metadata(&cfg_path)?.permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert_eq!(bind::cmd_init_config(&cfg_path)?, 0);

        // 2. migrate-config preserves 0600
        assert_eq!(bind::cmd_migrate_config(&cfg_path)?, 0);

        // 3. bind-eight-sleep --mode synthetic bumps binding_revision and writes non-biometric bed rows
        let es_args = BindEightSleepArgs {
            check: false,
            mode: BedModeArg::Synthetic,
            tz: Some("Asia/Shanghai".to_owned()),
            email: None,
            password_stdin: false,
            client_id: None,
            client_secret_stdin: false,
            base_url: None,
            auth_url: None,
        };
        assert_eq!(
            bind::cmd_bind_eight_sleep(&cfg_path, Some(&db_path), &es_args).await?,
            0
        );

        // 4. collect --once ingests synthetic AirGradient + Bed observations
        let col_args = CollectArgs {
            once: true,
            wait_seconds: None,
        };
        assert_eq!(
            bind::cmd_collect(&cfg_path, Some(&db_path), &col_args).await?,
            0
        );

        // 5. verify-ledger proves hash-chained evidence_chain integrity over immutable snapshot
        let ver_args = VerifyLedgerArgs {
            verifying_key_hex: None,
        };
        assert_eq!(
            selftest::cmd_verify_ledger(&cfg_path, Some(&db_path), &ver_args)?,
            0
        );

        // 6. status reads table counts without mutating DB
        assert_eq!(bind::cmd_status(&cfg_path, Some(&db_path))?, 0);

        // 7. self-test runs full-stack Ed25519 + HTTP sandbox and proves real DB SHA-256 invariance
        assert_eq!(selftest::cmd_self_test(&cfg_path, Some(&db_path)).await?, 0);
        Ok(())
    }

    #[test]
    fn cli_bind_mqtt_and_file_config_reloader_detect_revision_updates() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg_path = dir.path().join("config.json");
        assert_eq!(bind::cmd_init_config(&cfg_path)?, 0);

        let reloader = FileConfigReloader::new(cfg_path.clone(), None, true);
        assert!(reloader.reload_if_changed()?.is_none());

        let mqtt_args = BindMqttArgs {
            mqtt_mode: MqttModeArg::Listen,
            listen_host: "127.0.0.1".to_owned(),
            listen_port: 11883,
            broker_url: None,
            sensor_id: Some("84fce6123456".to_owned()),
            username: None,
            password_stdin: false,
        };
        assert_eq!(bind::cmd_bind_mqtt(&cfg_path, &mqtt_args)?, 0);

        let reloaded = reloader.reload_if_changed()?;
        assert_eq!(reloaded.map(|c| c.source.binding_revision.get()), Some(2));
        assert!(reloader.reload_if_changed()?.is_none());

        // Red Team RT-05b: transient malformed JSON must NOT poison `last_sha256`,
        // and same-second equal-byte-length edits (`11883` -> `11884`) MUST be detected via SHA-256!
        fs::write(&cfg_path, b"{broken-json")?;
        assert!(reloader.reload_if_changed().is_err());
        assert!(bind::cmd_bind_mqtt(&cfg_path, &mqtt_args).is_err());
        fs::remove_file(&cfg_path)?;
        assert_eq!(bind::cmd_init_config(&cfg_path)?, 0);
        let mut mqtt_args_same_len = mqtt_args;
        mqtt_args_same_len.listen_port = 11884;
        assert_eq!(bind::cmd_bind_mqtt(&cfg_path, &mqtt_args_same_len)?, 0);
        let recovered = reloader.reload_if_changed()?;
        assert_eq!(recovered.map(|c| c.source.mqtt_listen_port), Some(11884));

        // Red Team RT-07b: relative `db_path` anchors to workspace root when `--config` is `<root>/var/ctds-c01/config.json`
        let anchored = super::runtime::anchor_relative_db_path(
            std::path::Path::new("/opt/starmap/var/ctds-c01/config.json"),
            "var/ctds-c01/ctds_c01.sqlite3",
        );
        assert_eq!(anchored, "/opt/starmap/var/ctds-c01/ctds_c01.sqlite3");
        Ok(())
    }
}
