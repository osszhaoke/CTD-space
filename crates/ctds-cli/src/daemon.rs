//! Detached background daemon controller (`ctds service {start,stop,restart,status}`),
//! replacing `delivery/scripts/service_control.py` with 100% safe Rust (`#![deny(unsafe_code)]`).

use std::fs::{self, DirBuilder, OpenOptions, Permissions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::{Context, Result};
use ctds_connectors::build_lan_readonly_http_client;
use ctds_storage::init_default_config_file;
use serde_json::{json, Value};
use tokio::time::sleep;

use crate::cli::{ServiceAction, ServiceArgs};
use crate::runtime::load_effective_config;

/// Executes `ctds service {start,stop,restart,status}`.
///
/// # Errors
/// Returns an error if config initialization, process spawning, or PID file I/O fails.
pub async fn cmd_service(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &ServiceArgs,
) -> Result<i32> {
    match args.action {
        ServiceAction::Start => service_start(config_path, db_override, args).await,
        ServiceAction::Stop => Ok(service_stop(config_path, db_override)),
        ServiceAction::Restart => {
            let _ = service_stop(config_path, db_override);
            service_start(config_path, db_override, args).await
        }
        ServiceAction::Status => service_status(config_path, db_override).await,
    }
}

fn daemon_paths(config_path: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let dir = config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("var/ctds-c01"))
        .to_path_buf();
    let pid_file = dir.join("daemon.pid");
    let log_file = dir.join("daemon.log");
    (dir, pid_file, log_file)
}

fn is_ctds_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let Ok(out) = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "command="])
        .output()
    else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let cmdline = String::from_utf8_lossy(&out.stdout);
    cmdline.contains("ctds") || cmdline.contains("room_display")
}

fn read_running_pid(pid_file: &Path) -> Option<u32> {
    let raw = fs::read_to_string(pid_file).ok()?;
    let pid: u32 = raw.trim().parse().ok()?;
    if is_ctds_pid_alive(pid) {
        Some(pid)
    } else {
        None
    }
}

fn find_listening_ctds_pids(port: u16) -> Vec<u32> {
    let self_pid = std::process::id();
    let tcp_arg = format!("tcp:{port}");
    let Ok(out) = Command::new("lsof")
        .args(["-nP", "-ti", &tcp_arg, "-sTCP:LISTEN"])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let mut pids = Vec::new();
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        if let Ok(pid) = line.trim().parse::<u32>() {
            if pid != 0 && pid != self_pid && !pids.contains(&pid) && is_ctds_pid_alive(pid) {
                pids.push(pid);
            }
        }
    }
    pids
}

async fn probe_local_json(port: u16, path: &str, timeout_dur: Duration) -> Option<Value> {
    let client = build_lan_readonly_http_client(timeout_dur).ok()?;
    let url = format!("http://127.0.0.1:{port}{path}");
    let host_hdr = format!("127.0.0.1:{port}");
    let resp = client
        .get(&url)
        .header(reqwest::header::HOST, host_hdr)
        .send()
        .await
        .ok()?;
    if resp.status().as_u16() != 200 {
        return None;
    }
    let bytes = resp.bytes().await.ok()?;
    serde_json::from_slice(&bytes).ok()
}

async fn service_start(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &ServiceArgs,
) -> Result<i32> {
    let (var_dir, pid_file, log_file) = daemon_paths(config_path);
    if !var_dir.exists() {
        let mut builder = DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(&var_dir)
            .with_context(|| format!("failed to create `{}`", var_dir.display()))?;
    }
    if !config_path.exists() {
        let _ = init_default_config_file(config_path, false)?;
    }

    let cfg = load_effective_config(config_path, db_override, false)?;
    let port = cfg.listen_port;
    let display_url = format!("http://127.0.0.1:{port}/");

    let running_pid = read_running_pid(&pid_file);
    let ready_doc = probe_local_json(port, "/readyz", Duration::from_millis(800)).await;
    let active_pid = running_pid.or_else(|| {
        if ready_doc
            .as_ref()
            .and_then(|d| d.get("ready"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            find_listening_ctds_pids(port).into_iter().next()
        } else {
            None
        }
    });
    if let (Some(pid), Some(ref rdoc)) = (active_pid, &ready_doc) {
        if rdoc.get("ready").and_then(Value::as_bool) == Some(true) {
            if running_pid.is_none() {
                let _ = write_pid_file_0600(&pid_file, pid);
            }
            println!("============================================================");
            println!("  StarMap (CTDS) 空间与微环境采集底座 (Rust Engine)");
            println!("============================================================");
            println!("  服务状态:   已在后台静默运行中 (PID: {pid})");
            println!("  大屏地址:   {display_url}");
            println!(
                "  就绪状态:   ready=true (source={})",
                rdoc.get("source_status")
                    .and_then(Value::as_str)
                    .unwrap_or("ACTIVE")
            );
            println!("============================================================");
            maybe_open_browser(&display_url, args.no_browser);
            return Ok(0);
        }
    }

    if pid_file.exists() {
        let _ = fs::remove_file(&pid_file);
    }
    for stale_pid in find_listening_ctds_pids(port) {
        terminate_ctds_pid(stale_pid);
    }

    let log_out = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&log_file)
        .with_context(|| format!("failed to open daemon log `{}`", log_file.display()))?;
    let _ = fs::set_permissions(&log_file, Permissions::from_mode(0o600));
    let log_err = log_out
        .try_clone()
        .context("failed to clone daemon log file descriptor")?;

    let exe = std::env::current_exe().context("failed to resolve current `ctds` binary path")?;
    let mut cmd = Command::new(exe);
    cmd.arg("--config").arg(config_path);
    if let Some(db) = db_override {
        cmd.arg("--db-path").arg(db);
    }
    cmd.arg("serve");
    if args.lan {
        cmd.arg("--lan");
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::from(log_out))
        .stderr(Stdio::from(log_err))
        .process_group(0);

    let mut child = cmd
        .spawn()
        .context("failed to spawn detached `ctds serve` daemon")?;
    let pid = child.id();

    write_pid_file_0600(&pid_file, pid)?;

    let mut ready = false;
    for _ in 0..25 {
        sleep(Duration::from_millis(200)).await;
        if let Ok(Some(exit_status)) = child.try_wait() {
            let _ = fs::remove_file(&pid_file);
            eprintln!(
                "[ERROR] 后台服务进程提前退出 (PID: {pid}, status: {exit_status})，请检查日志: {}",
                log_file.display()
            );
            return Ok(1);
        }
        if let Some(doc) = probe_local_json(port, "/readyz", Duration::from_millis(500)).await {
            if doc.get("ready").and_then(Value::as_bool) == Some(true) {
                ready = true;
                break;
            }
        }
    }

    if !ready {
        if !is_ctds_pid_alive(pid) {
            let _ = fs::remove_file(&pid_file);
        }
        eprintln!(
            "[ERROR] 服务启动超时 (PID: {pid})，请检查日志: {}",
            log_file.display()
        );
        return Ok(1);
    }

    println!("============================================================");
    println!("  StarMap (CTDS) 空间与微环境采集底座 (Rust Engine)");
    println!("============================================================");
    println!("  服务启动成功，已转入后台静默运行 (PID: {pid})");
    println!("  大屏地址:   {display_url}");
    println!("  后台日志:   {}", log_file.display());
    println!("  数据存储:   {}", cfg.db_path);
    println!("============================================================");
    maybe_open_browser(&display_url, args.no_browser);
    Ok(0)
}

fn terminate_ctds_pid(pid: u32) {
    let _ = Command::new("kill")
        .args(["-s", "TERM", &pid.to_string()])
        .status();

    for _ in 0..25 {
        std::thread::sleep(Duration::from_millis(200));
        if !is_ctds_pid_alive(pid) {
            return;
        }
    }
    if is_ctds_pid_alive(pid) {
        let _ = Command::new("kill")
            .args(["-s", "KILL", &pid.to_string()])
            .status();
        std::thread::sleep(Duration::from_millis(150));
    }
}

fn service_stop(config_path: &Path, db_override: Option<&Path>) -> i32 {
    let (_, pid_file, _) = daemon_paths(config_path);
    let port =
        load_effective_config(config_path, db_override, true).map_or(8765, |cfg| cfg.listen_port);

    let mut target_pids = Vec::new();
    if let Some(pid) = read_running_pid(&pid_file) {
        target_pids.push(pid);
    }
    for orphan_pid in find_listening_ctds_pids(port) {
        if !target_pids.contains(&orphan_pid) {
            target_pids.push(orphan_pid);
        }
    }

    if target_pids.is_empty() {
        if pid_file.exists() {
            let _ = fs::remove_file(&pid_file);
        }
        println!("未检测到运行中的 StarMap (CTDS) 后台服务。");
        return 0;
    }

    for pid in &target_pids {
        println!("正在停止 StarMap (CTDS) 后台服务 (PID: {pid})...");
        terminate_ctds_pid(*pid);
    }
    if pid_file.exists() {
        let _ = fs::remove_file(&pid_file);
    }
    for pid in &target_pids {
        println!("已停止 StarMap (CTDS) 后台服务 (PID: {pid})。");
    }
    0
}

async fn service_status(config_path: &Path, db_override: Option<&Path>) -> Result<i32> {
    let (_, pid_file, log_file) = daemon_paths(config_path);
    let cfg = load_effective_config(config_path, db_override, true)?;
    let port = cfg.listen_port;
    let ready_doc = probe_local_json(port, "/readyz", Duration::from_millis(800)).await;
    let is_ready = ready_doc
        .as_ref()
        .and_then(|d| d.get("ready"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let pid = read_running_pid(&pid_file).or_else(|| {
        if is_ready {
            find_listening_ctds_pids(port).into_iter().next()
        } else {
            None
        }
    });
    let display_path = format!("/api/v1/rooms/{}/display", cfg.room_id.as_str());
    let disp_doc = probe_local_json(port, &display_path, Duration::from_millis(1200)).await;

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "running": pid.is_some() && is_ready,
            "pid": pid,
            "listen_port": port,
            "ready": is_ready,
            "source_status": ready_doc.as_ref().and_then(|d| d.get("source_status")),
            "source_mode": disp_doc.as_ref().and_then(|d| d.get("source_mode")),
            "connectivity": disp_doc.as_ref().and_then(|d| d.get("actual_source_connectivity")),
            "log_file": log_file.display().to_string(),
        }))?
    );
    Ok(if is_ready { 0 } else { 1 })
}

fn write_pid_file_0600(pid_file: &Path, pid: u32) -> Result<()> {
    if pid_file.exists() {
        let _ = fs::remove_file(pid_file);
    }
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(pid_file)
        .with_context(|| format!("failed to write PID file `{}`", pid_file.display()))?;
    writeln!(f, "{pid}")?;
    f.sync_all()?;
    Ok(())
}

fn maybe_open_browser(url: &str, no_browser_flag: bool) {
    if !no_browser_flag && std::env::var("CTDS_NO_BROWSER").is_err() {
        #[cfg(target_os = "macos")]
        {
            let _ = Command::new("open").arg(url).status();
        }
        #[cfg(not(target_os = "macos"))]
        {
            let _ = url;
        }
    }
}
