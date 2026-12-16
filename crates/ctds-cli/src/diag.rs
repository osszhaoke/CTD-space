//! Redacted local connectivity and pure-Rust TLS diagnostics (`ctds diag {lan,eight-sleep}`).
//!
//! Never transmits credentials during unauthenticated network probes and scrubs every log/error
//! string through [`ctds_governance::redact_diagnostic_line`] before printing.

use std::fs;
use std::net::ToSocketAddrs;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::Result;
use ctds_connectors::{
    build_external_https_client, build_lan_readonly_http_client, detect_local_private_ipv4s,
};
use ctds_core::SouthboundProtocol;
use ctds_governance::redact_diagnostic_line;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::cli::{DiagArgs, DiagTarget};
use crate::runtime::load_effective_config;

const EIGHT_SLEEP_DOMAINS: [&str; 3] = [
    "auth-api.8slp.net",
    "client-api.8slp.net",
    "app-api.8slp.net",
];

/// Executes `ctds diag {lan,eight-sleep}` and emits a strictly redacted JSON diagnostic report.
///
/// # Errors
/// Returns an error if config loading or HTTP client initialization fails.
pub async fn cmd_diag(
    config_path: &Path,
    db_override: Option<&Path>,
    args: &DiagArgs,
) -> Result<i32> {
    let log_tail = read_redacted_daemon_log_tail(config_path, 25);
    match args.target {
        DiagTarget::Lan => diag_lan(config_path, db_override, log_tail).await,
        DiagTarget::EightSleep => diag_eight_sleep(log_tail).await,
    }
}

async fn diag_lan(
    config_path: &Path,
    db_override: Option<&Path>,
    log_tail: Vec<String>,
) -> Result<i32> {
    let cfg = load_effective_config(config_path, db_override, true)?;
    let local_ips: Vec<String> = detect_local_private_ipv4s()
        .into_iter()
        .map(|ip| redact_diagnostic_line(&ip.to_string()))
        .collect();

    let source_probe = match cfg.source.protocol {
        SouthboundProtocol::Http => {
            if let Some(ref url) = cfg.source.http_base_url {
                let client = build_lan_readonly_http_client(Duration::from_secs(3))?;
                let target = format!("{}/measures/current", url.trim_end_matches('/'));
                let t0 = Instant::now();
                match client.get(&target).send().await {
                    Ok(resp) => json!({
                        "protocol": "http",
                        "reachable": resp.status().is_success(),
                        "http_status": resp.status().as_u16(),
                        "latency_ms": u64::try_from(t0.elapsed().as_millis()).unwrap_or(0),
                    }),
                    Err(e) => json!({
                        "protocol": "http",
                        "reachable": false,
                        "error": redact_diagnostic_line(&e.to_string()),
                    }),
                }
            } else {
                json!({"protocol": "http", "configured": false})
            }
        }
        SouthboundProtocol::Mqtt => json!({
            "protocol": "mqtt",
            "mqtt_mode": format!("{:?}", cfg.source.mqtt_mode).to_ascii_lowercase(),
            "listen_port": cfg.source.mqtt_listen_port,
        }),
    };

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "target": "lan",
            "mode": cfg.source.mode.provenance().as_sql_str(),
            "local_interfaces_redacted": local_ips,
            "source_probe": source_probe,
            "daemon_log_tail_redacted": log_tail,
        }))?
    );
    Ok(0)
}

async fn diag_eight_sleep(log_tail: Vec<String>) -> Result<i32> {
    let https_client = build_external_https_client(Duration::from_secs(6), false)?;
    let mut domain_reports: Vec<Value> = Vec::with_capacity(EIGHT_SLEEP_DOMAINS.len());
    let mut all_tls_ok = true;

    for host in EIGHT_SLEEP_DOMAINS {
        let dns_t0 = Instant::now();
        let resolved_addr = format!("{host}:443")
            .to_socket_addrs()
            .ok()
            .and_then(|mut it| it.next());
        let dns_ms = u64::try_from(dns_t0.elapsed().as_millis()).unwrap_or(0);

        let Some(sock_addr) = resolved_addr else {
            all_tls_ok = false;
            domain_reports.push(json!({
                "domain": host,
                "dns_ok": false,
                "tcp_443_ok": false,
                "tls_ok": false,
            }));
            continue;
        };

        let tcp_t0 = Instant::now();
        let tcp_ok = matches!(
            timeout(Duration::from_secs(4), TcpStream::connect(sock_addr)).await,
            Ok(Ok(_))
        );
        let tcp_ms = u64::try_from(tcp_t0.elapsed().as_millis()).unwrap_or(0);

        let tls_t0 = Instant::now();
        let probe_url = format!("https://{host}/");
        let (tls_ok, http_status, tls_err) = match https_client.get(&probe_url).send().await {
            Ok(resp) => (true, Some(resp.status().as_u16()), None),
            Err(e) => {
                all_tls_ok = false;
                (false, None, Some(redact_diagnostic_line(&e.to_string())))
            }
        };
        let tls_ms = u64::try_from(tls_t0.elapsed().as_millis()).unwrap_or(0);

        domain_reports.push(json!({
            "domain": host,
            "dns_ok": true,
            "dns_ms": dns_ms,
            "tcp_443_ok": tcp_ok,
            "tcp_ms": tcp_ms,
            "tls_ok": tls_ok,
            "tls_ms": tls_ms,
            "http_status": http_status,
            "error": tls_err,
        }));
    }

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "target": "eight-sleep",
            "tls_backend": "rustls-native-roots",
            "eight_sleep_feature_compiled": ctds_connectors::EIGHT_SLEEP_FEATURE_ENABLED,
            "all_domains_tls_ok": all_tls_ok,
            "domains": domain_reports,
            "daemon_log_tail_redacted": log_tail,
        }))?
    );
    Ok(if all_tls_ok { 0 } else { 1 })
}

fn read_redacted_daemon_log_tail(config_path: &Path, max_lines: usize) -> Vec<String> {
    let dir = config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("var/ctds-c01"));
    let log_path = dir.join("daemon.log");
    let Ok(raw) = fs::read_to_string(log_path) else {
        return Vec::new();
    };
    let all_lines: Vec<&str> = raw.lines().collect();
    let skip = all_lines.len().saturating_sub(max_lines);
    all_lines
        .into_iter()
        .skip(skip)
        .map(redact_diagnostic_line)
        .collect()
}
