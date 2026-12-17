//! Explicit CLI-only bounded LAN AirGradient discovery (`ctds auto-bind`).
//!
//! ## Governance & Safety Invariants (`[AMBIGUITY-05] = A`)
//! 1. **Never Invoked by Daemon**: Background collection (`supervisor.rs`) is strictly forbidden
//!    from calling this module; active `/24` LAN probing executes **only** on explicit CLI user request.
//! 2. **Zero External Subprocesses & Zero `unsafe`**: Determines local private IPv4 interfaces via
//!    safe kernel UDP routing-table lookups (`UdpSocket::connect`, zero wire packets transmitted)
//!    instead of spawning `ifconfig` or `arp` shell subprocesses.
//! 3. **Zero Hardware Identifier Leakage**: Validates `/measures/current` against AirGradient
//!    measurement signature keys without persisting or returning `serialno`, `mac`, or `wifi`.

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use ctds_ledger::parse_strict_json;
use ctds_types::{validate_ag_local_http_base_url, ALL_AG_METRICS};
use reqwest::Client;
use serde_json::Value;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;

use crate::ag_http::AG_MAX_PAYLOAD_BYTES;
use crate::error::ConnectorError;
use crate::tls::{build_lan_readonly_http_client, read_bounded_body, BoundedBodyOutcome};

const AG_SIGNATURE_KEYS: [&str; 10] = [
    "atmp",
    "noxIndex",
    "pm003Count",
    "pm01",
    "pm02",
    "pm10",
    "rco2",
    "rhum",
    "tvoc",
    "tvocIndex",
];

/// Verified AirGradient local HTTP endpoint discovered on the operator's LAN.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredAirGradient {
    /// Validated `http://host[:port]` base URL.
    pub base_url: String,
    /// Count of allowlisted AirGradient environmental metrics observed in `/measures/current`.
    pub metrics_count: usize,
}

/// Checks whether a parsed JSON document matches the AirGradient `/measures/current` signature
/// (`>= 2` signature measurement keys present).
#[must_use]
pub fn is_airgradient_measures_payload(doc: &Value) -> bool {
    let Some(obj) = doc.as_object() else {
        return false;
    };
    let matched = AG_SIGNATURE_KEYS
        .iter()
        .filter(|k| obj.contains_key(**k))
        .count();
    matched >= 2
}

/// Probes a single `http://host[:port]` candidate via read-only `GET /measures/current`.
pub async fn probe_airgradient_candidate(
    client: &Client,
    base_url: &str,
) -> Option<DiscoveredAirGradient> {
    let endpoint = validate_ag_local_http_base_url(base_url).ok()?;
    let resp = client
        .get(&endpoint)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .ok()?;
    if resp.status().as_u16() != 200 {
        return None;
    }
    let BoundedBodyOutcome::Bytes(raw) =
        read_bounded_body(resp, AG_MAX_PAYLOAD_BYTES).await.ok()?
    else {
        return None;
    };
    let doc = parse_strict_json(&raw, AG_MAX_PAYLOAD_BYTES).ok()?;
    if !is_airgradient_measures_payload(&doc) {
        return None;
    }
    let obj = doc.as_object()?;
    let metrics_count = ALL_AG_METRICS
        .iter()
        .filter(|mid| {
            mid.spec()
                .provider_field
                .is_some_and(|f| obj.contains_key(f))
        })
        .count();

    Some(DiscoveredAirGradient {
        base_url: base_url.trim_end_matches('/').to_owned(),
        metrics_count,
    })
}

/// Builds the bounded set of RFC 1918 gateway-style route probe targets used by
/// [`detect_local_private_ipv4s`].
///
/// Covers every `192.168.c.1` (`c = 0..=255`), common `172.b.c.1` (`b = 16..=31`) home/office/hotspot
/// subnets, and every `10.b.0.1` plus common `10.0.c.1` subnets. A system-wide TUN/VPN default
/// route (Clash, Surge, Tailscale exit nodes, ...) only captures destinations it does not
/// explicitly exclude, while directly attached Wi-Fi/Ethernet `/24` routes always win by
/// longest-prefix match — so at least one probe resolves to the physical interface address.
#[must_use]
pub fn local_route_probe_targets() -> Vec<Ipv4Addr> {
    let mut out = Vec::with_capacity(256 + 16 * 7 + 256 + 3);
    for c in 0_u8..=255 {
        out.push(Ipv4Addr::new(192, 168, c, 1));
    }
    for b in 16_u8..=31 {
        for c in [0_u8, 1, 10, 16, 20, 31, 100] {
            out.push(Ipv4Addr::new(172, b, c, 1));
        }
    }
    for b in 0_u8..=255 {
        out.push(Ipv4Addr::new(10, b, 0, 1));
    }
    for c in [1_u8, 10, 100] {
        out.push(Ipv4Addr::new(10, 0, c, 1));
    }
    out
}

/// Enumerates local RFC 1918 private unicast IPv4 addresses using kernel routing-table socket queries
/// (100% safe Rust, zero `ifconfig` subprocesses, zero packets sent on the wire).
///
/// `UdpSocket::connect` only performs a kernel route lookup (no datagram is transmitted), so
/// probing ~630 candidate gateways completes in tens of milliseconds and remains correct when a
/// TUN/VPN interface owns the default route.
#[must_use]
pub fn detect_local_private_ipv4s() -> Vec<Ipv4Addr> {
    let mut found = BTreeSet::new();
    for target in local_route_probe_targets() {
        let Ok(sock) = UdpSocket::bind("0.0.0.0:0") else {
            continue;
        };
        if sock.connect((target, 9)).is_err() {
            continue;
        }
        if let Ok(local) = sock.local_addr() {
            if let IpAddr::V4(v4) = local.ip() {
                if is_private_unicast_ipv4(v4) {
                    found.insert(v4);
                }
            }
        }
    }
    found.into_iter().collect()
}

/// Generates `/24` candidate `http://a.b.c.x` URLs from detected local private IPv4 addresses.
#[must_use]
pub fn build_local_subnet_candidates() -> Vec<String> {
    let self_ips = detect_local_private_ipv4s();
    let self_set: BTreeSet<Ipv4Addr> = self_ips.iter().copied().collect();
    let mut seen_prefixes = BTreeSet::new();
    let mut out = Vec::new();

    for ip in self_ips {
        let [a, b, c, _] = ip.octets();
        if !seen_prefixes.insert((a, b, c)) {
            continue;
        }
        for host in 1_u8..=254_u8 {
            let cand_ip = Ipv4Addr::new(a, b, c, host);
            if self_set.contains(&cand_ip) {
                continue;
            }
            out.push(format!("http://{cand_ip}"));
        }
    }
    out
}

/// Discovers an AirGradient device on the local network (CLI `ctds auto-bind` entry point only).
///
/// Checks `preferred_base_url` first, then probes `explicit_candidates` (or local `/24` candidates)
/// with bounded concurrency (`max_concurrency`, default `32`), aborting remaining probes immediately
/// once a valid device responds.
///
/// # Errors
/// Returns [`ConnectorError`] only if the local HTTP client cannot be initialized.
pub async fn discover_airgradient_explicit_cli(
    preferred_base_url: Option<&str>,
    explicit_candidates: Option<&[String]>,
    probe_timeout: Duration,
    max_concurrency: usize,
) -> Result<Option<DiscoveredAirGradient>, ConnectorError> {
    let client = build_lan_readonly_http_client(probe_timeout)?;

    if let Some(pref) = preferred_base_url {
        if let Some(hit) = probe_airgradient_candidate(&client, pref).await {
            return Ok(Some(hit));
        }
    }

    let candidates: Vec<String> = match explicit_candidates {
        Some(list) => list.to_vec(),
        None => build_local_subnet_candidates(),
    };
    if candidates.is_empty() {
        return Ok(None);
    }

    let sem = Arc::new(Semaphore::new(max_concurrency.clamp(1, 64)));
    let winner: Arc<Mutex<Option<DiscoveredAirGradient>>> = Arc::new(Mutex::new(None));
    let mut set = JoinSet::new();

    for url in candidates {
        if preferred_base_url.is_some_and(|p| p == url) {
            continue;
        }
        let c_client = client.clone();
        let c_sem = Arc::clone(&sem);
        let c_winner = Arc::clone(&winner);
        set.spawn(async move {
            let Ok(_permit) = c_sem.acquire_owned().await else {
                return;
            };
            if c_winner.lock().await.is_some() {
                return;
            }
            if let Some(found) = probe_airgradient_candidate(&c_client, &url).await {
                let mut guard = c_winner.lock().await;
                if guard.is_none() {
                    *guard = Some(found);
                }
            }
        });
    }

    while set.join_next().await.is_some() {
        if winner.lock().await.is_some() {
            set.abort_all();
            break;
        }
    }

    let final_hit = winner.lock().await.clone();
    Ok(final_hit)
}

fn is_private_unicast_ipv4(ip: Ipv4Addr) -> bool {
    if ip.is_loopback() || ip.is_multicast() || ip.is_unspecified() || ip.is_link_local() {
        return false;
    }
    let [_, _, _, d] = ip.octets();
    if d == 0 || d == 255 {
        return false;
    }
    ip.is_private()
}

#[cfg(test)]
mod route_probe_tests {
    use super::{is_private_unicast_ipv4, local_route_probe_targets};
    use std::net::Ipv4Addr;

    #[test]
    fn route_probe_targets_cover_all_rfc1918_blocks_and_exclude_non_private() {
        let targets = local_route_probe_targets();
        assert!(targets.contains(&Ipv4Addr::new(192, 168, 2, 1)));
        assert!(targets.contains(&Ipv4Addr::new(192, 168, 50, 1)));
        assert!(targets.contains(&Ipv4Addr::new(172, 20, 10, 1)));
        assert!(targets.contains(&Ipv4Addr::new(10, 8, 0, 1)));
        assert!(targets.iter().all(|ip| ip.is_private()));
        assert!(targets.len() < 700);
        assert!(!is_private_unicast_ipv4(Ipv4Addr::new(198, 18, 0, 1)));
        assert!(!is_private_unicast_ipv4(Ipv4Addr::new(100, 64, 0, 1)));
        assert!(is_private_unicast_ipv4(Ipv4Addr::new(172, 20, 10, 3)));
    }
}
