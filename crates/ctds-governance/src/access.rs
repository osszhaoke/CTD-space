//! Northbound HTTP access policy, DNS-rebinding `Host` / `Origin` checks, and capability minting.
//!
//! Preserves 100% behavioral parity with legacy `server.py` (`403 LOOPBACK_ONLY`,
//! `421 HOST_NOT_ALLOWED`, `403 ORIGIN_NOT_ALLOWED`, and `--lan` read-only vs loopback-only admin).

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use ctds_types::{DisplayFieldSetting, ALL_AG_METRICS};

use crate::capability::{canonical_ip, LoopbackAdminCap, ReadAccessCap};
use crate::error::GovernanceError;

/// IPv4 or IPv6 CIDR network block (e.g. `172.16.0.0/12`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpCidr {
    /// IPv4 network prefix (`0..=32`).
    V4 {
        /// Base IPv4 address.
        network: Ipv4Addr,
        /// Prefix length (`0..=32`).
        prefix_len: u8,
    },
    /// IPv6 network prefix (`0..=128`).
    V6 {
        /// Base IPv6 address.
        network: Ipv6Addr,
        /// Prefix length (`0..=128`).
        prefix_len: u8,
    },
}

impl IpCidr {
    /// Docker default bridge private CIDR `172.16.0.0/12` permitted in container mode.
    pub const CONTAINER_BRIDGE_V4: Self = Self::V4 {
        network: Ipv4Addr::new(172, 16, 0, 0),
        prefix_len: 12,
    };

    /// Parses `"a.b.c.d/prefix"` or `"ipv6/prefix"`.
    ///
    /// # Errors
    /// Returns [`GovernanceError::InvalidCidr`] if malformed or prefix exceeds address width.
    pub fn parse(raw: &str) -> Result<Self, GovernanceError> {
        let trimmed = raw.trim();
        let Some((addr_part, prefix_part)) = trimmed.split_once('/') else {
            return Err(GovernanceError::InvalidCidr(trimmed.to_owned()));
        };
        let ip: IpAddr = addr_part
            .parse()
            .map_err(|_| GovernanceError::InvalidCidr(trimmed.to_owned()))?;
        let prefix_len: u8 = prefix_part
            .parse()
            .map_err(|_| GovernanceError::InvalidCidr(trimmed.to_owned()))?;
        match ip {
            IpAddr::V4(network) if prefix_len <= 32 => Ok(Self::V4 {
                network,
                prefix_len,
            }),
            IpAddr::V6(network) if prefix_len <= 128 => Ok(Self::V6 {
                network,
                prefix_len,
            }),
            _ => Err(GovernanceError::InvalidCidr(trimmed.to_owned())),
        }
    }

    /// Checks whether `candidate` falls inside this CIDR subnet.
    #[must_use]
    pub fn contains(self, candidate: IpAddr) -> bool {
        match (self, canonical_ip(candidate)) {
            (
                Self::V4 {
                    network,
                    prefix_len,
                },
                IpAddr::V4(ip),
            ) => {
                if prefix_len == 0 {
                    return true;
                }
                let shift = 32_u32.saturating_sub(u32::from(prefix_len));
                let mask = u32::MAX.checked_shl(shift).unwrap_or(0);
                (u32::from(network) & mask) == (u32::from(ip) & mask)
            }
            (
                Self::V6 {
                    network,
                    prefix_len,
                },
                IpAddr::V6(ip),
            ) => {
                if prefix_len == 0 {
                    return true;
                }
                let shift = 128_u32.saturating_sub(u32::from(prefix_len));
                let mask = u128::MAX.checked_shl(shift).unwrap_or(0);
                (u128::from(network) & mask) == (u128::from(ip) & mask)
            }
            _ => false,
        }
    }
}

/// Immutable HTTP boundary policy configured at server startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpAccessPolicy {
    /// Bound HTTP listen port (default `8765`).
    pub listen_port: u16,
    /// True when the listener binds `0.0.0.0` or `::`.
    pub bind_wildcard: bool,
    /// True when running inside a container (`/.dockerenv`, `/run/.containerenv`, or `CTDS_IN_CONTAINER=1`).
    pub in_container: bool,
    /// True when `--lan` / `CTDS_ALLOW_LAN=1` read sharing is active (never widens admin `PATCH`).
    pub allow_lan_read: bool,
    /// Additional explicit CIDR subnets permitted (`CTDS_ALLOWED_NETWORKS`).
    pub extra_allowed_networks: Vec<IpCidr>,
    /// Additional explicit `Host` names permitted (`CTDS_ALLOWED_HOSTS`).
    pub extra_allowed_hosts: Vec<String>,
    /// Additional explicit `Origin` values permitted in container mode (`CTDS_ALLOWED_ORIGINS`).
    pub extra_allowed_origins: Vec<String>,
}

impl HttpAccessPolicy {
    /// Default strict host-loopback policy on `listen_port`.
    #[must_use]
    pub const fn loopback_only(listen_port: u16) -> Self {
        Self {
            listen_port,
            bind_wildcard: false,
            in_container: false,
            allow_lan_read: false,
            extra_allowed_networks: Vec::new(),
            extra_allowed_hosts: Vec::new(),
            extra_allowed_origins: Vec::new(),
        }
    }
}

/// Verifies `peer_ip` and `Host` header for read-only HTTP routes and mints a [`ReadAccessCap`].
///
/// # Errors
/// - [`GovernanceError::LoopbackOnly`] (`HTTP 403`) if `peer_ip` is not permitted.
/// - [`GovernanceError::HostNotAllowed`] (`HTTP 421`) if `host_header` is missing or fails DNS-rebinding checks.
pub fn authorize_read_access(
    policy: &HttpAccessPolicy,
    peer_ip: IpAddr,
    host_header: Option<&str>,
) -> Result<ReadAccessCap, GovernanceError> {
    if !is_allowed_read_http_peer(policy, peer_ip) {
        return Err(GovernanceError::LoopbackOnly { peer: peer_ip });
    }
    validate_host_header(policy, host_header)?;
    Ok(ReadAccessCap::mint())
}

/// Verifies `peer_ip`, `Host`, and `Origin` for administrative display-field writes and mints a
/// [`LoopbackAdminCap`].
///
/// ## Privilege Boundary Invariants (`RT-03a`)
/// 1. `CTDS_ALLOWED_NETWORKS` (`extra_allowed_networks`) grants **read-only** access and never
///    escalates to `LoopbackAdminCap`.
/// 2. Even when `policy.allow_lan_read == true`, LAN peers are strictly denied (`HTTP 403 LOOPBACK_ONLY`).
/// 3. In container mode (`in_container == true`), the Docker bridge CIDR (`172.16.0.0/12`) is
///    accepted for admin writes **only** when LAN sharing is disabled (`!policy.allow_lan_read`,
///    where host port-publishing is restricted to `127.0.0.1:8765:8765`) AND `Host` is strictly a
///    local loopback host (never a private LAN IP literal).
///
/// # Errors
/// - [`GovernanceError::LoopbackOnly`] (`HTTP 403`) if `peer_ip` is not loopback (or host-only container bridge).
/// - [`GovernanceError::HostNotAllowed`] (`HTTP 421`) if `Host` fails DNS-rebinding validation.
/// - [`GovernanceError::OriginNotAllowed`] (`HTTP 403`) if `Origin` is present and not on the local allowlist.
pub fn authorize_loopback_admin(
    policy: &HttpAccessPolicy,
    peer_ip: IpAddr,
    host_header: Option<&str>,
    origin_header: Option<&str>,
) -> Result<LoopbackAdminCap, GovernanceError> {
    if !is_allowed_read_http_peer(policy, peer_ip) {
        return Err(GovernanceError::LoopbackOnly { peer: peer_ip });
    }
    validate_host_header(policy, host_header)?;
    if !is_allowed_admin_http_peer(policy, peer_ip, host_header) {
        return Err(GovernanceError::LoopbackOnly { peer: peer_ip });
    }
    if let Some(origin_raw) = origin_header {
        if !is_allowed_admin_origin(policy, origin_raw.trim()) {
            return Err(GovernanceError::OriginNotAllowed);
        }
    }
    Ok(LoopbackAdminCap::mint())
}

/// Validates a whole-list replacement patch of `DisplayFieldSetting` items (`server.py` parity).
///
/// Rules:
/// - Length must be `1..=ALL_AG_METRICS.len()` (`1..=10`);
/// - Every `metric_id` must belong to `AirGradientSpace` (no bed/other metrics in AirGradient display settings);
/// - No duplicate `metric_id` entries.
///
/// # Errors
/// Returns [`GovernanceError::InvalidDisplayFieldsPatch`] on any violation.
pub fn validate_display_fields_patch(
    fields: &[DisplayFieldSetting],
) -> Result<(), GovernanceError> {
    if fields.is_empty() || fields.len() > ALL_AG_METRICS.len() {
        return Err(GovernanceError::InvalidDisplayFieldsPatch {
            detail: "fields length out of range".to_owned(),
        });
    }
    let mut seen = BTreeSet::new();
    for item in fields {
        if !item.metric_id.is_airgradient_space() {
            return Err(GovernanceError::InvalidDisplayFieldsPatch {
                detail: format!("metric_id `{}` not allowlisted", item.metric_id),
            });
        }
        if !seen.insert(item.metric_id) {
            return Err(GovernanceError::InvalidDisplayFieldsPatch {
                detail: format!("duplicate metric_id `{}`", item.metric_id),
            });
        }
    }
    Ok(())
}

fn is_allowed_read_http_peer(policy: &HttpAccessPolicy, peer_ip: IpAddr) -> bool {
    let ip = canonical_ip(peer_ip);
    if ip.is_loopback() {
        return true;
    }
    if policy.allow_lan_read && is_private_ip(ip) {
        return true;
    }
    if policy.in_container && IpCidr::CONTAINER_BRIDGE_V4.contains(ip) {
        return true;
    }
    policy
        .extra_allowed_networks
        .iter()
        .any(|net| net.contains(ip))
}

fn is_allowed_admin_http_peer(
    policy: &HttpAccessPolicy,
    peer_ip: IpAddr,
    host_header: Option<&str>,
) -> bool {
    let ip = canonical_ip(peer_ip);
    if ip.is_loopback() {
        return true;
    }
    // Container bridge peers are permitted for admin PATCH ONLY when LAN sharing is NOT active
    // (host port-publishing bound to 127.0.0.1) AND Host is an explicit loopback/docker-internal host.
    if policy.in_container && !policy.allow_lan_read && IpCidr::CONTAINER_BRIDGE_V4.contains(ip) {
        return is_strict_local_admin_host(policy.listen_port, host_header);
    }
    false
}

fn is_strict_local_admin_host(port: u16, host_header: Option<&str>) -> bool {
    let host = host_header.unwrap_or("").trim().to_ascii_lowercase();
    host == "127.0.0.1"
        || host == format!("127.0.0.1:{port}")
        || host == "localhost"
        || host == format!("localhost:{port}")
        || host == "[::1]"
        || host == format!("[::1]:{port}")
        || host == "host.docker.internal"
        || host == format!("host.docker.internal:{port}")
}

fn is_private_ip(ip: IpAddr) -> bool {
    match canonical_ip(ip) {
        IpAddr::V4(v4) => v4.is_private(),
        IpAddr::V6(v6) => {
            let seg0 = v6.segments().first().copied().unwrap_or(0);
            (seg0 & 0xfe00) == 0xfc00
        }
    }
}

fn validate_host_header(
    policy: &HttpAccessPolicy,
    host_header: Option<&str>,
) -> Result<(), GovernanceError> {
    let host = host_header.unwrap_or("").trim().to_ascii_lowercase();
    if host.is_empty() {
        return Err(GovernanceError::HostNotAllowed);
    }
    let port = policy.listen_port;
    let mut allowed = BTreeSet::new();
    allowed.insert("127.0.0.1".to_owned());
    allowed.insert(format!("127.0.0.1:{port}"));
    allowed.insert("localhost".to_owned());
    allowed.insert(format!("localhost:{port}"));
    allowed.insert("[::1]".to_owned());
    allowed.insert(format!("[::1]:{port}"));

    if policy.bind_wildcard || policy.in_container || policy.allow_lan_read {
        allowed.insert("0.0.0.0".to_owned());
        allowed.insert(format!("0.0.0.0:{port}"));
        allowed.insert("host.docker.internal".to_owned());
        allowed.insert(format!("host.docker.internal:{port}"));
    }
    for extra in &policy.extra_allowed_hosts {
        let trimmed = extra.trim().to_ascii_lowercase();
        if !trimmed.is_empty() {
            allowed.insert(trimmed.clone());
            if !trimmed.contains(':') {
                allowed.insert(format!("{trimmed}:{port}"));
            }
        }
    }

    if allowed.contains(&host) {
        return Ok(());
    }

    if (policy.allow_lan_read || policy.bind_wildcard) && is_private_or_loopback_host_literal(&host)
    {
        return Ok(());
    }
    Err(GovernanceError::HostNotAllowed)
}

fn is_private_or_loopback_host_literal(host_hdr: &str) -> bool {
    let host_only = if host_hdr.starts_with('[') {
        match host_hdr.find(']') {
            Some(end) => host_hdr.get(1..end).unwrap_or(""),
            None => return false,
        }
    } else {
        host_hdr.split(':').next().unwrap_or(host_hdr)
    };
    let Ok(parsed_ip) = host_only.parse::<IpAddr>() else {
        return false;
    };
    let ip = canonical_ip(parsed_ip);
    ip.is_loopback() || is_private_ip(ip)
}

fn is_allowed_admin_origin(policy: &HttpAccessPolicy, origin: &str) -> bool {
    let port = policy.listen_port;
    if origin == format!("http://127.0.0.1:{port}")
        || origin == format!("http://localhost:{port}")
        || origin == format!("http://[::1]:{port}")
    {
        return true;
    }
    if policy.in_container {
        if origin == format!("http://0.0.0.0:{port}")
            || origin == format!("http://host.docker.internal:{port}")
        {
            return true;
        }
        if policy
            .extra_allowed_origins
            .iter()
            .any(|o| o.trim() == origin)
        {
            return true;
        }
    }
    false
}
