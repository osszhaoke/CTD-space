//! Core value primitives (`FiniteF64`, `SafeLabelZh`, `UtcTimestamp`, and pure URL guards).

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use chrono::{DateTime, SecondsFormat, TimeZone, Utc};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};

use crate::error::TypesError;

const NEG_ZERO_BITS: u64 = (-0.0_f64).to_bits();

/// Finite real floating-point number guaranteeing `!is_nan() && !is_infinite()`.
///
/// ## Canonical Zero Invariant
/// IEEE-754 negative zero (`-0.0`) is canonicalized to positive zero (`+0.0`) on construction
/// so binary equality, hashing, total ordering, and RFC 8785 JCS serialization are strictly
/// deterministic.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(transparent)]
pub struct FiniteF64(f64);

impl FiniteF64 {
    /// Canonical zero constant (`0.0`).
    pub const ZERO: Self = Self(0.0);

    /// Validates that `v` is finite (`!NaN && !±Infinity`) and canonicalizes `-0.0` to `+0.0`.
    ///
    /// # Errors
    /// Returns [`TypesError::NonFiniteFloat`] if `v` is `NaN`, `+Infinity`, or `-Infinity`.
    pub fn try_new(v: f64) -> Result<Self, TypesError> {
        if !v.is_finite() {
            return Err(TypesError::NonFiniteFloat);
        }
        let normalized = if v.to_bits() == NEG_ZERO_BITS { 0.0 } else { v };
        Ok(Self(normalized))
    }

    /// Returns the underlying finite `f64` value.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }

    /// Returns the IEEE-754 bit pattern of this canonicalized finite float.
    #[must_use]
    pub const fn to_bits(self) -> u64 {
        self.0.to_bits()
    }

    /// Rounds the value to `decimals` fractional decimal places (`0..=6`) while preserving finiteness.
    #[must_use]
    pub fn round_decimals(self, decimals: u8) -> Self {
        let factor = match decimals {
            0 => 1.0,
            1 => 10.0,
            2 => 100.0,
            3 => 1_000.0,
            4 => 10_000.0,
            5 => 100_000.0,
            _ => 1_000_000.0,
        };
        let rounded = (self.0 * factor).round() / factor;
        if !rounded.is_finite() {
            return self;
        }
        let normalized = if rounded.to_bits() == NEG_ZERO_BITS {
            0.0
        } else {
            rounded
        };
        Self(normalized)
    }
}

impl PartialEq for FiniteF64 {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for FiniteF64 {}

impl PartialOrd for FiniteF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FiniteF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl Hash for FiniteF64 {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}

impl fmt::Display for FiniteF64 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl<'de> Deserialize<'de> for FiniteF64 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = f64::deserialize(deserializer)?;
        Self::try_new(raw).map_err(de::Error::custom)
    }
}

/// XSS- and control-character-safe Chinese display label (`1..=20` Unicode scalar values).
///
/// Rejects all ASCII/Unicode control characters and `< > & " ' `` ` metacharacters, preserving
/// and tightening the `LABEL_RE` boundary from `server.py`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct SafeLabelZh(String);

impl SafeLabelZh {
    /// Validates and constructs a `SafeLabelZh`.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidLabelZh`] if `raw` has 0 or >20 Unicode scalar values, or
    /// contains control characters or `<>&"'`` metacharacters.
    pub fn try_new(raw: impl Into<String>) -> Result<Self, TypesError> {
        let s = raw.into();
        let mut count = 0usize;
        for ch in s.chars() {
            count += 1;
            if count > 20 || is_forbidden_label_char(ch) {
                return Err(TypesError::InvalidLabelZh);
            }
        }
        if count == 0 {
            return Err(TypesError::InvalidLabelZh);
        }
        Ok(Self(s))
    }

    /// Returns the validated label slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn is_forbidden_label_char(ch: char) -> bool {
    ch.is_control() || matches!(ch, '<' | '>' | '&' | '"' | '\'' | '`')
}

impl fmt::Display for SafeLabelZh {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for SafeLabelZh {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_new(raw).map_err(de::Error::custom)
    }
}

/// Canonical UTC timestamp enforcing explicit timezone offsets on parse and millisecond `Z` format on output.
///
/// ## Time Semantics Invariant
/// - Naive timestamps (missing `Z` or `±HH:MM`) are rejected.
/// - RFC 3339 §4.3 unknown local offset `"-00:00"` is explicitly rejected (preserving `ctds_env_syn.py` policy).
/// - All valid offsets are normalized to UTC and formatted identically to `adapter.iso()` (`YYYY-MM-DDTHH:MM:SS.sssZ`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UtcTimestamp(DateTime<Utc>);

impl UtcTimestamp {
    /// Unix epoch origin (`1970-01-01T00:00:00.000Z`).
    pub const UNIX_EPOCH: Self = Self(DateTime::UNIX_EPOCH);

    /// Strict RFC 3339 parser rejecting naive timestamps and `"-00:00"`.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidTimestamp`] if `raw` lacks an explicit offset, uses `"-00:00"`,
    /// or is not a valid calendar/clock instant.
    pub fn parse_rfc3339_strict(raw: &str) -> Result<Self, TypesError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(TypesError::InvalidTimestamp {
                reason: "timestamp string is empty",
            });
        }
        if trimmed.ends_with("-00:00") {
            return Err(TypesError::InvalidTimestamp {
                reason: "RFC 3339 -00:00 unknown local offset is rejected",
            });
        }
        let fixed =
            DateTime::parse_from_rfc3339(trimmed).map_err(|_| TypesError::InvalidTimestamp {
                reason: "explicit RFC3339 timestamp with timezone required",
            })?;
        Ok(Self(fixed.with_timezone(&Utc)))
    }

    /// Constructs a `UtcTimestamp` from Unix epoch milliseconds.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidTimestamp`] if `millis` is out of representable `DateTime<Utc>` range.
    pub fn from_unix_millis(millis: i64) -> Result<Self, TypesError> {
        Utc.timestamp_millis_opt(millis)
            .single()
            .map(Self)
            .ok_or(TypesError::InvalidTimestamp {
                reason: "unix millisecond timestamp out of range",
            })
    }

    /// Constructs a `UtcTimestamp` from Unix epoch whole seconds.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidTimestamp`] if `secs` is out of representable `DateTime<Utc>` range.
    pub fn from_unix_secs(secs: i64) -> Result<Self, TypesError> {
        Utc.timestamp_opt(secs, 0)
            .single()
            .map(Self)
            .ok_or(TypesError::InvalidTimestamp {
                reason: "unix second timestamp out of range",
            })
    }

    /// Wraps an already-constructed `chrono::DateTime<Utc>`.
    #[must_use]
    pub const fn from_datetime_utc(dt: DateTime<Utc>) -> Self {
        Self(dt)
    }

    /// Returns the underlying `chrono::DateTime<Utc>`.
    #[must_use]
    pub const fn as_datetime_utc(self) -> DateTime<Utc> {
        self.0
    }

    /// Returns Unix epoch milliseconds.
    #[must_use]
    pub const fn as_unix_millis(self) -> i64 {
        self.0.timestamp_millis()
    }

    /// Returns Unix epoch whole seconds.
    #[must_use]
    pub const fn as_unix_secs(self) -> i64 {
        self.0.timestamp()
    }

    /// Formats as canonical `YYYY-MM-DDTHH:MM:SS.sssZ` (matching legacy `adapter.iso()`).
    #[must_use]
    pub fn to_rfc3339_millis_z(self) -> String {
        self.0.to_rfc3339_opts(SecondsFormat::Millis, true)
    }

    /// Adds a signed number of seconds, returning `None` on calendar overflow.
    #[must_use]
    pub fn checked_add_secs(self, delta_secs: i64) -> Option<Self> {
        let delta = chrono::TimeDelta::try_seconds(delta_secs)?;
        self.0.checked_add_signed(delta).map(Self)
    }

    /// Returns `self - earlier` in whole seconds (may be negative if `self < earlier`).
    #[must_use]
    pub const fn signed_secs_since(self, earlier: Self) -> i64 {
        self.0.timestamp().saturating_sub(earlier.0.timestamp())
    }

    /// Returns `self - earlier` in milliseconds.
    #[must_use]
    pub const fn signed_millis_since(self, earlier: Self) -> i64 {
        self.0
            .timestamp_millis()
            .saturating_sub(earlier.0.timestamp_millis())
    }
}

impl fmt::Display for UtcTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_rfc3339_millis_z())
    }
}

impl Serialize for UtcTimestamp {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_rfc3339_millis_z())
    }
}

impl<'de> Deserialize<'de> for UtcTimestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse_rfc3339_strict(&raw).map_err(de::Error::custom)
    }
}

/// Pure lexical validator ensuring an Eight Sleep endpoint uses `https://` on official `*.8slp.net`
/// or `8slp.net` without embedded userinfo credentials, backslashes, percent-encoding in host,
/// whitespace, query, or fragment.
///
/// Rejects WHATWG special-scheme backslash authority confusion (`https://evil.example\.8slp.net`)
/// so downstream `reqwest::Url` parsing always resolves to the exact same `*.8slp.net` host.
#[must_use]
pub fn is_official_8slp_https_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://") else {
        return false;
    };
    if rest.is_empty()
        || rest
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '?' | '#' | '\\'))
    {
        return false;
    }
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') || authority.contains('%') {
        return false;
    }
    let Some(host) = extract_host_without_port(authority) else {
        return false;
    };
    if !is_strict_dns_hostname(host) {
        return false;
    }
    let lower = host.to_ascii_lowercase();
    lower == "8slp.net" || (lower.ends_with(".8slp.net") && lower.len() > ".8slp.net".len())
}

/// Pure lexical validator for the AirGradient Cloud base URL (`https://api.airgradient.com`,
/// or `http://127.0.0.1[:port]` / `http://[::1][:port]` / `http://localhost[:port]` when
/// `allow_loopback_sandbox` is enabled).
#[must_use]
pub fn is_allowed_ag_cloud_base_url(url: &str, allow_loopback_sandbox: bool) -> bool {
    if url
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '\\' | '%'))
    {
        return false;
    }
    let trimmed = url.trim_end_matches('/');
    if trimmed == "https://api.airgradient.com" {
        return true;
    }
    if !allow_loopback_sandbox {
        return false;
    }
    let Some(rest) = trimmed.strip_prefix("http://") else {
        return false;
    };
    if rest.contains('/') || rest.contains('?') || rest.contains('#') || rest.contains('@') {
        return false;
    }
    match extract_host_without_port(rest) {
        Some(h) => h == "127.0.0.1" || h == "[::1]" || h.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

/// Validates a local AirGradient HTTP device `base_url` (`http://host[:port]` with no path/query/credentials,
/// strictly restricted to LAN/loopback/local-domain hosts and rejecting WHATWG `\` authority confusion
/// or cloud metadata `169.254.169.254` SSRF) and returns normalized `http://host[:port]/measures/current`.
///
/// # Errors
/// Returns [`TypesError::DisallowedUrl`] if the scheme is not `http`, credentials/path/query/fragment/backslash
/// are present, the authority/port is malformed, or the host is a public WAN / cloud metadata target.
pub fn validate_ag_local_http_base_url(base_url: &str) -> Result<String, TypesError> {
    if base_url
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '\\' | '%'))
    {
        return Err(TypesError::DisallowedUrl {
            reason:
                "base_url must not contain whitespace, control, backslash, or percent characters",
        });
    }
    let Some(rest) = base_url.strip_prefix("http://") else {
        return Err(TypesError::DisallowedUrl {
            reason: "base_url must start with http://",
        });
    };
    if rest.contains('?') || rest.contains('#') {
        return Err(TypesError::DisallowedUrl {
            reason: "base_url must not carry query or fragment",
        });
    }
    let (authority, path) = match rest.split_once('/') {
        Some((auth, trailing)) => {
            if !trailing.is_empty() {
                return Err(TypesError::DisallowedUrl {
                    reason: "base_url must not carry a sub-path",
                });
            }
            (auth, "/")
        }
        None => (rest, ""),
    };
    let _ = path;
    if authority.is_empty() || authority.contains('@') {
        return Err(TypesError::DisallowedUrl {
            reason: "base_url must have a valid host and must not carry credentials",
        });
    }
    let Some(host) = extract_host_without_port(authority) else {
        return Err(TypesError::DisallowedUrl {
            reason: "base_url host or port is invalid",
        });
    };
    if !is_allowed_ag_local_http_host(host) {
        return Err(TypesError::DisallowedUrl {
            reason: "base_url host must be a private LAN, loopback, or local mDNS/container host",
        });
    }
    Ok(format!("http://{authority}/measures/current"))
}

fn is_strict_dns_hostname(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 || host.starts_with('.') || host.ends_with('.') {
        return false;
    }
    let mut has_alpha = false;
    for label in host.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return false;
        }
        if label.bytes().any(|b| b.is_ascii_alphabetic()) {
            has_alpha = true;
        }
    }
    has_alpha
}

fn is_allowed_ag_local_http_host(host: &str) -> bool {
    use std::net::IpAddr;

    if let Some(inner_v6) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        let Ok(v6) = inner_v6.parse::<std::net::Ipv6Addr>() else {
            return false;
        };
        if let Some(mapped_v4) = v6.to_ipv4_mapped() {
            return is_allowed_local_ag_ipv4(mapped_v4);
        }
        if v6.is_unspecified() || v6.is_multicast() {
            return false;
        }
        let segs = v6.segments();
        if segs == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254] {
            return false;
        }
        let seg0 = segs[0];
        let is_ula = (seg0 & 0xfe00) == 0xfc00;
        let is_link_local = (seg0 & 0xffc0) == 0xfe80;
        return v6.is_loopback() || is_ula || is_link_local;
    }

    if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        let Ok(IpAddr::V4(v4)) = host.parse::<IpAddr>() else {
            return false;
        };
        return is_allowed_local_ag_ipv4(v4);
    }

    if host.is_empty() || host.len() > 253 || host.starts_with('.') || host.ends_with('.') {
        return false;
    }
    for label in host.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return false;
        }
    }
    let lower = host.to_ascii_lowercase();
    if !lower.contains('.') {
        return true;
    }
    lower.ends_with(".local")
        || lower.ends_with(".lan")
        || lower.ends_with(".home")
        || lower.ends_with(".arpa")
        || lower.ends_with(".internal")
        || lower.ends_with(".localhost")
}

fn is_allowed_local_ag_ipv4(v4: std::net::Ipv4Addr) -> bool {
    if v4.is_unspecified() || v4.is_broadcast() || v4.is_multicast() {
        return false;
    }
    if v4 == std::net::Ipv4Addr::new(169, 254, 169, 254) {
        return false;
    }
    let oct = v4.octets();
    let is_cgnat = oct[0] == 100 && (64..=127).contains(&oct[1]);
    let is_doc_placeholder = (oct[0] == 192 && oct[1] == 0 && oct[2] == 2)
        || (oct[0] == 198 && oct[1] == 51 && oct[2] == 100)
        || (oct[0] == 203 && oct[1] == 0 && oct[2] == 113);
    v4.is_loopback() || v4.is_private() || v4.is_link_local() || is_cgnat || is_doc_placeholder
}

fn extract_host_without_port(authority: &str) -> Option<&str> {
    if authority.starts_with('[') {
        let close = authority.find(']')?;
        let host = authority.get(..=close)?;
        if host.len() <= 2 {
            return None;
        }
        let remainder = authority.get(close + 1..)?;
        if remainder.is_empty() {
            return Some(host);
        }
        let port_str = remainder.strip_prefix(':')?;
        validate_port_str(port_str)?;
        Some(host)
    } else {
        match authority.split_once(':') {
            Some((host, port_str)) => {
                if host.is_empty() || port_str.contains(':') {
                    return None;
                }
                validate_port_str(port_str)?;
                Some(host)
            }
            None => (!authority.is_empty()).then_some(authority),
        }
    }
}

fn validate_port_str(port_str: &str) -> Option<u16> {
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let port = port_str.parse::<u16>().ok()?;
    (port >= 1).then_some(port)
}
