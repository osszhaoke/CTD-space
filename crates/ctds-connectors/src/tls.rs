//! Pure-Rust TLS (`rustls` + OS native root store, zero OpenSSL) HTTP client builders and
//! streaming size-bounded response reader.
//!
//! Permanently eliminates the legacy macOS `python.org` missing-OpenSSL-root-certificate failure
//! mode (`adapter.get_ssl_context` fallback hacks).

use std::time::Duration;

use reqwest::redirect::Policy;
use reqwest::{Client, Response};

use crate::error::ConnectorError;

/// Default `User-Agent` header sent on read-only CTDS HTTP probes.
pub const CTDS_READONLY_USER_AGENT: &str = "ctds-readonly/0.2";

/// Result of reading an HTTP response stream with a hard upper byte ceiling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundedBodyOutcome {
    /// Complete response body within `max_bytes`.
    Bytes(Vec<u8>),
    /// Stream exceeded `max_bytes` and was aborted immediately without buffering the rest.
    TooLarge,
}

/// Builds a strictly read-only LAN HTTP client (`no_proxy`, `Policy::none()` refusing all redirects,
/// and bounded connect/total timeout) for local AirGradient probes (`adapter._OPENER` parity).
///
/// # Errors
/// Returns [`ConnectorError::Transport`] if the underlying `reqwest` client fails to initialize.
pub fn build_lan_readonly_http_client(timeout: Duration) -> Result<Client, ConnectorError> {
    Client::builder()
        .user_agent(CTDS_READONLY_USER_AGENT)
        .redirect(Policy::none())
        .no_proxy()
        .connect_timeout(timeout)
        .timeout(timeout)
        .pool_max_idle_per_host(2)
        .build()
        .map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: format!("failed to build LAN HTTP client: {e}"),
        })
}

/// Builds a pure-Rust `rustls` HTTPS client (verifying against macOS/Linux native OS root certificates,
/// refusing all redirects, supporting `gzip`) for cloud backfill and bed microenvironment endpoints.
///
/// When `allow_http_sandbox` is `false`, `https_only(true)` is enforced at the transport layer.
///
/// # Errors
/// Returns [`ConnectorError::Transport`] if TLS root initialization fails.
pub fn build_external_https_client(
    timeout: Duration,
    allow_http_sandbox: bool,
) -> Result<Client, ConnectorError> {
    Client::builder()
        .user_agent(CTDS_READONLY_USER_AGENT)
        .redirect(Policy::none())
        .https_only(!allow_http_sandbox)
        .connect_timeout(timeout)
        .timeout(timeout)
        .pool_max_idle_per_host(4)
        .build()
        .map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: format!("failed to build rustls HTTPS client: {e}"),
        })
}

/// Reads a [`Response`] body chunk-by-chunk up to `max_bytes`, aborting immediately if total bytes
/// exceed `max_bytes` (`adapter.fetch` `resp.read(max_bytes + 1)` OOM-prevention parity).
///
/// # Errors
/// Returns [`ConnectorError::Transport`] (`"TIMEOUT"` or `"NO_CONNECTION"`) if body streaming fails.
pub async fn read_bounded_body(
    mut resp: Response,
    max_bytes: usize,
) -> Result<BoundedBodyOutcome, ConnectorError> {
    if let Some(content_len) = resp.content_length() {
        if content_len > (max_bytes as u64) {
            return Ok(BoundedBodyOutcome::TooLarge);
        }
    }

    let mut buf = Vec::with_capacity(max_bytes.min(8_192));
    while let Some(chunk) = resp.chunk().await.map_err(classify_reqwest_error)? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Ok(BoundedBodyOutcome::TooLarge);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(BoundedBodyOutcome::Bytes(buf))
}

/// Maps a `reqwest::Error` into [`ConnectorError::Transport`] with exact legacy outcome codes
/// (`"TIMEOUT"`, `"REDIRECT_REFUSED"`, `"NO_CONNECTION"`).
pub fn classify_reqwest_error(err: reqwest::Error) -> ConnectorError {
    let outcome_code = if err.is_timeout() {
        "TIMEOUT"
    } else if err.is_redirect() {
        "REDIRECT_REFUSED"
    } else {
        "NO_CONNECTION"
    };
    ConnectorError::Transport {
        outcome_code,
        detail: err.without_url().to_string(),
    }
}

/// Parses an HTTP `Retry-After` delta-seconds header if valid and positive.
#[must_use]
pub fn parse_retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let val = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let secs = val.trim().parse::<u64>().ok()?;
    (secs > 0).then(|| Duration::from_secs(secs))
}
