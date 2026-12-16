//! Shared HTTP application state and unforgeable Axum capability extractors
//! (`ExtractReadCap`, `ExtractLoopbackAdminCap`).
//!
//! Every read route requires [`ExtractReadCap`] (wrapping [`ReadAccessCap`]), and the
//! loopback-only administrative `PATCH` route requires [`ExtractLoopbackAdminCap`]
//! (wrapping [`LoopbackAdminCap`]). Because `ctds-core` traits require `&ReadAccessCap`
//! and `&LoopbackAdminCap` in their method signatures, forgetting an access-control check
//! on any route fails at compile time.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::extract::{ConnectInfo, FromRequestParts};
use axum::http::request::Parts;
use axum::http::{header, HeaderMap};
use ctds_core::{AdminSettingsWriter, Clock, QueryService};
use ctds_governance::{
    authorize_loopback_admin, authorize_read_access, GovernanceError, HttpAccessPolicy,
    LoopbackAdminCap, ReadAccessCap,
};
use ctds_types::RoomId;

use crate::assets::StaticAssetSource;
use crate::error::HttpError;

/// Shared, immutable dependency container injected into Axum handlers via `State<HttpAppState>`.
///
/// Notice the strict DAG boundary: `HttpAppState` depends exclusively on `ctds-core`,
/// `ctds-governance`, and `ctds-types` traits/types — zero coupling to `ctds-storage`,
/// `ctds-connectors`, or `ctds-ledger`.
#[derive(Clone)]
pub struct HttpAppState {
    /// Transport-agnostic read-only query service.
    pub query: Arc<dyn QueryService>,
    /// Loopback-only display settings mutation port.
    pub admin_writer: Arc<dyn AdminSettingsWriter>,
    /// Injectable UTC clock (used to stamp `LOCAL_ADMIN_PATCH` updates).
    pub clock: Arc<dyn Clock>,
    /// Primary bound room identifier.
    pub room_id: RoomId,
    /// Immutable peer-IP / `Host` / `Origin` access policy.
    pub access_policy: Arc<HttpAccessPolicy>,
    /// Embedded or `--static-dir` overridden 4SEAS static asset provider.
    pub assets: StaticAssetSource,
}

impl std::fmt::Debug for HttpAppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpAppState")
            .field("room_id", &self.room_id)
            .field("access_policy", &self.access_policy)
            .field("assets", &self.assets)
            .finish_non_exhaustive()
    }
}

/// Extracts the direct TCP peer IP from `ConnectInfo<SocketAddr>`.
///
/// Never consults `X-Forwarded-For` or `Forwarded` headers (fail-closed against header spoofing).
pub(crate) fn extract_peer_ip(parts: &Parts) -> Result<IpAddr, HttpError> {
    parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip())
        .ok_or(HttpError::MissingPeerConnectInfo)
}

/// Extracts at most one valid UTF-8 `Host` header, failing closed with `421 HOST_NOT_ALLOWED`
/// if multiple `Host` headers or non-UTF-8 bytes are present.
pub(crate) fn extract_single_host_header(headers: &HeaderMap) -> Result<Option<&str>, HttpError> {
    let mut iter = headers.get_all(header::HOST).iter();
    let Some(first) = iter.next() else {
        return Ok(None);
    };
    if iter.next().is_some() {
        return Err(HttpError::Governance(GovernanceError::HostNotAllowed));
    }
    let s = first
        .to_str()
        .map_err(|_| HttpError::Governance(GovernanceError::HostNotAllowed))?;
    Ok(Some(s))
}

/// Extracts an optional `Origin` header, failing closed with `403 ORIGIN_NOT_ALLOWED` if
/// multiple `Origin` headers or non-UTF-8 bytes are present.
pub(crate) fn extract_single_origin_header(headers: &HeaderMap) -> Result<Option<&str>, HttpError> {
    let mut iter = headers.get_all(header::ORIGIN).iter();
    let Some(first) = iter.next() else {
        return Ok(None);
    };
    if iter.next().is_some() {
        return Err(HttpError::Governance(GovernanceError::OriginNotAllowed));
    }
    let s = first
        .to_str()
        .map_err(|_| HttpError::Governance(GovernanceError::OriginNotAllowed))?;
    Ok(Some(s))
}

/// Axum request-parts extractor that verifies peer IP and `Host` header and mints a [`ReadAccessCap`].
#[derive(Debug, Clone, Copy)]
pub struct ExtractReadCap(pub ReadAccessCap);

impl FromRequestParts<HttpAppState> for ExtractReadCap {
    type Rejection = HttpError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &HttpAppState,
    ) -> Result<Self, Self::Rejection> {
        let peer_ip = extract_peer_ip(parts)?;
        let host = extract_single_host_header(&parts.headers)?;
        let cap = authorize_read_access(&state.access_policy, peer_ip, host)?;
        Ok(Self(cap))
    }
}

/// Axum request-parts extractor that enforces strict host-loopback peer IP (`allow_lan = false`),
/// `Host`, and `Origin` checks and mints a [`LoopbackAdminCap`].
#[derive(Debug, Clone, Copy)]
pub struct ExtractLoopbackAdminCap(pub LoopbackAdminCap);

impl FromRequestParts<HttpAppState> for ExtractLoopbackAdminCap {
    type Rejection = HttpError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &HttpAppState,
    ) -> Result<Self, Self::Rejection> {
        let peer_ip = extract_peer_ip(parts)?;
        let host = extract_single_host_header(&parts.headers)?;
        let origin = extract_single_origin_header(&parts.headers)?;
        let cap = authorize_loopback_admin(&state.access_policy, peer_ip, host, origin)?;
        Ok(Self(cap))
    }
}
