//! Structured HTTP error hierarchy (`thiserror`) and exact JSON response mapping.
//!
//! Preserves 100% status-code and JSON error-code parity with legacy `server.py` and the
//! PTDS P0 `ctds.env-window/0.1-draft` contract while never leaking internal storage paths
//! or exception tracebacks to HTTP clients.

use std::net::SocketAddr;

use axum::body::Body;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use ctds_core::CoreError;
use ctds_governance::GovernanceError;
use serde::Serialize;
use thiserror::Error;

/// Exact UTF-8 JSON `Content-Type` header emitted on all API and error responses.
pub const JSON_UTF8_CONTENT_TYPE: &str = "application/json; charset=utf-8";

#[derive(Debug, Serialize)]
struct ErrorEnvelope<'a> {
    error: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<&'a str>,
}

/// Northbound HTTP boundary and server lifecycle error.
#[derive(Debug, Error)]
pub enum HttpError {
    /// Domain core query or validation error.
    #[error(transparent)]
    Core(#[from] CoreError),

    /// Governance access-control or display-patch policy rejection.
    #[error(transparent)]
    Governance(#[from] GovernanceError),

    /// Unknown HTTP path outside `/api/v1/rooms/*` (`HTTP 404 NOT_FOUND`).
    #[error("NOT_FOUND")]
    NotFound,

    /// Unmatched path under `/api/v1/rooms/*` (`HTTP 404 ROOM_NOT_FOUND`).
    #[error("ROOM_NOT_FOUND")]
    RoomNotFound,

    /// Disallowed HTTP method (`POST`, `PUT`, `DELETE`, `OPTIONS`, or non-admin `PATCH`) (`HTTP 405 METHOD_NOT_ALLOWED`).
    #[error("METHOD_NOT_ALLOWED")]
    MethodNotAllowed,

    /// Missing or non-`application/json` `Content-Type` on `PATCH` (`HTTP 415 JSON_REQUIRED`).
    #[error("JSON_REQUIRED")]
    JsonRequired,

    /// Empty or `> 16384`-byte `PATCH` body (`HTTP 413 BODY_SIZE`).
    #[error("BODY_SIZE")]
    BodySize,

    /// Malformed or schema-violating `PATCH /api/v1/admin/display-fields` JSON (`HTTP 400 INVALID_FIELDS`).
    #[error("INVALID_FIELDS: {detail}")]
    InvalidFields {
        /// Safe client-facing validation rejection summary.
        detail: String,
    },

    /// Missing `ConnectInfo<SocketAddr>` peer socket metadata (`HTTP 403 LOOPBACK_ONLY` fail-closed).
    #[error("LOOPBACK_ONLY: missing peer socket ConnectInfo")]
    MissingPeerConnectInfo,

    /// Override `--static-dir` asset file missing or unsafe (symlink / directory / read error).
    #[error("static asset error for `{asset}`: {reason}")]
    StaticAssetUnavailable {
        /// Canonical static filename (`"preview.html"`, etc.).
        asset: &'static str,
        /// Safe error description.
        reason: String,
    },

    /// TCP listener bind failure during server startup.
    #[error("failed to bind HTTP server on `{addr}`: {reason}")]
    BindFailed {
        /// Requested bind socket address.
        addr: SocketAddr,
        /// OS error description.
        reason: String,
    },
}

impl HttpError {
    /// Maps this error to `(StatusCode, canonical_error_code, optional_safe_detail)`.
    #[must_use]
    pub fn wire_parts(&self) -> (StatusCode, &'static str, Option<&str>) {
        match self {
            Self::Governance(gov) | Self::Core(CoreError::Governance(gov)) => map_governance(gov),
            Self::Core(core) => match core {
                CoreError::RoomNotFound(_) => (StatusCode::NOT_FOUND, "ROOM_NOT_FOUND", None),
                CoreError::MetricNotAllowed(_) => {
                    (StatusCode::BAD_REQUEST, "METRIC_NOT_ALLOWED", None)
                }
                CoreError::InvalidHours(_) => (StatusCode::BAD_REQUEST, "INVALID_HOURS", None),
                CoreError::InvalidRange(_) => (StatusCode::BAD_REQUEST, "INVALID_RANGE", None),
                CoreError::InvalidWindowParams { detail } => (
                    StatusCode::BAD_REQUEST,
                    "INVALID_PARAMS",
                    Some(detail.as_str()),
                ),
                CoreError::WindowTooLarge => (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "WINDOW_TOO_LARGE",
                    Some("Query window cannot exceed 2 hours."),
                ),
                CoreError::WindowInFuture => (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "WINDOW_IN_FUTURE",
                    Some("end_at cannot be in the future."),
                ),
                CoreError::Governance(gov) => map_governance(gov),
                CoreError::Types(_)
                | CoreError::Ledger(_)
                | CoreError::ConfigInvalid { .. }
                | CoreError::Storage(_) => {
                    tracing::error!(error = %core, "northbound HTTP query failed internally");
                    (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL", None)
                }
            },
            Self::NotFound => (StatusCode::NOT_FOUND, "NOT_FOUND", None),
            Self::RoomNotFound => (StatusCode::NOT_FOUND, "ROOM_NOT_FOUND", None),
            Self::MethodNotAllowed => (StatusCode::METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED", None),
            Self::JsonRequired => (StatusCode::UNSUPPORTED_MEDIA_TYPE, "JSON_REQUIRED", None),
            Self::BodySize => (StatusCode::PAYLOAD_TOO_LARGE, "BODY_SIZE", None),
            Self::InvalidFields { detail } => (
                StatusCode::BAD_REQUEST,
                "INVALID_FIELDS",
                Some(detail.as_str()),
            ),
            Self::MissingPeerConnectInfo => (StatusCode::FORBIDDEN, "LOOPBACK_ONLY", None),
            Self::StaticAssetUnavailable { asset, reason } => {
                tracing::error!(asset, reason = %reason, "static UI asset unavailable in override directory");
                (StatusCode::NOT_FOUND, "NOT_FOUND", None)
            }
            Self::BindFailed { .. } => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL", None),
        }
    }
}

fn map_governance(gov: &GovernanceError) -> (StatusCode, &'static str, Option<&str>) {
    match gov {
        GovernanceError::LoopbackOnly { .. } => (StatusCode::FORBIDDEN, "LOOPBACK_ONLY", None),
        GovernanceError::HostNotAllowed => {
            (StatusCode::MISDIRECTED_REQUEST, "HOST_NOT_ALLOWED", None)
        }
        GovernanceError::OriginNotAllowed => (StatusCode::FORBIDDEN, "ORIGIN_NOT_ALLOWED", None),
        GovernanceError::InvalidDisplayFieldsPatch { detail } => (
            StatusCode::BAD_REQUEST,
            "INVALID_FIELDS",
            Some(detail.as_str()),
        ),
        _ => {
            tracing::error!(error = %gov, "unexpected governance error on HTTP route");
            (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL", None)
        }
    }
}

impl From<ctds_types::TypesError> for HttpError {
    fn from(err: ctds_types::TypesError) -> Self {
        Self::Core(CoreError::Types(err))
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let (status, code, detail) = self.wire_parts();
        let payload = ErrorEnvelope {
            error: code,
            detail,
        };
        let bytes =
            serde_json::to_vec(&payload).unwrap_or_else(|_| br#"{"error":"INTERNAL"}"#.to_vec());
        let mut resp = Response::new(Body::from(bytes));
        *resp.status_mut() = status;
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(JSON_UTF8_CONTENT_TYPE),
        );
        resp
    }
}
