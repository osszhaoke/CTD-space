//! Mandatory browser security headers (`CSP`, `nosniff`, `DENY`, `no-referrer`, `no-store`)
//! and strict HTTP method gate (`GET`, `HEAD`, and loopback `/api/v1/admin/display-fields` `PATCH`).

use axum::extract::{Request, State};
use axum::http::{header, HeaderName, HeaderValue, Method};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use ctds_governance::authorize_loopback_admin;

use crate::error::HttpError;
use crate::extractors::{
    extract_peer_ip, extract_single_host_header, extract_single_origin_header, HttpAppState,
};

/// Strict Content-Security-Policy with zero `unsafe-inline`, zero `unsafe-eval`, and zero external origins.
pub const CSP_HEADER_VALUE: &str = "default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'";

/// Canonical path of the sole loopback-only administrative write endpoint.
pub const ADMIN_DISPLAY_FIELDS_PATH: &str = "/api/v1/admin/display-fields";

/// Outer HTTP middleware enforcing:
/// 1. Query-string-free debug tracing (`method` + `path` only);
/// 2. Strict HTTP verb allowlist (`GET`, `HEAD`, and `PATCH` only on `/api/v1/admin/display-fields`);
/// 3. Unconditional injection of all five security headers on every response (including errors).
pub async fn security_and_method_middleware(
    State(state): State<HttpAppState>,
    req: Request,
    next: Next,
) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    tracing::debug!(method = %method, path = %path, "ctds-http request");

    let mut resp = match &method {
        &Method::GET | &Method::HEAD => next.run(req).await,
        &Method::PATCH => {
            if path == ADMIN_DISPLAY_FIELDS_PATH {
                next.run(req).await
            } else {
                // Mirror `server.py::do_PATCH`: enforce loopback peer & Host check before returning 405
                let (parts, _body) = req.into_parts();
                match check_non_admin_patch_guard(&parts, &state) {
                    Ok(()) => HttpError::MethodNotAllowed.into_response(),
                    Err(err) => err.into_response(),
                }
            }
        }
        _ => HttpError::MethodNotAllowed.into_response(),
    };

    attach_security_headers(resp.headers_mut());
    resp
}

fn check_non_admin_patch_guard(
    parts: &axum::http::request::Parts,
    state: &HttpAppState,
) -> Result<(), HttpError> {
    let peer_ip = extract_peer_ip(parts)?;
    let host = extract_single_host_header(&parts.headers)?;
    let origin = extract_single_origin_header(&parts.headers)?;
    let _ = authorize_loopback_admin(&state.access_policy, peer_ip, host, origin)?;
    Ok(())
}

/// Inserts the five mandatory `SEC_HEADERS` (`server.py` parity) onto `headers`.
pub fn attach_security_headers(headers: &mut axum::http::HeaderMap) {
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP_HEADER_VALUE),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.remove(HeaderName::from_static("server"));
}
