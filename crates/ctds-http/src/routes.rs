//! Northbound Axum HTTP route handlers covering all C01 cockpit APIs, loopback admin
//! display-field configuration, PTDS P0 `/api/v1/environment/window`, and 4SEAS static UI assets.

use axum::body::{to_bytes, Body};
use axum::extract::{Path, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::Response;
use ctds_core::{
    AdminDisplayFieldsDto, CoreError, EnvWindowQuery, SeriesQuery, SeriesRangeKey,
    SeriesWindowSelector, HISTORY_MAX_HOURS,
};
use ctds_governance::{validate_display_fields_patch, ReadAccessCap};
use ctds_types::{DisplayFieldSetting, DisplayOrder, MetricId, SafeLabelZh};
use serde::{Deserialize, Serialize};

use crate::assets::{resolve_static_route, StaticAssetId};
use crate::error::{HttpError, JSON_UTF8_CONTENT_TYPE};
use crate::extractors::{ExtractLoopbackAdminCap, ExtractReadCap, HttpAppState};

/// Maximum permitted body size in bytes for `PATCH /api/v1/admin/display-fields` (`server.py::MAX_BODY = 16384`).
pub const MAX_ADMIN_PATCH_BODY_BYTES: usize = 16_384;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdminPatchPayloadWire {
    fields: Vec<AdminPatchItemWire>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdminPatchItemWire {
    metric_id: String,
    enabled: bool,
    display_order: u8,
    label_zh: String,
}

/// Serializes `payload` as UTF-8 JSON with `Content-Type: application/json; charset=utf-8`.
///
/// # Errors
/// Returns [`HttpError`] (`500 INTERNAL`) if JSON serialization fails.
pub fn json_response<T: Serialize>(status: StatusCode, payload: &T) -> Result<Response, HttpError> {
    let bytes = serde_json::to_vec(payload)
        .map_err(|e| HttpError::Core(CoreError::Storage(format!("json encode failed: {e}"))))?;
    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(JSON_UTF8_CONTENT_TYPE),
    );
    Ok(resp)
}

/// Offloads synchronous domain/storage operations onto Tokio's dedicated blocking threadpool so
/// async HTTP/MQTT worker threads never stall on SQLite page reads or `fsync` writes.
async fn run_blocking_http<T, F>(op: F) -> Result<T, HttpError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, HttpError> + Send + 'static,
{
    tokio::task::spawn_blocking(op).await.map_err(|e| {
        HttpError::Core(CoreError::Storage(format!("blocking task join error: {e}")))
    })?
}

/// `GET /healthz` — process liveness endpoint.
///
/// # Errors
/// Returns [`HttpError`] only if JSON encoding fails.
pub async fn get_healthz(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
) -> Result<Response, HttpError> {
    let dto = state.query.health(&cap);
    json_response(StatusCode::OK, &dto)
}

/// `GET /readyz` — primary source registration readiness (`200` when `ACTIVE`, `503` otherwise).
///
/// # Errors
/// Returns [`HttpError`] on storage query failure.
pub async fn get_readyz(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
) -> Result<Response, HttpError> {
    let query = std::sync::Arc::clone(&state.query);
    let dto = run_blocking_http(move || Ok(query.readiness(&cap)?)).await?;
    let status = if dto.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    json_response(status, &dto)
}

/// `GET /api/v1/rooms` — registered room inventory.
///
/// # Errors
/// Returns [`HttpError`] only if JSON encoding fails.
pub async fn get_rooms(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
) -> Result<Response, HttpError> {
    let dto = state.query.rooms(&cap);
    json_response(StatusCode::OK, &dto)
}

/// `GET /api/v1/rooms/{room_id}/display` — primary 4SEAS room cockpit projection.
///
/// # Errors
/// Returns `404 ROOM_NOT_FOUND` for unknown rooms or `500 INTERNAL` on storage error.
pub async fn get_room_display(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
    Path(room_id): Path<String>,
) -> Result<Response, HttpError> {
    let query = std::sync::Arc::clone(&state.query);
    let dto = run_blocking_http(move || Ok(query.room_display(&cap, &room_id)?)).await?;
    json_response(StatusCode::OK, &dto)
}

/// `GET /api/v1/rooms/{room_id}/series` — historical metric time-series (`?hours=1..24` or `?range=24h|7d|30d|all`).
///
/// # Errors
/// Returns `404 ROOM_NOT_FOUND`, `400 INVALID_RANGE`, `400 INVALID_HOURS`, or `400 METRIC_NOT_ALLOWED`.
pub async fn get_room_series(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
    Path(room_id): Path<String>,
    RawQuery(raw_query): RawQuery,
) -> Result<Response, HttpError> {
    let active_room = state.query.rooms(&cap).room_id;
    if room_id != active_room.as_str() {
        return Err(HttpError::RoomNotFound);
    }
    let pairs = parse_query_pairs(raw_query.as_deref());
    let metric_raw = first_query_value(&pairs, "metric").unwrap_or("").to_owned();

    let selector = if let Some(range_raw) = first_query_value(&pairs, "range") {
        let rk = SeriesRangeKey::parse(range_raw)?;
        SeriesWindowSelector::Range(rk)
    } else {
        let hours_raw = first_query_value(&pairs, "hours").unwrap_or("24");
        let hours = parse_hours_strict(hours_raw)?;
        SeriesWindowSelector::Hours(hours)
    };

    let query = std::sync::Arc::clone(&state.query);
    let sq = SeriesQuery {
        metric_raw,
        selector,
    };
    let dto = run_blocking_http(move || Ok(query.metric_series(&cap, &room_id, sq)?)).await?;
    json_response(StatusCode::OK, &dto)
}

/// `GET /api/v1/rooms/{room_id}/timeline` — 24-hour nearest-neighbor hourly playback timeline.
///
/// # Errors
/// Returns `404 ROOM_NOT_FOUND` or `400 INVALID_HOURS`.
pub async fn get_room_timeline(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
    Path(room_id): Path<String>,
    RawQuery(raw_query): RawQuery,
) -> Result<Response, HttpError> {
    let active_room = state.query.rooms(&cap).room_id;
    if room_id != active_room.as_str() {
        return Err(HttpError::RoomNotFound);
    }
    let pairs = parse_query_pairs(raw_query.as_deref());
    let hours_raw = first_query_value(&pairs, "hours").unwrap_or("24");
    let hours = parse_hours_strict(hours_raw)?;
    let query = std::sync::Arc::clone(&state.query);
    let dto = run_blocking_http(move || Ok(query.room_timeline(&cap, &room_id, hours)?)).await?;
    json_response(StatusCode::OK, &dto)
}

/// `GET /api/v1/sources/capabilities` — metric catalog and non-biometric `"pod5"` compatibility descriptor.
///
/// # Errors
/// Returns [`HttpError`] on storage query failure.
pub async fn get_capabilities(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
) -> Result<Response, HttpError> {
    let query = std::sync::Arc::clone(&state.query);
    let dto = run_blocking_http(move || Ok(query.capabilities(&cap)?)).await?;
    json_response(StatusCode::OK, &dto)
}

/// `GET /api/v1/admin/display-fields` — current room display field settings and revision.
///
/// # Errors
/// Returns [`HttpError`] on storage query failure.
pub async fn get_admin_display_fields(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
) -> Result<Response, HttpError> {
    let query = std::sync::Arc::clone(&state.query);
    let dto = run_blocking_http(move || Ok(query.admin_display_fields(&cap)?)).await?;
    json_response(StatusCode::OK, &dto)
}

/// `PATCH /api/v1/admin/display-fields` — loopback-only atomic replacement of allowlisted AirGradient display fields.
///
/// Enforces:
/// 1. [`ExtractLoopbackAdminCap`] (`allow_lan = false` host-loopback peer + `Host` + `Origin`);
/// 2. `Content-Type: application/json` (`415 JSON_REQUIRED`);
/// 3. `0 < body.len() <= 16_384` (`413 BODY_SIZE`);
/// 4. Strict `#[serde(deny_unknown_fields)]` JSON + `validate_display_fields_patch` (`400 INVALID_FIELDS`);
/// 5. Capability-gated [`ctds_core::AdminSettingsWriter::save_display_settings`].
///
/// # Errors
/// Returns `415`, `413`, `400`, or `500` [`HttpError`].
pub async fn patch_admin_display_fields(
    ExtractLoopbackAdminCap(admin_cap): ExtractLoopbackAdminCap,
    State(state): State<HttpAppState>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, HttpError> {
    ensure_json_content_type(&headers)?;
    validate_declared_content_length(&headers)?;

    let raw_bytes = to_bytes(body, MAX_ADMIN_PATCH_BODY_BYTES + 1)
        .await
        .map_err(|_| HttpError::BodySize)?;
    if raw_bytes.is_empty() || raw_bytes.len() > MAX_ADMIN_PATCH_BODY_BYTES {
        return Err(HttpError::BodySize);
    }

    let settings = parse_and_validate_display_patch(&raw_bytes)?;
    let now = state.clock.now_utc();
    let admin_writer = std::sync::Arc::clone(&state.admin_writer);
    let query = std::sync::Arc::clone(&state.query);
    let resp_dto = run_blocking_http(move || {
        let active_room = query.rooms(&ReadAccessCap::local_in_process()).room_id;
        let new_rev =
            admin_writer.save_display_settings(&admin_cap, &active_room, settings, now)?;
        let refreshed = query.admin_display_fields(&ReadAccessCap::local_in_process())?;
        Ok(AdminDisplayFieldsDto {
            room_id: None,
            config_revision: new_rev,
            fields: refreshed.fields,
        })
    })
    .await?;
    json_response(StatusCode::OK, &resp_dto)
}

/// `GET /api/v1/environment/window` — PTDS P0 cross-space half-open `[start_at, end_at)` interop endpoint.
///
/// # Errors
/// Returns `400 INVALID_PARAMS`, `422 WINDOW_TOO_LARGE`, `422 WINDOW_IN_FUTURE`, or `500 INTERNAL`.
pub async fn get_environment_window(
    ExtractReadCap(cap): ExtractReadCap,
    State(state): State<HttpAppState>,
    RawQuery(raw_query): RawQuery,
) -> Result<Response, HttpError> {
    let pairs = parse_query_pairs(raw_query.as_deref());
    let env_query = EnvWindowQuery {
        source_id: first_query_value(&pairs, "source_id").map(str::to_owned),
        start_at: first_query_value(&pairs, "start_at").map(str::to_owned),
        end_at: first_query_value(&pairs, "end_at").map(str::to_owned),
    };
    let query = std::sync::Arc::clone(&state.query);
    let dto = run_blocking_http(move || Ok(query.environment_window(&cap, env_query)?)).await?;
    json_response(StatusCode::OK, &dto)
}

/// Serves one of the seven allowlisted 4SEAS static UI routes (`/`, `/preview`, `/preview.html`,
/// `/static/preview.css`, `/static/preview.js`, `/admin`, `/static/admin.js`).
///
/// # Errors
/// Returns `404 NOT_FOUND` if the path is not allowlisted or if `--static-dir` fails validation.
pub async fn get_static_ui(
    ExtractReadCap(_cap): ExtractReadCap,
    State(state): State<HttpAppState>,
    uri: Uri,
) -> Result<Response, HttpError> {
    let asset = resolve_static_route(uri.path()).ok_or(HttpError::NotFound)?;
    serve_static_asset(&state, asset)
}

/// Fallback handler for unmatched `GET` / `HEAD` paths: enforces `ExtractReadCap` first, then
/// returns `404 ROOM_NOT_FOUND` under `/api/v1/rooms/*` and `404 NOT_FOUND` everywhere else.
///
/// # Errors
/// Always returns `403`, `421`, or `404` [`HttpError`].
pub async fn get_fallback_not_found(
    ExtractReadCap(_cap): ExtractReadCap,
    uri: Uri,
) -> Result<Response, HttpError> {
    if uri.path().starts_with("/api/v1/rooms/") {
        Err(HttpError::RoomNotFound)
    } else {
        Err(HttpError::NotFound)
    }
}

fn serve_static_asset(state: &HttpAppState, asset: StaticAssetId) -> Result<Response, HttpError> {
    let bytes = state.assets.load_bytes(asset)?;
    let body = match bytes {
        std::borrow::Cow::Borrowed(static_slice) => Body::from(static_slice),
        std::borrow::Cow::Owned(vec) => Body::from(vec),
    };
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(asset.content_type()),
    );
    Ok(resp)
}

fn ensure_json_content_type(headers: &HeaderMap) -> Result<(), HttpError> {
    let mut iter = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(first) = iter.next() else {
        return Err(HttpError::JsonRequired);
    };
    if iter.next().is_some() {
        return Err(HttpError::JsonRequired);
    }
    let raw = first.to_str().map_err(|_| HttpError::JsonRequired)?;
    let media_type = raw.split(';').next().unwrap_or("").trim();
    if media_type.eq_ignore_ascii_case("application/json") {
        Ok(())
    } else {
        Err(HttpError::JsonRequired)
    }
}

fn validate_declared_content_length(headers: &HeaderMap) -> Result<(), HttpError> {
    if let Some(cl_val) = headers.get(header::CONTENT_LENGTH) {
        let s = cl_val.to_str().map_err(|_| HttpError::BodySize)?;
        let len: usize = s.trim().parse().map_err(|_| HttpError::BodySize)?;
        if len == 0 || len > MAX_ADMIN_PATCH_BODY_BYTES {
            return Err(HttpError::BodySize);
        }
    }
    Ok(())
}

fn parse_and_validate_display_patch(
    raw_bytes: &[u8],
) -> Result<Vec<DisplayFieldSetting>, HttpError> {
    let wire: AdminPatchPayloadWire =
        serde_json::from_slice(raw_bytes).map_err(|e| HttpError::InvalidFields {
            detail: e.to_string(),
        })?;

    let mut out = Vec::with_capacity(wire.fields.len());
    for item in wire.fields {
        let metric_id =
            MetricId::from_wire_id(&item.metric_id).map_err(|e| HttpError::InvalidFields {
                detail: e.to_string(),
            })?;
        let display_order =
            DisplayOrder::try_new(item.display_order).map_err(|e| HttpError::InvalidFields {
                detail: e.to_string(),
            })?;
        let label_zh =
            SafeLabelZh::try_new(&item.label_zh).map_err(|e| HttpError::InvalidFields {
                detail: e.to_string(),
            })?;
        out.push(DisplayFieldSetting {
            metric_id,
            enabled: item.enabled,
            display_order,
            label_zh,
        });
    }

    validate_display_fields_patch(&out)?;
    Ok(out)
}

fn parse_hours_strict(raw: &str) -> Result<u8, HttpError> {
    if raw.is_empty() || raw.len() > 2 || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(HttpError::Core(CoreError::InvalidHours(raw.to_owned())));
    }
    let hours: u8 = raw
        .parse()
        .map_err(|_| HttpError::Core(CoreError::InvalidHours(raw.to_owned())))?;
    if !(1..=HISTORY_MAX_HOURS).contains(&hours) {
        return Err(HttpError::Core(CoreError::InvalidHours(raw.to_owned())));
    }
    Ok(hours)
}

fn first_query_value<'a>(pairs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

fn parse_query_pairs(raw_query: Option<&str>) -> Vec<(String, String)> {
    let Some(q) = raw_query else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for segment in q.split('&') {
        if segment.is_empty() {
            continue;
        }
        let (k_raw, v_raw) = match segment.split_once('=') {
            Some((k, v)) => (k, v),
            None => (segment, ""),
        };
        out.push((percent_decode_lossy(k_raw), percent_decode_lossy(v_raw)));
    }
    out
}

fn percent_decode_lossy(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0usize;
    while let Some(&b) = bytes.get(idx) {
        if b == b'+' {
            out.push(b' ');
            idx += 1;
        } else if b == b'%' {
            let hi = bytes.get(idx + 1).copied().and_then(hex_nibble);
            let lo = bytes.get(idx + 2).copied().and_then(hex_nibble);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push((h << 4) | l);
                idx += 3;
            } else {
                out.push(b'%');
                idx += 1;
            }
        } else {
            out.push(b);
            idx += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
