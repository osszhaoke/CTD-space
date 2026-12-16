//! # `ctds-http` (Tier 3 — Northbound Read-Only HTTP API & Embedded 4SEAS Cockpit)
//!
//! Northbound Axum HTTP surface enforcing Host/Origin/CSP boundaries and compile-time capability
//! extractors over `ctds-core` query and admin traits.
//!
//! ## Domain Invariants
//! 1. **Peer Tier Isolation**: `ctds-http` has zero dependency edges to `ctds-storage`,
//!    `ctds-connectors`, or `ctds-ledger`.
//! 2. **Compile-Time Access Control**: Read routes extract [`ExtractReadCap`]; loopback-only
//!    display settings writes extract [`ExtractLoopbackAdminCap`].
//! 3. **Strict Browser Hardening**: Every response carries `Content-Security-Policy` without
//!    `unsafe-inline`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`,
//!    `Referrer-Policy: no-referrer`, and `Cache-Control: no-store`.

#![deny(unsafe_code)]

pub mod assets;
pub mod error;
pub mod extractors;
pub mod middleware;
pub mod routes;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::DefaultBodyLimit;
use axum::middleware::from_fn_with_state;
use axum::routing::get;
use axum::Router;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub use assets::{resolve_static_route, StaticAssetId, StaticAssetSource};
pub use error::{HttpError, JSON_UTF8_CONTENT_TYPE};
pub use extractors::{ExtractLoopbackAdminCap, ExtractReadCap, HttpAppState};
pub use middleware::{
    attach_security_headers, security_and_method_middleware, ADMIN_DISPLAY_FIELDS_PATH,
    CSP_HEADER_VALUE,
};
pub use routes::{json_response, MAX_ADMIN_PATCH_BODY_BYTES};

/// Architectural DAG tier of `ctds-http`.
pub const DAG_TIER: u8 = 3;

/// Default local bind port for the CTDS northbound HTTP service.
pub const DEFAULT_HTTP_PORT: u16 = 8765;

/// Verifies that `ctds-http` sits strictly above `ctds-core`, `ctds-governance`, and `ctds-types`.
#[must_use]
pub const fn verify_dag_order() -> bool {
    DAG_TIER > ctds_core::DAG_TIER
        && DAG_TIER > ctds_governance::DAG_TIER
        && DAG_TIER > ctds_types::DAG_TIER
}

/// Builds the complete northbound Axum [`Router`] wired with [`security_and_method_middleware`]
/// and capability-gated handlers.
pub fn build_router(state: HttpAppState) -> Router {
    Router::new()
        .route("/healthz", get(routes::get_healthz))
        .route("/readyz", get(routes::get_readyz))
        .route("/api/v1/rooms", get(routes::get_rooms))
        .route(
            "/api/v1/rooms/{room_id}/display",
            get(routes::get_room_display),
        )
        .route(
            "/api/v1/rooms/{room_id}/series",
            get(routes::get_room_series),
        )
        .route(
            "/api/v1/rooms/{room_id}/timeline",
            get(routes::get_room_timeline),
        )
        .route(
            "/api/v1/sources/capabilities",
            get(routes::get_capabilities),
        )
        .route(
            ADMIN_DISPLAY_FIELDS_PATH,
            get(routes::get_admin_display_fields).patch(routes::patch_admin_display_fields),
        )
        .route(
            "/api/v1/environment/window",
            get(routes::get_environment_window),
        )
        .route("/", get(routes::get_static_ui))
        .route("/preview", get(routes::get_static_ui))
        .route("/preview.html", get(routes::get_static_ui))
        .route("/static/preview.css", get(routes::get_static_ui))
        .route("/static/preview.js", get(routes::get_static_ui))
        .route("/admin", get(routes::get_static_ui))
        .route("/static/admin.js", get(routes::get_static_ui))
        .fallback(get(routes::get_fallback_not_found))
        .layer(DefaultBodyLimit::disable())
        .layer(from_fn_with_state(
            state.clone(),
            security_and_method_middleware,
        ))
        .with_state(state)
}

/// Handle to a running background northbound Axum HTTP server.
pub struct HttpServerHandle {
    local_addr: SocketAddr,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl std::fmt::Debug for HttpServerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpServerHandle")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

impl HttpServerHandle {
    /// Returns the actual bound TCP socket address (resolving ephemeral port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Signals graceful HTTP server shutdown and awaits listener completion.
    pub async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.task.await;
    }
}

/// Binds `bind_addr` and spawns the northbound HTTP server with `ConnectInfo<SocketAddr>`
/// peer extraction and graceful shutdown.
///
/// If `state.access_policy.listen_port == 0` (ephemeral test port), the bound OS port is
/// synchronized into `access_policy.listen_port` automatically.
///
/// # Errors
/// Returns [`HttpError::BindFailed`] if TCP listener binding fails.
pub async fn spawn_http_server(
    bind_addr: SocketAddr,
    mut state: HttpAppState,
) -> Result<HttpServerHandle, HttpError> {
    let listener = TcpListener::bind(bind_addr)
        .await
        .map_err(|e| HttpError::BindFailed {
            addr: bind_addr,
            reason: e.to_string(),
        })?;
    let local_addr = listener.local_addr().map_err(|e| HttpError::BindFailed {
        addr: bind_addr,
        reason: e.to_string(),
    })?;

    if state.access_policy.listen_port == 0 {
        let mut adjusted = (*state.access_policy).clone();
        adjusted.listen_port = local_addr.port();
        adjusted.bind_wildcard = local_addr.ip().is_unspecified();
        state.access_policy = Arc::new(adjusted);
    }

    let router = build_router(state);
    let make_svc = router.into_make_service_with_connect_info::<SocketAddr>();
    let cancel = CancellationToken::new();
    let cancel_signal = cancel.clone();

    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, make_svc)
            .with_graceful_shutdown(async move {
                cancel_signal.cancelled().await;
            })
            .await;
    });

    Ok(HttpServerHandle {
        local_addr,
        cancel,
        task,
    })
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::{Arc, Mutex};

    use axum::body::{to_bytes, Body};
    use axum::extract::ConnectInfo;
    use axum::http::{header, Method, Request, StatusCode};
    use ctds_core::{
        default_ag_display_settings, AdminSettingsWriter, Clock, CoreError, CoreQueryService,
        LedgerCounts, NodeConfig, ReadOnlyStore, SeriesBounds, TimeSeriesPoint,
    };
    use ctds_governance::{HttpAccessPolicy, LoopbackAdminCap};
    use ctds_types::{
        AttemptId, BindingRevision, DataProvenance, DisplayFieldSetting, EventId, FiniteF64,
        IngestionAttemptRecord, MetricId, ObservationRecord, ObservationTime, RoomId,
        SourceDbStatus, SourceId, SourceRegistration, UtcTimestamp, ValueReading,
    };
    use serde_json::{json, Value};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tower::ServiceExt;

    use super::{
        build_router, spawn_http_server, verify_dag_order, HttpAppState, HttpError,
        StaticAssetSource, ADMIN_DISPLAY_FIELDS_PATH, CSP_HEADER_VALUE, DAG_TIER,
        DEFAULT_HTTP_PORT, JSON_UTF8_CONTENT_TYPE, MAX_ADMIN_PATCH_BODY_BYTES,
    };

    struct FixedClock(UtcTimestamp);

    impl Clock for FixedClock {
        fn now_utc(&self) -> UtcTimestamp {
            self.0
        }
    }

    #[derive(Clone, Default)]
    struct InMemoryTestStore {
        inner: Arc<Mutex<StoreData>>,
    }

    #[derive(Default)]
    struct StoreData {
        sources: Vec<SourceRegistration>,
        attempts: Vec<IngestionAttemptRecord>,
        observations: Vec<ObservationRecord>,
        display_rev: u32,
        display_fields: Vec<DisplayFieldSetting>,
    }

    impl ReadOnlyStore for InMemoryTestStore {
        fn source(&self, source_id: &SourceId) -> Result<Option<SourceRegistration>, CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            Ok(g.sources
                .iter()
                .find(|s| &s.source_id == source_id)
                .cloned())
        }

        fn latest_attempt(
            &self,
            source_id: &SourceId,
            provenance: DataProvenance,
            exclude_cloud: bool,
        ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            Ok(g.attempts
                .iter()
                .rev()
                .find(|a| {
                    &a.source_id == source_id
                        && a.data_provenance == provenance
                        && (!exclude_cloud || !a.outcome.starts_with("CLOUD_"))
                })
                .cloned())
        }

        fn last_success(
            &self,
            source_id: &SourceId,
            provenance: DataProvenance,
        ) -> Result<Option<IngestionAttemptRecord>, CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            Ok(g.attempts
                .iter()
                .rev()
                .find(|a| {
                    &a.source_id == source_id
                        && a.data_provenance == provenance
                        && matches!(a.outcome.as_str(), "OK" | "MQTT_OK" | "MQTT_DUPLICATE")
                })
                .cloned())
        }

        fn latest_observation(
            &self,
            room_id: &RoomId,
            metric: MetricId,
            observed_only: bool,
            provenance: DataProvenance,
        ) -> Result<Option<ObservationRecord>, CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            Ok(g.observations
                .iter()
                .filter(|o| {
                    &o.room_id == room_id
                        && o.metric_id == metric
                        && o.data_provenance == provenance
                        && (!observed_only || o.reading.observed_value().is_some())
                })
                .max_by_key(|o| o.time.effective_at())
                .cloned())
        }

        fn series(
            &self,
            room_id: &RoomId,
            metric: MetricId,
            since: UtcTimestamp,
            until_exclusive: Option<UtcTimestamp>,
            limit: Option<usize>,
            provenance: DataProvenance,
        ) -> Result<Vec<TimeSeriesPoint>, CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            let mut pts: Vec<TimeSeriesPoint> = g
                .observations
                .iter()
                .filter_map(|o| {
                    let eff = o.time.effective_at();
                    if &o.room_id == room_id
                        && o.metric_id == metric
                        && o.data_provenance == provenance
                        && eff >= since
                        && until_exclusive.is_none_or(|u| eff < u)
                    {
                        o.reading
                            .observed_value()
                            .map(|value| TimeSeriesPoint { t: eff, value })
                    } else {
                        None
                    }
                })
                .collect();
            pts.sort_by_key(|p| p.t);
            if let Some(lim) = limit {
                pts.truncate(lim);
            }
            Ok(pts)
        }

        fn series_bounds(
            &self,
            room_id: &RoomId,
            metric: MetricId,
            provenance: DataProvenance,
        ) -> Result<SeriesBounds, CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            let times: Vec<UtcTimestamp> = g
                .observations
                .iter()
                .filter(|o| {
                    &o.room_id == room_id
                        && o.metric_id == metric
                        && o.data_provenance == provenance
                        && o.reading.observed_value().is_some()
                })
                .map(|o| o.time.effective_at())
                .collect();
            Ok(SeriesBounds {
                count: u64::try_from(times.len()).unwrap_or(0),
                min_t: times.iter().min().copied(),
                max_t: times.iter().max().copied(),
            })
        }

        fn window_observations(
            &self,
            room_id: &RoomId,
            source_id: &SourceId,
            metric: MetricId,
            start_inclusive: UtcTimestamp,
            end_exclusive: UtcTimestamp,
            provenance: DataProvenance,
        ) -> Result<Vec<ObservationRecord>, CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            let mut rows: Vec<ObservationRecord> = g
                .observations
                .iter()
                .filter(|o| {
                    let eff = o.time.effective_at();
                    &o.room_id == room_id
                        && &o.source_id == source_id
                        && o.metric_id == metric
                        && o.data_provenance == provenance
                        && eff >= start_inclusive
                        && eff < end_exclusive
                })
                .cloned()
                .collect();
            rows.sort_by_key(|r| r.time.effective_at());
            Ok(rows)
        }

        fn local_receipt_timestamps(
            &self,
            _room_id: &RoomId,
            _metric: MetricId,
            _start_inclusive: UtcTimestamp,
            _end_inclusive: UtcTimestamp,
            _provenance: DataProvenance,
        ) -> Result<Vec<UtcTimestamp>, CoreError> {
            Ok(Vec::new())
        }

        fn verified_live_metrics(&self, _source_id: &SourceId) -> Result<Vec<MetricId>, CoreError> {
            Ok(Vec::new())
        }

        fn display_settings(
            &self,
            _room_id: &RoomId,
        ) -> Result<(u32, Vec<DisplayFieldSetting>), CoreError> {
            let g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            Ok((g.display_rev, g.display_fields.clone()))
        }

        fn get_meta(&self, _key: &str) -> Result<Option<String>, CoreError> {
            Ok(None)
        }

        fn counts(&self) -> Result<LedgerCounts, CoreError> {
            Ok(LedgerCounts::default())
        }
    }

    impl AdminSettingsWriter for InMemoryTestStore {
        fn save_display_settings(
            &self,
            _cap: &LoopbackAdminCap,
            _room_id: &RoomId,
            fields: Vec<DisplayFieldSetting>,
            _updated_at: UtcTimestamp,
        ) -> Result<u32, CoreError> {
            let mut g = self
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            g.display_rev = g.display_rev.saturating_add(1);
            g.display_fields = fields;
            Ok(g.display_rev)
        }
    }

    fn build_seeded_fixture(
        ready: bool,
        policy: HttpAccessPolicy,
    ) -> Result<(HttpAppState, InMemoryTestStore), HttpError> {
        let cfg = NodeConfig::default_synthetic()?;
        let now = UtcTimestamp::parse_rfc3339_strict("2026-11-08T12:00:00Z")?;
        let t1 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:58:00Z")?;
        let t2 = UtcTimestamp::parse_rfc3339_strict("2026-11-08T11:59:30Z")?;
        let store = InMemoryTestStore::default();

        {
            let mut g = store
                .inner
                .lock()
                .map_err(|_| CoreError::Storage("poisoned".to_owned()))?;
            g.display_fields = default_ag_display_settings()?;
            if ready {
                g.sources.push(SourceRegistration {
                    source_id: cfg.source.source_id.clone(),
                    provider: "airgradient".to_owned(),
                    device_class: "ONE-9PSL".to_owned(),
                    room_id: cfg.room_id.clone(),
                    binding_revision: BindingRevision::initial(),
                    configuration_version: "ctds.c01.config/0.2.0".to_owned(),
                    status: SourceDbStatus::Active,
                    capability_version: "ctds.c01.catalog/0.2.0".to_owned(),
                    updated_at: now,
                });
            }
            let att_id = AttemptId::try_new("att-01")?;
            g.attempts.push(IngestionAttemptRecord {
                attempt_id: att_id,
                source_id: cfg.source.source_id.clone(),
                request_started_at: t2,
                response_received_at: Some(t2),
                outcome: "OK".to_owned(),
                http_status: Some(200),
                payload_sha256: None,
                data_provenance: DataProvenance::Synthetic,
                observations_written: 8,
            });

            let mut idx: u8 = 0;
            for &(ts, co2_v, pm_v, tmp_v, hum_v) in
                &[(t1, 480.0, 6.2, 22.4, 48.0), (t2, 510.0, 7.4, 22.6, 49.0)]
            {
                for (m, val) in [
                    (MetricId::Co2, co2_v),
                    (MetricId::Pm25, pm_v),
                    (MetricId::Temperature, tmp_v),
                    (MetricId::Humidity, hum_v),
                ] {
                    idx = idx.saturating_add(1);
                    let mut digest = [0u8; 32];
                    if let Some(slot) = digest.first_mut() {
                        *slot = idx;
                    }
                    g.observations.push(ObservationRecord {
                        event_id: EventId::from_sha256_bytes(&digest),
                        source_id: cfg.source.source_id.clone(),
                        room_id: cfg.room_id.clone(),
                        metric_id: m,
                        reading: ValueReading::Observed(FiniteF64::try_new(val)?),
                        unit: m.spec().unit.to_owned(),
                        time: ObservationTime::ReceiptOnly {
                            gateway_received_at: ts,
                        },
                        mapping_version: "ctds.c01.airgradient-local.mapping/0.1.0".to_owned(),
                        data_provenance: DataProvenance::Synthetic,
                        source_event_identity: None,
                        revision: 1,
                    });
                }
            }
        }

        let clock: Arc<dyn Clock> = Arc::new(FixedClock(now));
        let room_id = cfg.room_id.clone();
        let query = Arc::new(CoreQueryService::new(
            store.clone(),
            cfg,
            Arc::clone(&clock),
            None,
        ));
        let state = HttpAppState {
            query,
            admin_writer: Arc::new(store.clone()),
            clock,
            room_id,
            access_policy: Arc::new(policy),
            assets: StaticAssetSource::Embedded,
        };
        Ok((state, store))
    }

    async fn send_oneshot(
        app: &axum::Router,
        peer_ip: Option<IpAddr>,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<Vec<u8>>,
    ) -> Result<(StatusCode, axum::http::HeaderMap, Vec<u8>), HttpError> {
        let mut builder = Request::builder().method(method).uri(uri);
        for &(k, v) in headers {
            builder = builder.header(k, v);
        }
        let mut req = builder
            .body(Body::from(body.unwrap_or_default()))
            .map_err(|_| HttpError::NotFound)?;
        if let Some(ip) = peer_ip {
            req.extensions_mut()
                .insert(ConnectInfo(SocketAddr::new(ip, 54321)));
        }
        let resp = app
            .clone()
            .oneshot(req)
            .await
            .map_err(|_| HttpError::NotFound)?;
        let status = resp.status();
        let hdrs = resp.headers().clone();
        let raw = to_bytes(resp.into_body(), 2 * 1024 * 1024)
            .await
            .map_err(|_| HttpError::BodySize)?;
        Ok((status, hdrs, raw.to_vec()))
    }

    fn assert_sec_headers(hdrs: &axum::http::HeaderMap) {
        assert_eq!(
            hdrs.get(header::CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(CSP_HEADER_VALUE)
        );
        assert_eq!(
            hdrs.get(header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(
            hdrs.get(header::X_FRAME_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("DENY")
        );
        assert_eq!(
            hdrs.get(header::REFERRER_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some("no-referrer")
        );
        assert_eq!(
            hdrs.get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
    }

    #[test]
    fn http_tier_and_default_port_are_valid() {
        assert_eq!(DAG_TIER, 3);
        assert_eq!(DEFAULT_HTTP_PORT, 8765);
        assert!(verify_dag_order());
    }

    #[tokio::test]
    async fn health_readyz_rooms_display_capabilities_head_and_embedded_ui_match_contract(
    ) -> Result<(), HttpError> {
        let loop_ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let host_hdr = [("Host", "127.0.0.1:8765")];

        // 1. Unregistered primary source -> /readyz returns 503 SERVICE_UNAVAILABLE
        let (unready_state, _) =
            build_seeded_fixture(false, HttpAccessPolicy::loopback_only(8765))?;
        let unready_app = build_router(unready_state);
        let (st_503, h_503, b_503) = send_oneshot(
            &unready_app,
            loop_ip,
            Method::GET,
            "/readyz",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_503, StatusCode::SERVICE_UNAVAILABLE);
        assert_sec_headers(&h_503);
        let j_503: Value = serde_json::from_slice(&b_503).unwrap_or_default();
        assert_eq!(j_503.get("ready"), Some(&json!(false)));
        assert_eq!(j_503.get("source_status"), Some(&json!("UNREGISTERED")));

        // 2. Registered ACTIVE source -> /healthz, /readyz, /rooms, /display, /capabilities, HEAD
        let (state, _) = build_seeded_fixture(true, HttpAccessPolicy::loopback_only(8765))?;
        let app = build_router(state);

        let (st_h, h_h, b_h) =
            send_oneshot(&app, loop_ip, Method::GET, "/healthz", &host_hdr, None).await?;
        assert_eq!(st_h, StatusCode::OK);
        assert_eq!(
            h_h.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some(JSON_UTF8_CONTENT_TYPE)
        );
        assert_sec_headers(&h_h);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_h).unwrap_or_default(),
            json!({"status": "ok"})
        );

        // HEAD returns identical status & security headers with empty body
        let (st_head, h_head, b_head) =
            send_oneshot(&app, loop_ip, Method::HEAD, "/healthz", &host_hdr, None).await?;
        assert_eq!(st_head, StatusCode::OK);
        assert_sec_headers(&h_head);
        assert!(b_head.is_empty());

        let (st_r, _, b_r) =
            send_oneshot(&app, loop_ip, Method::GET, "/readyz", &host_hdr, None).await?;
        assert_eq!(st_r, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_r)
                .unwrap_or_default()
                .get("ready"),
            Some(&json!(true))
        );

        let (st_rooms, _, b_rooms) =
            send_oneshot(&app, loop_ip, Method::GET, "/api/v1/rooms", &host_hdr, None).await?;
        assert_eq!(st_rooms, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_rooms).unwrap_or_default(),
            json!({"room_id": "demo-room-01", "rooms": ["demo-room-01"]})
        );

        let (st_d, _, b_d) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/rooms/demo-room-01/display",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_d, StatusCode::OK);
        let disp: Value = serde_json::from_slice(&b_d).unwrap_or_default();
        assert_eq!(disp.get("source_mode"), Some(&json!("SYNTHETIC")));
        assert_eq!(
            disp.get("pod").and_then(|p| p.get("status")),
            Some(&json!("READY_NOT_CONNECTED"))
        );

        let (st_cap, _, b_cap) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/sources/capabilities",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_cap, StatusCode::OK);
        let cap_j: Value = serde_json::from_slice(&b_cap).unwrap_or_default();
        assert_eq!(
            cap_j.get("pod5").and_then(|p| p.get("status")),
            Some(&json!("READY_NOT_CONNECTED"))
        );
        assert_eq!(
            cap_j.get("pod5").and_then(|p| p.get("metrics")),
            Some(&json!([]))
        );

        // Embedded 4SEAS static routes serve valid UTF-8 assets with zero external CDN links
        for (route, expected_ct) in [
            ("/", "text/html; charset=utf-8"),
            ("/preview", "text/html; charset=utf-8"),
            ("/preview.html", "text/html; charset=utf-8"),
            ("/static/preview.css", "text/css; charset=utf-8"),
            ("/static/preview.js", "text/javascript; charset=utf-8"),
            ("/admin", "text/html; charset=utf-8"),
            ("/static/admin.js", "text/javascript; charset=utf-8"),
        ] {
            let (st_s, h_s, b_s) =
                send_oneshot(&app, loop_ip, Method::GET, route, &host_hdr, None).await?;
            assert_eq!(st_s, StatusCode::OK, "{route}");
            assert_sec_headers(&h_s);
            assert_eq!(
                h_s.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                Some(expected_ct),
                "{route}"
            );
            assert!(b_s.len() > 200, "{route}");
            if route == "/" || route == "/admin" {
                let html = String::from_utf8_lossy(&b_s);
                assert!(!html.contains("http://") && !html.contains("https://"));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn host_origin_lan_container_and_method_security_boundaries_hold() -> Result<(), HttpError>
    {
        let loop_ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let lan_ip = Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)));
        let docker_ip = Some(IpAddr::V4(Ipv4Addr::new(172, 17, 0, 2)));
        let wan_ip = Some(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)));

        let (strict_state, _) = build_seeded_fixture(true, HttpAccessPolicy::loopback_only(8765))?;
        let strict_app = build_router(strict_state);

        // 1. Evil Host -> 421 HOST_NOT_ALLOWED; Duplicate Host headers -> 421
        let (st_evil, h_evil, b_evil) = send_oneshot(
            &strict_app,
            loop_ip,
            Method::GET,
            "/healthz",
            &[("Host", "evil.example:80")],
            None,
        )
        .await?;
        assert_eq!(st_evil, StatusCode::MISDIRECTED_REQUEST);
        assert_sec_headers(&h_evil);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_evil).unwrap_or_default(),
            json!({"error": "HOST_NOT_ALLOWED"})
        );

        let (st_dup_h, _, _) = send_oneshot(
            &strict_app,
            loop_ip,
            Method::GET,
            "/healthz",
            &[("Host", "127.0.0.1:8765"), ("Host", "evil.example")],
            None,
        )
        .await?;
        assert_eq!(st_dup_h, StatusCode::MISDIRECTED_REQUEST);

        // 2. Missing ConnectInfo (even with spoofed X-Forwarded-For: 127.0.0.1!) -> 403 LOOPBACK_ONLY
        let (st_spoof, _, b_spoof) = send_oneshot(
            &strict_app,
            None,
            Method::GET,
            "/healthz",
            &[("Host", "127.0.0.1:8765"), ("X-Forwarded-For", "127.0.0.1")],
            None,
        )
        .await?;
        assert_eq!(st_spoof, StatusCode::FORBIDDEN);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_spoof).unwrap_or_default(),
            json!({"error": "LOOPBACK_ONLY"})
        );

        // 3. WAN IP & Docker bridge IP rejected outside container mode
        for denied_peer in [wan_ip, docker_ip, lan_ip] {
            let (st_den, _, _) = send_oneshot(
                &strict_app,
                denied_peer,
                Method::GET,
                "/healthz",
                &[("Host", "127.0.0.1:8765")],
                None,
            )
            .await?;
            assert_eq!(st_den, StatusCode::FORBIDDEN);
        }

        // 4. Write verbs (POST/PUT/DELETE/OPTIONS) & non-admin PATCH -> 405 METHOD_NOT_ALLOWED
        for verb in [Method::POST, Method::PUT, Method::DELETE, Method::OPTIONS] {
            let (st_m, h_m, b_m) = send_oneshot(
                &strict_app,
                loop_ip,
                verb,
                "/api/v1/rooms/demo-room-01/display",
                &[("Host", "127.0.0.1:8765")],
                Some(b"{}".to_vec()),
            )
            .await?;
            assert_eq!(st_m, StatusCode::METHOD_NOT_ALLOWED);
            assert_sec_headers(&h_m);
            assert_eq!(
                serde_json::from_slice::<Value>(&b_m).unwrap_or_default(),
                json!({"error": "METHOD_NOT_ALLOWED"})
            );
        }
        let (st_p405, _, _) = send_oneshot(
            &strict_app,
            loop_ip,
            Method::PATCH,
            "/api/v1/rooms/demo-room-01/display",
            &[("Host", "127.0.0.1:8765")],
            Some(b"{}".to_vec()),
        )
        .await?;
        assert_eq!(st_p405, StatusCode::METHOD_NOT_ALLOWED);

        // 5. `--lan` sharing mode: LAN peer CAN read `/display`, MUST FAIL `PATCH /admin` with 403 LOOPBACK_ONLY!
        let mut lan_policy = HttpAccessPolicy::loopback_only(8765);
        lan_policy.allow_lan_read = true;
        lan_policy.bind_wildcard = true;
        let (lan_state, _) = build_seeded_fixture(true, lan_policy)?;
        let lan_app = build_router(lan_state);

        let (st_lan_read, _, _) = send_oneshot(
            &lan_app,
            lan_ip,
            Method::GET,
            "/api/v1/rooms/demo-room-01/display",
            &[("Host", "192.168.1.10:8765")],
            None,
        )
        .await?;
        assert_eq!(st_lan_read, StatusCode::OK);

        let (st_lan_patch, _, b_lan_patch) = send_oneshot(
            &lan_app,
            lan_ip,
            Method::PATCH,
            ADMIN_DISPLAY_FIELDS_PATH,
            &[
                ("Host", "192.168.1.10:8765"),
                ("Content-Type", "application/json"),
            ],
            Some(b"{}".to_vec()),
        )
        .await?;
        assert_eq!(st_lan_patch, StatusCode::FORBIDDEN);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_lan_patch).unwrap_or_default(),
            json!({"error": "LOOPBACK_ONLY"})
        );
        Ok(())
    }

    #[tokio::test]
    async fn admin_patch_roundtrip_and_all_rejection_vectors_preserve_revision(
    ) -> Result<(), HttpError> {
        let loop_ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let (state, store) = build_seeded_fixture(true, HttpAccessPolicy::loopback_only(8765))?;
        let app = build_router(state);

        let valid_body = serde_json::to_vec(&json!({
            "fields": [
                {"metric_id": "co2", "enabled": true, "display_order": 1, "label_zh": "二氧化碳浓度"},
                {"metric_id": "pm2_5", "enabled": true, "display_order": 2, "label_zh": "PM2.5"}
            ]
        }))
        .unwrap_or_default();

        let (st_ok, _, b_ok) = send_oneshot(
            &app,
            loop_ip,
            Method::PATCH,
            ADMIN_DISPLAY_FIELDS_PATH,
            &[
                ("Host", "127.0.0.1:8765"),
                ("Origin", "http://127.0.0.1:8765"),
                ("Content-Type", "application/json; charset=utf-8"),
            ],
            Some(valid_body),
        )
        .await?;
        assert_eq!(st_ok, StatusCode::OK);
        let j_ok: Value = serde_json::from_slice(&b_ok).unwrap_or_default();
        assert_eq!(j_ok.get("config_revision"), Some(&json!(1)));
        assert!(j_ok.get("room_id").is_none());

        // Immediate effect in GET /display
        let (_, _, b_disp) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/rooms/demo-room-01/display",
            &[("Host", "127.0.0.1:8765")],
            None,
        )
        .await?;
        let disp: Value = serde_json::from_slice(&b_disp).unwrap_or_default();
        assert_eq!(
            disp.get("metrics")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|m| m.get("label_zh")),
            Some(&json!("二氧化碳浓度"))
        );

        // Rejection vectors (must NOT increment config_revision beyond 1!)
        let good =
            json!({"metric_id": "co2", "enabled": true, "display_order": 1, "label_zh": "CO2"});
        let bad_payloads = [
            json!({"fields": [{"metric_id": "heart_rate", "enabled": true, "display_order": 1, "label_zh": "HR"}]}),
            json!({"fields": [{"metric_id": "serialno", "enabled": true, "display_order": 1, "label_zh": "SN"}]}),
            json!({"fields": [{"metric_id": "pod_left_bed_temp", "enabled": true, "display_order": 1, "label_zh": "床温"}]}),
            json!({"fields": [{"metric_id": "co2", "enabled": true, "display_order": 1, "label_zh": "<script>"}]}),
            json!({"fields": [{"metric_id": "co2", "enabled": true, "display_order": 1, "label_zh": ""}]}),
            json!({"fields": [{"metric_id": "co2", "enabled": 1, "display_order": 1, "label_zh": "CO2"}]}),
            json!({"fields": [{"metric_id": "co2", "enabled": true, "display_order": 0, "label_zh": "CO2"}]}),
            json!({"fields": [{"metric_id": "co2", "enabled": true, "display_order": 1, "label_zh": "CO2", "extra": 1}]}),
            json!({"fields": [good.clone(), good.clone()]}),
            json!({"fields": [good.clone()], "url": "http://x"}),
            json!({"fields": []}),
        ];
        for bad in bad_payloads {
            let (st, _, _) = send_oneshot(
                &app,
                loop_ip,
                Method::PATCH,
                ADMIN_DISPLAY_FIELDS_PATH,
                &[
                    ("Host", "127.0.0.1:8765"),
                    ("Content-Type", "application/json"),
                ],
                Some(serde_json::to_vec(&bad).unwrap_or_default()),
            )
            .await?;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{bad}");
        }

        // Duplicate JSON keys rejected
        let (st_dup, _, _) = send_oneshot(
            &app,
            loop_ip,
            Method::PATCH,
            ADMIN_DISPLAY_FIELDS_PATH,
            &[
                ("Host", "127.0.0.1:8765"),
                ("Content-Type", "application/json"),
            ],
            Some(br#"{"fields":[],"fields":[]}"#.to_vec()),
        )
        .await?;
        assert_eq!(st_dup, StatusCode::BAD_REQUEST);

        // Wrong Content-Type -> 415 JSON_REQUIRED
        let (st_415, _, _) = send_oneshot(
            &app,
            loop_ip,
            Method::PATCH,
            ADMIN_DISPLAY_FIELDS_PATH,
            &[("Host", "127.0.0.1:8765"), ("Content-Type", "text/plain")],
            Some(b"{}".to_vec()),
        )
        .await?;
        assert_eq!(st_415, StatusCode::UNSUPPORTED_MEDIA_TYPE);

        // Empty & >16384 body -> 413 BODY_SIZE
        for bad_len_body in [Vec::new(), vec![b' '; MAX_ADMIN_PATCH_BODY_BYTES + 1]] {
            let (st_413, _, _) = send_oneshot(
                &app,
                loop_ip,
                Method::PATCH,
                ADMIN_DISPLAY_FIELDS_PATH,
                &[
                    ("Host", "127.0.0.1:8765"),
                    ("Content-Type", "application/json"),
                ],
                Some(bad_len_body),
            )
            .await?;
            assert_eq!(st_413, StatusCode::PAYLOAD_TOO_LARGE);
        }

        // Disallowed Origin (evil.example & 0.0.0.0 outside container) -> 403 ORIGIN_NOT_ALLOWED
        for bad_origin in ["http://evil.example", "http://0.0.0.0:8765"] {
            let (st_403, _, b_403) = send_oneshot(
                &app,
                loop_ip,
                Method::PATCH,
                ADMIN_DISPLAY_FIELDS_PATH,
                &[
                    ("Host", "127.0.0.1:8765"),
                    ("Origin", bad_origin),
                    ("Content-Type", "application/json"),
                ],
                Some(serde_json::to_vec(&json!({"fields": [good]})).unwrap_or_default()),
            )
            .await?;
            assert_eq!(st_403, StatusCode::FORBIDDEN, "{bad_origin}");
            assert_eq!(
                serde_json::from_slice::<Value>(&b_403).unwrap_or_default(),
                json!({"error": "ORIGIN_NOT_ALLOWED"})
            );
        }

        let (rev_after, _) = store.display_settings(&RoomId::try_new("demo-room-01")?)?;
        assert_eq!(rev_after, 1);
        Ok(())
    }

    #[tokio::test]
    async fn series_timeline_ptds_env_window_and_traversal_404s_match_contract(
    ) -> Result<(), HttpError> {
        let loop_ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let host_hdr = [("Host", "127.0.0.1:8765")];
        let (state, _) = build_seeded_fixture(true, HttpAccessPolicy::loopback_only(8765))?;
        let app = build_router(state);

        // 1. /series valid hours & range, plus INVALID_HOURS, INVALID_RANGE, METRIC_NOT_ALLOWED, ROOM_NOT_FOUND
        let (st_s1, _, b_s1) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/rooms/demo-room-01/series?metric=co2&hours=1",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_s1, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_s1)
                .unwrap_or_default()
                .get("total_count"),
            Some(&json!(2))
        );

        let (st_sr, _, b_sr) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/rooms/demo-room-01/series?metric=co2&range=7d",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_sr, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_sr)
                .unwrap_or_default()
                .get("range"),
            Some(&json!("7d"))
        );

        for (uri, expected_st, expected_err) in [
            (
                "/api/v1/rooms/demo-room-01/series?metric=co2&hours=0",
                StatusCode::BAD_REQUEST,
                "INVALID_HOURS",
            ),
            (
                "/api/v1/rooms/demo-room-01/series?metric=co2&hours=abc",
                StatusCode::BAD_REQUEST,
                "INVALID_HOURS",
            ),
            (
                "/api/v1/rooms/demo-room-01/series?metric=co2&range=99d",
                StatusCode::BAD_REQUEST,
                "INVALID_RANGE",
            ),
            (
                "/api/v1/rooms/demo-room-01/series?metric=heart_rate&hours=1",
                StatusCode::BAD_REQUEST,
                "METRIC_NOT_ALLOWED",
            ),
            (
                "/api/v1/rooms/other-room/series?hours=bad",
                StatusCode::NOT_FOUND,
                "ROOM_NOT_FOUND",
            ),
            (
                "/api/v1/rooms/other-room/display",
                StatusCode::NOT_FOUND,
                "ROOM_NOT_FOUND",
            ),
        ] {
            let (st, _, b) = send_oneshot(&app, loop_ip, Method::GET, uri, &host_hdr, None).await?;
            assert_eq!(st, expected_st, "{uri}");
            assert_eq!(
                serde_json::from_slice::<Value>(&b)
                    .unwrap_or_default()
                    .get("error"),
                Some(&json!(expected_err)),
                "{uri}"
            );
        }

        // 2. /timeline valid
        let (st_tl, _, b_tl) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/rooms/demo-room-01/timeline?hours=24",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_tl, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_tl)
                .unwrap_or_default()
                .get("nodes")
                .and_then(Value::as_array)
                .map(Vec::len),
            Some(25)
        );

        // 3. PTDS /api/v1/environment/window: 200, 400 INVALID_PARAMS, 422 WINDOW_TOO_LARGE, 422 WINDOW_IN_FUTURE
        let (st_ew, _, b_ew) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/environment/window?start_at=2026-11-08T11:55:00Z&end_at=2026-11-08T12:00:00Z",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_ew, StatusCode::OK);
        let ew_j: Value = serde_json::from_slice(&b_ew).unwrap_or_default();
        assert_eq!(
            ew_j.get("contract_version"),
            Some(&json!("ctds.env-window/0.1-draft"))
        );
        assert_eq!(
            ew_j.get("metrics")
                .and_then(|m| m.get("co2"))
                .and_then(|c| c.get("mean")),
            Some(&json!(495.0))
        );

        let (st_ew400, _, b_ew400) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/environment/window",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_ew400, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_ew400)
                .unwrap_or_default()
                .get("error"),
            Some(&json!("INVALID_PARAMS"))
        );

        let (st_ew422a, _, b_ew422a) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/environment/window?start_at=2026-11-08T08:00:00Z&end_at=2026-11-08T12:00:00Z",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_ew422a, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_ew422a)
                .unwrap_or_default()
                .get("error"),
            Some(&json!("WINDOW_TOO_LARGE"))
        );

        let (st_ew422b, _, b_ew422b) = send_oneshot(
            &app,
            loop_ip,
            Method::GET,
            "/api/v1/environment/window?start_at=2026-11-08T11:55:00Z&end_at=2026-11-08T12:01:00Z",
            &host_hdr,
            None,
        )
        .await?;
        assert_eq!(st_ew422b, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            serde_json::from_slice::<Value>(&b_ew422b)
                .unwrap_or_default()
                .get("error"),
            Some(&json!("WINDOW_IN_FUTURE"))
        );

        // 4. Traversal & unknown paths -> 404 NOT_FOUND
        for p in [
            "/static/../server.py",
            "/static/x.js",
            "/etc/passwd",
            "/api/v1/admin",
        ] {
            let (st_404, _, b_404) =
                send_oneshot(&app, loop_ip, Method::GET, p, &host_hdr, None).await?;
            assert_eq!(st_404, StatusCode::NOT_FOUND, "{p}");
            assert_eq!(
                serde_json::from_slice::<Value>(&b_404)
                    .unwrap_or_default()
                    .get("error"),
                Some(&json!("NOT_FOUND")),
                "{p}"
            );
        }

        // 5. `--static-dir` override serves regular file and refuses symlinks
        let tmp = tempfile::tempdir().map_err(|e| HttpError::StaticAssetUnavailable {
            asset: "tempdir",
            reason: e.to_string(),
        })?;
        let preview_path = tmp.path().join("preview.html");
        std::fs::write(&preview_path, b"<!doctype html><title>Override</title>").map_err(|e| {
            HttpError::StaticAssetUnavailable {
                asset: "preview.html",
                reason: e.to_string(),
            }
        })?;
        let admin_symlink = tmp.path().join("admin.html");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&preview_path, &admin_symlink).map_err(|e| {
            HttpError::StaticAssetUnavailable {
                asset: "admin.html",
                reason: e.to_string(),
            }
        })?;

        let (mut ov_state, _) = build_seeded_fixture(true, HttpAccessPolicy::loopback_only(8765))?;
        ov_state.assets = StaticAssetSource::OverrideDir(tmp.path().to_path_buf());
        let ov_app = build_router(ov_state);
        let (st_ov, _, b_ov) =
            send_oneshot(&ov_app, loop_ip, Method::GET, "/", &host_hdr, None).await?;
        assert_eq!(st_ov, StatusCode::OK);
        assert_eq!(b_ov, b"<!doctype html><title>Override</title>");
        #[cfg(unix)]
        {
            let (st_sym, _, _) =
                send_oneshot(&ov_app, loop_ip, Method::GET, "/admin", &host_hdr, None).await?;
            assert_eq!(st_sym, StatusCode::NOT_FOUND);
        }
        Ok(())
    }

    #[tokio::test]
    async fn live_tcp_listener_serves_ephemeral_port_and_shuts_down_cleanly(
    ) -> Result<(), HttpError> {
        let (state, _) = build_seeded_fixture(true, HttpAccessPolicy::loopback_only(0))?;
        let srv =
            spawn_http_server(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), state).await?;
        let addr = srv.local_addr();
        assert_ne!(addr.port(), 0);

        let mut stream = TcpStream::connect(addr)
            .await
            .map_err(|e| HttpError::BindFailed {
                addr,
                reason: e.to_string(),
            })?;
        let req = format!(
            "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n",
            addr.port()
        );
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| HttpError::BindFailed {
                addr,
                reason: e.to_string(),
            })?;
        let mut resp_bytes = Vec::new();
        stream
            .read_to_end(&mut resp_bytes)
            .await
            .map_err(|e| HttpError::BindFailed {
                addr,
                reason: e.to_string(),
            })?;
        let resp_str = String::from_utf8_lossy(&resp_bytes);
        assert!(resp_str.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp_str.contains(r#"{"status":"ok"}"#));

        srv.shutdown().await;
        Ok(())
    }
}
