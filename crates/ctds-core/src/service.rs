//! Concrete [`QueryService`] implementation (`CoreQueryService`) wiring domain projections over
//! an injected [`ReadOnlyStore`], [`Clock`], and optional [`CloudSyncStatusProvider`].

use std::collections::BTreeSet;
use std::sync::Arc;

use ctds_governance::ReadAccessCap;
use ctds_types::{build_ag_capabilities, SourceDbStatus, AG_LOCAL_DOC_REF, AG_MQTT_DOC_REF};

use crate::config_model::{NodeConfig, SouthboundProtocol};
use crate::env_window::{build_environment_window, EnvWindowDto, EnvWindowQuery};
use crate::error::CoreError;
use crate::ports::{
    AdminDisplayFieldsDto, CapabilitiesDto, Clock, CloudSyncStatusProvider, HealthDto,
    PodReadyDescriptorDto, QueryService, ReadOnlyStore, ReadinessDto, RoomsListDto,
};
use crate::projection::{
    build_metric_series, build_room_display, default_ag_display_settings, MetricSeriesDto,
    RoomDisplayDto, SeriesQuery,
};
use crate::shared_config::SharedNodeConfig;
use crate::timeline::{build_hourly_timeline, TimelineDto};

/// Transport-agnostic domain query service implementing [`QueryService`].
///
/// The effective [`NodeConfig`] is read through a [`SharedNodeConfig`] snapshot on every request,
/// so `ctds bind-*` / `config.json` hot reloads applied by the background supervisor become
/// visible to northbound projections without a daemon restart.
pub struct CoreQueryService<S> {
    store: S,
    config: SharedNodeConfig,
    clock: Arc<dyn Clock>,
    cloud_status: Option<Arc<dyn CloudSyncStatusProvider>>,
}

impl<S: ReadOnlyStore> CoreQueryService<S> {
    /// Constructs a new `CoreQueryService` over a fixed configuration.
    #[must_use]
    pub fn new(
        store: S,
        config: NodeConfig,
        clock: Arc<dyn Clock>,
        cloud_status: Option<Arc<dyn CloudSyncStatusProvider>>,
    ) -> Self {
        Self::with_shared_config(store, SharedNodeConfig::new(config), clock, cloud_status)
    }

    /// Constructs a new `CoreQueryService` reading a hot-swappable [`SharedNodeConfig`].
    #[must_use]
    pub fn with_shared_config(
        store: S,
        config: SharedNodeConfig,
        clock: Arc<dyn Clock>,
        cloud_status: Option<Arc<dyn CloudSyncStatusProvider>>,
    ) -> Self {
        Self {
            store,
            config,
            clock,
            cloud_status,
        }
    }

    /// Returns the currently effective [`NodeConfig`] snapshot.
    #[must_use]
    pub fn config(&self) -> Arc<NodeConfig> {
        self.config.snapshot()
    }

    /// Borrows the underlying [`ReadOnlyStore`].
    #[must_use]
    pub const fn store(&self) -> &S {
        &self.store
    }

    fn ensure_room_matches(&self, requested_room_id: &str) -> Result<Arc<NodeConfig>, CoreError> {
        let cfg = self.config.snapshot();
        if requested_room_id == cfg.room_id.as_str() {
            Ok(cfg)
        } else {
            Err(CoreError::RoomNotFound(requested_room_id.to_owned()))
        }
    }
}

impl<S: ReadOnlyStore> QueryService for CoreQueryService<S> {
    fn health(&self, _cap: &ReadAccessCap) -> HealthDto {
        HealthDto { status: "ok" }
    }

    fn readiness(&self, _cap: &ReadAccessCap) -> Result<ReadinessDto, CoreError> {
        let cfg = self.config.snapshot();
        let src = self.store.source(&cfg.source.source_id)?;
        let (ready, source_status) = match src {
            Some(reg) => (
                reg.status == SourceDbStatus::Active,
                reg.status.as_sql_str().to_owned(),
            ),
            None => (false, "UNREGISTERED".to_owned()),
        };
        Ok(ReadinessDto {
            ready,
            source_status,
        })
    }

    fn rooms(&self, _cap: &ReadAccessCap) -> RoomsListDto {
        let cfg = self.config.snapshot();
        let rooms = cfg.space_tree.rooms().keys().cloned().collect();
        RoomsListDto {
            room_id: cfg.room_id.clone(),
            rooms,
        }
    }

    fn room_display(
        &self,
        _cap: &ReadAccessCap,
        room_id: &str,
    ) -> Result<RoomDisplayDto, CoreError> {
        let cfg = self.ensure_room_matches(room_id)?;
        let now = self.clock.now_utc();
        build_room_display(&self.store, &cfg, self.cloud_status.as_deref(), now)
    }

    fn metric_series(
        &self,
        _cap: &ReadAccessCap,
        room_id: &str,
        query: SeriesQuery,
    ) -> Result<MetricSeriesDto, CoreError> {
        let cfg = self.ensure_room_matches(room_id)?;
        let now = self.clock.now_utc();
        build_metric_series(&self.store, &cfg, query, now)
    }

    fn room_timeline(
        &self,
        _cap: &ReadAccessCap,
        room_id: &str,
        hours: u8,
    ) -> Result<TimelineDto, CoreError> {
        let cfg = self.ensure_room_matches(room_id)?;
        let now = self.clock.now_utc();
        build_hourly_timeline(&self.store, &cfg, hours, now)
    }

    fn capabilities(&self, _cap: &ReadAccessCap) -> Result<CapabilitiesDto, CoreError> {
        let cfg = self.config.snapshot();
        let verified_vec = self.store.verified_live_metrics(&cfg.source.source_id)?;
        let verified: BTreeSet<_> = verified_vec.into_iter().collect();
        let doc_ref = match cfg.source.protocol {
            SouthboundProtocol::Http => AG_LOCAL_DOC_REF,
            SouthboundProtocol::Mqtt => AG_MQTT_DOC_REF,
        };
        Ok(CapabilitiesDto {
            airgradient: build_ag_capabilities(&verified, true),
            pod5: PodReadyDescriptorDto {
                provider: "eight_sleep",
                device_class: "Pod 6",
                status: "READY_NOT_CONNECTED",
                label_zh: "Eight Sleep Pod 6",
                status_zh: "待接入",
                note_zh: "本期仅登记，不连接账号、不读取个人数据、不控制设备",
                metrics: Vec::new(),
            },
            doc_ref,
        })
    }

    fn admin_display_fields(
        &self,
        _cap: &ReadAccessCap,
    ) -> Result<AdminDisplayFieldsDto, CoreError> {
        let cfg = self.config.snapshot();
        let (mut rev, mut fields) = self.store.display_settings(&cfg.room_id)?;
        if fields.is_empty() {
            rev = 0;
            fields = default_ag_display_settings()?;
        }
        fields.sort_by_key(|f| (f.display_order.get(), f.metric_id.wire_id()));
        Ok(AdminDisplayFieldsDto {
            room_id: Some(cfg.room_id.clone()),
            config_revision: rev,
            fields,
        })
    }

    fn environment_window(
        &self,
        _cap: &ReadAccessCap,
        query: EnvWindowQuery,
    ) -> Result<EnvWindowDto, CoreError> {
        let cfg = self.config.snapshot();
        let now = self.clock.now_utc();
        build_environment_window(&self.store, &cfg, query, now)
    }
}
