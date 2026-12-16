//! Closed environmental metric catalog (`MetricId`), plausible range specs, forbidden provider
//! field blacklist, and heating-level-to-Celsius lookup table.
//!
//! ## Sovereign Data Minimization (`[AMBIGUITY-03] = A`)
//! Personal physiological telemetry (`pod_heart_rate`, `pod_hrv`, `pod_respiratory_rate`) is
//! excluded from [`MetricId`] at compile time so biometric values can neither be ingested nor
//! projected through CTDS domain pipelines.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use serde::{de, Deserialize, Deserializer, Serialize, Serializer};

use crate::error::TypesError;
use crate::primitives::FiniteF64;

/// Mapping contract version for local AirGradient HTTP `/measures/current`.
pub const AG_LOCAL_MAPPING_VERSION: &str = "ctds.c01.airgradient-local.mapping/0.1.0";
/// Upstream documentation reference for local AirGradient HTTP `/measures/current`.
pub const AG_LOCAL_DOC_REF: &str =
    "airgradienthq/arduino docs/local-server.md@0b7c8c0cb7f7b4282fb83ef82c30b4da0c8e8360";

/// Mapping contract version for AirGradient local MQTT v3.1.1 / v5.0 (9PSL & 8PSL FW 8.7.6).
pub const AG_MQTT_MAPPING_VERSION: &str = "ctds.c01.airgradient-mqtt.mapping/0.2.0";
/// Upstream documentation reference for AirGradient MQTT telemetry.
pub const AG_MQTT_DOC_REF: &str = "airgradient-mqtt-v1+8psl-fw8.7.6";

/// Mapping contract version for AirGradient Cloud API v1 historical backfill.
pub const AG_CLOUD_MAPPING_VERSION: &str = "ctds.c01.airgradient-cloud.mapping/0.2.0";
/// Upstream documentation reference for AirGradient Cloud API v1.
pub const AG_CLOUD_DOC_REF: &str = "airgradient-public-api-v1";

/// Mapping contract version for read-only non-biometric bed microenvironment telemetry.
pub const BED_MICROENV_MAPPING_VERSION: &str = "ctds.c01.eight-sleep.mapping/0.2.0-microenv";
/// Upstream documentation reference for bed microenvironment lookup constants.
pub const BED_MICROENV_DOC_REF: &str =
    "lukas-clarke/pyEight@1.0.18 (MIT) / Home Assistant eight_sleep integration (microenv-only)";

/// Excluded legacy biometric wire metric IDs (filtered out on legacy DB reads and rejected at ingress).
pub const EXCLUDED_BIOMETRIC_WIRE_IDS: [&str; 3] =
    ["pod_heart_rate", "pod_hrv", "pod_respiratory_rate"];

/// Sorted blacklist of 32 provider payload fields that must be stripped at ingress and never persisted.
pub const FORBIDDEN_PROVIDER_FIELDS: [&str; 32] = [
    "alt",
    "anomalies",
    "atmp_corrected",
    "boot",
    "bootCount",
    "datapoints",
    "firmware",
    "firmwareVersion",
    "hdop",
    "hwVersion",
    "ip",
    "lat",
    "latitude",
    "ledMode",
    "light",
    "lng",
    "locationId",
    "locationName",
    "locationType",
    "longitude",
    "mac",
    "model",
    "motion",
    "pm01_corrected",
    "pm10_corrected",
    "rco2_corrected",
    "rhum_corrected",
    "serialno",
    "speed",
    "ssid",
    "wdog",
    "wifi",
];

/// Sorted 32-point heating level (`-100..=100`) to Celsius (`13..=44`) lookup table (`pyEight` constants).
pub const RAW_TO_CELSIUS_MAP: [(i16, u8); 32] = [
    (-100, 13),
    (-97, 14),
    (-94, 15),
    (-91, 16),
    (-83, 17),
    (-75, 18),
    (-67, 19),
    (-58, 20),
    (-50, 21),
    (-42, 22),
    (-33, 23),
    (-25, 24),
    (-17, 25),
    (-8, 26),
    (0, 27),
    (6, 28),
    (11, 29),
    (17, 30),
    (22, 31),
    (28, 32),
    (33, 33),
    (39, 34),
    (44, 35),
    (50, 36),
    (56, 37),
    (61, 38),
    (67, 39),
    (72, 40),
    (78, 41),
    (83, 42),
    (89, 43),
    (100, 44),
];

/// Physical sensing domain to which a [`MetricId`] belongs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MetricDomain {
    /// Indoor ambient air sensing (AirGradient local HTTP, local MQTT, Cloud backfill).
    AirGradientSpace,
    /// Bed thermal and posture microenvironment (non-biometric).
    BedMicroenvironment,
}

/// Sensitivity classification of allowed CTDS metrics (closed to `ENVIRONMENT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MetricSensitivity {
    /// Non-personal spatial/microenvironment physical parameter.
    Environment,
}

/// Field-verification status of an advertised metric capability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MetricAvailability {
    /// Confirmed by at least one live observed value from the bound physical device.
    Verified,
    /// Present in upstream specification only; not yet observed live on this node.
    DocOnly,
}

/// Closed 24-variant environmental metric whitelist (10 ambient air + 14 bed microenvironment).
///
/// Serializes and deserializes using canonical backward-compatible wire/SQLite metric keys
/// (e.g. `"pm2_5"`, `"pod_bed_temp"`), while distinguishing level-converted temperatures
/// (`*LevelC`) from sensor-measured temperatures (`PodNightMeasuredBedTempMeanC`) in Rust code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetricId {
    /// Raw PM2.5 mass concentration (`pm2_5`, provider `pm02`, `0..=5000 µg/m³`).
    Pm25,
    /// Carbon dioxide concentration (`co2`, provider `rco2`, `0..=40000 ppm`).
    Co2,
    /// Ambient air temperature (`temperature`, provider `atmp`, `-40..=85 ℃`).
    Temperature,
    /// Relative humidity (`humidity`, provider `rhum`, `0..=100 %RH`).
    Humidity,
    /// SGP41 Ind40 TVOC index (`tvoc_index`, provider `tvocIndex`, `0..=500 指数`).
    TvocIndex,
    /// PM1.0 mass concentration (`pm1`, provider `pm01`, `0..=5000 µg/m³`).
    Pm1,
    /// PM10 mass concentration (`pm10`, provider `pm10`, `0..=5000 µg/m³`).
    Pm10,
    /// SGP41 NOx index (`nox_index`, provider `noxIndex`, `0..=500 指数`).
    NoxIndex,
    /// Firmware-compensated PM2.5 (`pm2_5_compensated`, provider `pm02Compensated`, `0..=5000 µg/m³`).
    /// Never substituted for raw `Pm25`.
    Pm25Compensated,
    /// Legacy 8PSL FW 8.7.6 TVOC concentration (`tvoc_ppb`, provider `tvoc`, `0..=60000 ppb`).
    /// Kept strictly distinct from `TvocIndex`.
    TvocPpb,

    /// Own-side current bed temperature converted from heating level (`pod_bed_temp`, `10..=50 ℃`).
    PodBedTempLevelC,
    /// Own-side target bed temperature converted from heating level (`pod_target_bed_temp`, `10..=50 ℃`).
    PodTargetBedTempLevelC,
    /// Bedside ambient room temperature from `tempRoomC` (`pod_room_temp`, `-10..=60 ℃`).
    PodRoomTempC,
    /// Left-side bed temperature converted from heating level (`pod_left_bed_temp`, `10..=50 ℃`).
    PodLeftBedTempLevelC,
    /// Left-side target bed temperature converted from heating level (`pod_left_target_temp`, `10..=50 ℃`).
    PodLeftTargetTempLevelC,
    /// Right-side bed temperature converted from heating level (`pod_right_bed_temp`, `10..=50 ℃`).
    PodRightBedTempLevelC,
    /// Right-side target bed temperature converted from heating level (`pod_right_target_temp`, `10..=50 ℃`).
    PodRightTargetTempLevelC,
    /// Left-side active thermal regulation flag (`pod_left_heating`, `0..=1`).
    PodLeftHeatingActive,
    /// Right-side active thermal regulation flag (`pod_right_heating`, `0..=1`).
    PodRightHeatingActive,
    /// Latest sleep-session mean measured bed temperature `tempBedC` (`pod_night_bed_temp`, `10..=50 ℃`).
    PodNightMeasuredBedTempMeanC,
    /// Left adjustable-base torso elevation angle (`pod_left_torso_angle`, `0..=90 °`).
    PodLeftTorsoAngleDeg,
    /// Left adjustable-base leg elevation angle (`pod_left_leg_angle`, `0..=90 °`).
    PodLeftLegAngleDeg,
    /// Right adjustable-base torso elevation angle (`pod_right_torso_angle`, `0..=90 °`).
    PodRightTorsoAngleDeg,
    /// Right adjustable-base leg elevation angle (`pod_right_leg_angle`, `0..=90 °`).
    PodRightLegAngleDeg,
}

/// Static specification entry for a [`MetricId`].
#[derive(Debug, Clone, Copy)]
pub struct MetricSpec {
    /// Typed metric enum variant.
    pub id: MetricId,
    /// Persisted SQLite `metric_id` and northbound JSON wire key.
    pub wire_id: &'static str,
    /// Direct single-field provider JSON key for AirGradient payloads (`None` for composite bed endpoints).
    pub provider_field: Option<&'static str>,
    /// Canonical display/storage physical unit string.
    pub unit: &'static str,
    /// Default Chinese display label.
    pub default_label_zh: &'static str,
    /// Inclusive lower physical plausibility bound.
    pub plausible_min: f64,
    /// Inclusive upper physical plausibility bound.
    pub plausible_max: f64,
    /// Default cockpit display order (`1..=99`).
    pub default_order: u8,
    /// Whether enabled by default in room display settings.
    pub default_enabled: bool,
    /// True for legacy 8PSL `tvoc_ppb` metric (included dynamically when verified or requested).
    pub is_legacy_ag: bool,
    /// Physical domain (`AirGradientSpace` vs `BedMicroenvironment`).
    pub domain: MetricDomain,
}

impl MetricSpec {
    /// Checks whether `val` lies within `[self.plausible_min, self.plausible_max]` inclusive.
    #[must_use]
    pub fn is_plausible(&self, val: FiniteF64) -> bool {
        let x = val.get();
        x >= self.plausible_min && x <= self.plausible_max
    }
}

/// All 10 AirGradient indoor air metrics in canonical display order (`1..=10`).
pub const ALL_AG_METRICS: [MetricId; 10] = [
    MetricId::Pm25,
    MetricId::Co2,
    MetricId::Temperature,
    MetricId::Humidity,
    MetricId::TvocIndex,
    MetricId::Pm1,
    MetricId::Pm10,
    MetricId::NoxIndex,
    MetricId::Pm25Compensated,
    MetricId::TvocPpb,
];

/// Standard 9 AirGradient metrics (excluding legacy 8PSL `tvoc_ppb`).
pub const STANDARD_AG_METRICS: [MetricId; 9] = [
    MetricId::Pm25,
    MetricId::Co2,
    MetricId::Temperature,
    MetricId::Humidity,
    MetricId::TvocIndex,
    MetricId::Pm1,
    MetricId::Pm10,
    MetricId::NoxIndex,
    MetricId::Pm25Compensated,
];

/// All 14 non-biometric bed microenvironment metrics in canonical order.
pub const ALL_BED_MICROENV_METRICS: [MetricId; 14] = [
    MetricId::PodBedTempLevelC,
    MetricId::PodTargetBedTempLevelC,
    MetricId::PodRoomTempC,
    MetricId::PodLeftBedTempLevelC,
    MetricId::PodLeftTargetTempLevelC,
    MetricId::PodRightBedTempLevelC,
    MetricId::PodRightTargetTempLevelC,
    MetricId::PodLeftHeatingActive,
    MetricId::PodRightHeatingActive,
    MetricId::PodNightMeasuredBedTempMeanC,
    MetricId::PodLeftTorsoAngleDeg,
    MetricId::PodLeftLegAngleDeg,
    MetricId::PodRightTorsoAngleDeg,
    MetricId::PodRightLegAngleDeg,
];

/// Complete 24-metric catalog across both environmental domains.
pub const ALL_METRICS: [MetricId; 24] = [
    MetricId::Pm25,
    MetricId::Co2,
    MetricId::Temperature,
    MetricId::Humidity,
    MetricId::TvocIndex,
    MetricId::Pm1,
    MetricId::Pm10,
    MetricId::NoxIndex,
    MetricId::Pm25Compensated,
    MetricId::TvocPpb,
    MetricId::PodBedTempLevelC,
    MetricId::PodTargetBedTempLevelC,
    MetricId::PodRoomTempC,
    MetricId::PodLeftBedTempLevelC,
    MetricId::PodLeftTargetTempLevelC,
    MetricId::PodRightBedTempLevelC,
    MetricId::PodRightTargetTempLevelC,
    MetricId::PodLeftHeatingActive,
    MetricId::PodRightHeatingActive,
    MetricId::PodNightMeasuredBedTempMeanC,
    MetricId::PodLeftTorsoAngleDeg,
    MetricId::PodLeftLegAngleDeg,
    MetricId::PodRightTorsoAngleDeg,
    MetricId::PodRightLegAngleDeg,
];

impl MetricId {
    /// Returns the static [`MetricSpec`] for this metric.
    #[must_use]
    pub const fn spec(self) -> MetricSpec {
        match self {
            Self::Pm25 => MetricSpec {
                id: self,
                wire_id: "pm2_5",
                provider_field: Some("pm02"),
                unit: "µg/m³",
                default_label_zh: "PM2.5",
                plausible_min: 0.0,
                plausible_max: 5_000.0,
                default_order: 1,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::Co2 => MetricSpec {
                id: self,
                wire_id: "co2",
                provider_field: Some("rco2"),
                unit: "ppm",
                default_label_zh: "二氧化碳",
                plausible_min: 0.0,
                plausible_max: 40_000.0,
                default_order: 2,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::Temperature => MetricSpec {
                id: self,
                wire_id: "temperature",
                provider_field: Some("atmp"),
                unit: "℃",
                default_label_zh: "温度",
                plausible_min: -40.0,
                plausible_max: 85.0,
                default_order: 3,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::Humidity => MetricSpec {
                id: self,
                wire_id: "humidity",
                provider_field: Some("rhum"),
                unit: "%RH",
                default_label_zh: "相对湿度",
                plausible_min: 0.0,
                plausible_max: 100.0,
                default_order: 4,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::TvocIndex => MetricSpec {
                id: self,
                wire_id: "tvoc_index",
                provider_field: Some("tvocIndex"),
                unit: "指数",
                default_label_zh: "TVOC指数",
                plausible_min: 0.0,
                plausible_max: 500.0,
                default_order: 5,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::Pm1 => MetricSpec {
                id: self,
                wire_id: "pm1",
                provider_field: Some("pm01"),
                unit: "µg/m³",
                default_label_zh: "PM1.0",
                plausible_min: 0.0,
                plausible_max: 5_000.0,
                default_order: 6,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::Pm10 => MetricSpec {
                id: self,
                wire_id: "pm10",
                provider_field: Some("pm10"),
                unit: "µg/m³",
                default_label_zh: "PM10",
                plausible_min: 0.0,
                plausible_max: 5_000.0,
                default_order: 7,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::NoxIndex => MetricSpec {
                id: self,
                wire_id: "nox_index",
                provider_field: Some("noxIndex"),
                unit: "指数",
                default_label_zh: "NOx指数",
                plausible_min: 0.0,
                plausible_max: 500.0,
                default_order: 8,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::Pm25Compensated => MetricSpec {
                id: self,
                wire_id: "pm2_5_compensated",
                provider_field: Some("pm02Compensated"),
                unit: "µg/m³",
                default_label_zh: "PM2.5（校正）",
                plausible_min: 0.0,
                plausible_max: 5_000.0,
                default_order: 9,
                default_enabled: false,
                is_legacy_ag: false,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::TvocPpb => MetricSpec {
                id: self,
                wire_id: "tvoc_ppb",
                provider_field: Some("tvoc"),
                unit: "ppb",
                default_label_zh: "TVOC浓度",
                plausible_min: 0.0,
                plausible_max: 60_000.0,
                default_order: 10,
                default_enabled: true,
                is_legacy_ag: true,
                domain: MetricDomain::AirGradientSpace,
            },
            Self::PodBedTempLevelC => MetricSpec {
                id: self,
                wire_id: "pod_bed_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "床温",
                plausible_min: 10.0,
                plausible_max: 50.0,
                default_order: 4,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodTargetBedTempLevelC => MetricSpec {
                id: self,
                wire_id: "pod_target_bed_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "目标床温",
                plausible_min: 10.0,
                plausible_max: 50.0,
                default_order: 5,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodRoomTempC => MetricSpec {
                id: self,
                wire_id: "pod_room_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "室温",
                plausible_min: -10.0,
                plausible_max: 60.0,
                default_order: 6,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodLeftBedTempLevelC => MetricSpec {
                id: self,
                wire_id: "pod_left_bed_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "左侧床温",
                plausible_min: 10.0,
                plausible_max: 50.0,
                default_order: 7,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodLeftTargetTempLevelC => MetricSpec {
                id: self,
                wire_id: "pod_left_target_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "左侧目标床温",
                plausible_min: 10.0,
                plausible_max: 50.0,
                default_order: 8,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodRightBedTempLevelC => MetricSpec {
                id: self,
                wire_id: "pod_right_bed_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "右侧床温",
                plausible_min: 10.0,
                plausible_max: 50.0,
                default_order: 9,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodRightTargetTempLevelC => MetricSpec {
                id: self,
                wire_id: "pod_right_target_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "右侧目标床温",
                plausible_min: 10.0,
                plausible_max: 50.0,
                default_order: 10,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodLeftHeatingActive => MetricSpec {
                id: self,
                wire_id: "pod_left_heating",
                provider_field: None,
                unit: "",
                default_label_zh: "左侧温控运行",
                plausible_min: 0.0,
                plausible_max: 1.0,
                default_order: 11,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodRightHeatingActive => MetricSpec {
                id: self,
                wire_id: "pod_right_heating",
                provider_field: None,
                unit: "",
                default_label_zh: "右侧温控运行",
                plausible_min: 0.0,
                plausible_max: 1.0,
                default_order: 12,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodNightMeasuredBedTempMeanC => MetricSpec {
                id: self,
                wire_id: "pod_night_bed_temp",
                provider_field: None,
                unit: "℃",
                default_label_zh: "全夜床体温度",
                plausible_min: 10.0,
                plausible_max: 50.0,
                default_order: 13,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodLeftTorsoAngleDeg => MetricSpec {
                id: self,
                wire_id: "pod_left_torso_angle",
                provider_field: None,
                unit: "°",
                default_label_zh: "左侧背部抬升",
                plausible_min: 0.0,
                plausible_max: 90.0,
                default_order: 14,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodLeftLegAngleDeg => MetricSpec {
                id: self,
                wire_id: "pod_left_leg_angle",
                provider_field: None,
                unit: "°",
                default_label_zh: "左侧腿部抬升",
                plausible_min: 0.0,
                plausible_max: 90.0,
                default_order: 15,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodRightTorsoAngleDeg => MetricSpec {
                id: self,
                wire_id: "pod_right_torso_angle",
                provider_field: None,
                unit: "°",
                default_label_zh: "右侧背部抬升",
                plausible_min: 0.0,
                plausible_max: 90.0,
                default_order: 16,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
            Self::PodRightLegAngleDeg => MetricSpec {
                id: self,
                wire_id: "pod_right_leg_angle",
                provider_field: None,
                unit: "°",
                default_label_zh: "右侧腿部抬升",
                plausible_min: 0.0,
                plausible_max: 90.0,
                default_order: 17,
                default_enabled: true,
                is_legacy_ag: false,
                domain: MetricDomain::BedMicroenvironment,
            },
        }
    }

    /// Returns the canonical wire/SQLite key (e.g. `"pm2_5"`, `"pod_bed_temp"`).
    #[must_use]
    pub const fn wire_id(self) -> &'static str {
        self.spec().wire_id
    }

    /// Parses a wire/SQLite `metric_id` string into a typed [`MetricId`].
    ///
    /// Excluded biometric metric IDs (`pod_heart_rate`, `pod_hrv`, `pod_respiratory_rate`) return
    /// [`TypesError::UnknownMetricId`].
    ///
    /// # Errors
    /// Returns [`TypesError::UnknownMetricId`] if `raw` does not match one of the 24 allowed metrics.
    pub fn from_wire_id(raw: &str) -> Result<Self, TypesError> {
        match raw {
            "pm2_5" => Ok(Self::Pm25),
            "co2" => Ok(Self::Co2),
            "temperature" => Ok(Self::Temperature),
            "humidity" => Ok(Self::Humidity),
            "tvoc_index" => Ok(Self::TvocIndex),
            "pm1" => Ok(Self::Pm1),
            "pm10" => Ok(Self::Pm10),
            "nox_index" => Ok(Self::NoxIndex),
            "pm2_5_compensated" => Ok(Self::Pm25Compensated),
            "tvoc_ppb" => Ok(Self::TvocPpb),
            "pod_bed_temp" => Ok(Self::PodBedTempLevelC),
            "pod_target_bed_temp" => Ok(Self::PodTargetBedTempLevelC),
            "pod_room_temp" => Ok(Self::PodRoomTempC),
            "pod_left_bed_temp" => Ok(Self::PodLeftBedTempLevelC),
            "pod_left_target_temp" => Ok(Self::PodLeftTargetTempLevelC),
            "pod_right_bed_temp" => Ok(Self::PodRightBedTempLevelC),
            "pod_right_target_temp" => Ok(Self::PodRightTargetTempLevelC),
            "pod_left_heating" => Ok(Self::PodLeftHeatingActive),
            "pod_right_heating" => Ok(Self::PodRightHeatingActive),
            "pod_night_bed_temp" => Ok(Self::PodNightMeasuredBedTempMeanC),
            "pod_left_torso_angle" => Ok(Self::PodLeftTorsoAngleDeg),
            "pod_left_leg_angle" => Ok(Self::PodLeftLegAngleDeg),
            "pod_right_torso_angle" => Ok(Self::PodRightTorsoAngleDeg),
            "pod_right_leg_angle" => Ok(Self::PodRightLegAngleDeg),
            other => Err(TypesError::UnknownMetricId(other.to_owned())),
        }
    }

    /// Returns `true` if this metric belongs to the AirGradient ambient space domain.
    #[must_use]
    pub fn is_airgradient_space(self) -> bool {
        self.spec().domain == MetricDomain::AirGradientSpace
    }

    /// Returns `true` if this metric is one of the 4 PTDS P0 cross-space environment window metrics
    /// (`temperature`, `humidity`, `co2`, `pm2_5`).
    #[must_use]
    pub const fn is_ptds_window_metric(self) -> bool {
        matches!(
            self,
            Self::Temperature | Self::Humidity | Self::Co2 | Self::Pm25
        )
    }
}

impl fmt::Display for MetricId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.wire_id())
    }
}

impl FromStr for MetricId {
    type Err = TypesError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_wire_id(s)
    }
}

impl Serialize for MetricId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.wire_id())
    }
}

impl<'de> Deserialize<'de> for MetricId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::from_wire_id(&raw).map_err(de::Error::custom)
    }
}

/// Returns `true` when `wire_id` is one of the historical biometric metrics excluded by `[AMBIGUITY-03] = A`.
#[must_use]
pub fn is_excluded_biometric_metric_id(wire_id: &str) -> bool {
    EXCLUDED_BIOMETRIC_WIRE_IDS.contains(&wire_id)
}

/// Checks in `O(log n)` time whether a provider JSON field name is on the 32-field privacy/internal blacklist.
#[must_use]
pub fn is_forbidden_provider_field(field: &str) -> bool {
    FORBIDDEN_PROVIDER_FIELDS.binary_search(&field).is_ok()
}

/// Converts an Eight Sleep raw heating level (`-100.0..=100.0`, clamped outside bounds) into Celsius
/// (`13.0..=44.0`) using [`RAW_TO_CELSIUS_MAP`] with exact Python `min(..., key=abs(k - lvl))` tie-breaking.
#[must_use]
pub fn heating_level_to_celsius(raw_level: FiniteF64) -> FiniteF64 {
    let clamped = raw_level.get().clamp(-100.0, 100.0);
    let mut best_celsius: u8 = 27;
    let mut best_dist = f64::INFINITY;
    for &(raw_key, celsius) in &RAW_TO_CELSIUS_MAP {
        let dist = (f64::from(raw_key) - clamped).abs();
        if dist < best_dist {
            best_dist = dist;
            best_celsius = celsius;
        }
    }
    // `best_celsius` is an integer in 13..=44, which is guaranteed finite; fallback to ZERO is unreachable.
    FiniteF64::try_new(f64::from(best_celsius)).unwrap_or(FiniteF64::ZERO)
}

/// Advertised metric capability descriptor matching `/api/v1/sources/capabilities`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityDescriptor {
    /// Wire metric identifier (`"pm2_5"`, `"co2"`, ...).
    pub metric_id: MetricId,
    /// Canonical unit string (`"µg/m³"`, `"ppm"`, ...).
    pub canonical_unit: &'static str,
    /// Chinese human-readable description.
    pub description_zh: &'static str,
    /// Field verification status (`VERIFIED` vs `DOC_ONLY`).
    pub availability: MetricAvailability,
    /// Always `true` for allowlisted environmental metrics.
    pub visibility_allowed: bool,
    /// Always `ENVIRONMENT`.
    pub sensitivity: MetricSensitivity,
}

/// Builds the ordered AirGradient metric capability list matching legacy `catalog.capabilities()`.
#[must_use]
pub fn build_ag_capabilities(
    verified_metrics: &BTreeSet<MetricId>,
    include_legacy: bool,
) -> Vec<CapabilityDescriptor> {
    let include_tvoc_ppb = include_legacy || verified_metrics.contains(&MetricId::TvocPpb);
    let slice: &[MetricId] = if include_tvoc_ppb {
        &ALL_AG_METRICS
    } else {
        &STANDARD_AG_METRICS
    };
    slice
        .iter()
        .copied()
        .map(|id| {
            let spec = id.spec();
            CapabilityDescriptor {
                metric_id: id,
                canonical_unit: spec.unit,
                description_zh: spec.default_label_zh,
                availability: if verified_metrics.contains(&id) {
                    MetricAvailability::Verified
                } else {
                    MetricAvailability::DocOnly
                },
                visibility_allowed: true,
                sensitivity: MetricSensitivity::Environment,
            }
        })
        .collect()
}
