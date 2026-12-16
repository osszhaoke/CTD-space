//! Error hierarchy for Tier 1 sovereignty, capability, sanitization, and protocol policy checks.

use std::net::IpAddr;

use thiserror::Error;

/// Error returned when a cross-boundary access, protocol, or sanitization policy check fails.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum GovernanceError {
    /// Underlying Tier 0 domain primitive error.
    #[error(transparent)]
    Types(#[from] ctds_types::TypesError),

    /// HTTP peer IP was outside loopback (or outside permitted LAN/container read networks).
    /// Maps to HTTP `403 {"error": "LOOPBACK_ONLY"}`.
    #[error("LOOPBACK_ONLY (peer {peer})")]
    LoopbackOnly {
        /// Rejected client socket IP address.
        peer: IpAddr,
    },

    /// HTTP `Host` header failed DNS-rebinding allowlist validation.
    /// Maps to HTTP `421 {"error": "HOST_NOT_ALLOWED"}`.
    #[error("HOST_NOT_ALLOWED")]
    HostNotAllowed,

    /// HTTP `Origin` header on state-changing admin endpoint failed loopback origin validation.
    /// Maps to HTTP `403 {"error": "ORIGIN_NOT_ALLOWED"}`.
    #[error("ORIGIN_NOT_ALLOWED")]
    OriginNotAllowed,

    /// Invalid CIDR subnet expression in access policy configuration.
    #[error("invalid CIDR subnet `{0}`")]
    InvalidCidr(String),

    /// Provider JSON still contained an unstripped forbidden or biometric field.
    #[error("payload contains forbidden or biometric field `{field}`")]
    ForbiddenFieldPresent {
        /// Offending field name.
        field: String,
    },

    /// Local MQTT peer IP was outside private/loopback/link-local LAN boundaries.
    #[error("MQTT peer IP `{peer}` is outside allowed local networks")]
    MqttPeerNotAllowed {
        /// Rejected MQTT TCP peer IP.
        peer: IpAddr,
    },

    /// MQTT `PUBLISH` topic was not a valid `airgradient/readings/<hex>` telemetry topic.
    #[error("MQTT_TOPIC_REJECTED")]
    MqttTopicRejected,

    /// MQTT sensor hex ID in topic did not match the configured `mqtt_expected_sensor_id`.
    #[error("MQTT_SENSOR_MISMATCH")]
    MqttSensorMismatch,

    /// MQTT username/password constant-time verification failed.
    #[error("MQTT_AUTH_REJECTED")]
    MqttAuthRejected,

    /// Admin `PATCH /api/v1/admin/display-fields` payload violated field count, allowlist, or uniqueness rules.
    #[error("INVALID_FIELDS: {detail}")]
    InvalidDisplayFieldsPatch {
        /// Safe validation rejection detail.
        detail: String,
    },
}
