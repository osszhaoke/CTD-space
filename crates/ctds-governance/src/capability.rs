//! Unforgeable capability tokens (`ReadAccessCap`, `LoopbackAdminCap`) and structural read-only
//! MQTT protocol boundary definitions.

use std::net::IpAddr;

use ctds_types::{SecretString, SensorHexId};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::error::GovernanceError;

/// Proof-of-authorization token required by all northbound read-only query ports.
///
/// Private unit field prevents construction outside `ctds-governance::access`, guaranteeing at
/// compile time that no handler can invoke `QueryService` methods without first passing peer-IP
/// and DNS-rebinding `Host` verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadAccessCap {
    _private: (),
}

impl ReadAccessCap {
    pub(crate) const fn mint() -> Self {
        Self { _private: () }
    }

    /// Mints a local internal read capability for CLI / self-test in-process inspection.
    ///
    /// Never exposed to network handlers without [`crate::access::authorize_read_access`].
    #[must_use]
    pub const fn local_in_process() -> Self {
        Self { _private: () }
    }
}

/// Proof-of-authorization token required by loopback-only administrative display mutations.
///
/// Even when `--lan` read sharing is enabled, [`crate::access::authorize_loopback_admin`] mints
/// this token **only** for loopback (or permitted container-host bridge) peers carrying a valid
/// local `Host` and `Origin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopbackAdminCap {
    _private: (),
}

impl LoopbackAdminCap {
    pub(crate) const fn mint() -> Self {
        Self { _private: () }
    }

    /// Mints a local CLI operator admin capability for in-process CLI initialization/self-test.
    #[must_use]
    pub const fn local_cli_operator() -> Self {
        Self { _private: () }
    }
}

/// Closed set of outbound MQTT control packets permitted from CTDS's read-only MQTT sink/subscriber.
///
/// ## Compile-Time Read-Only Invariant
/// MQTT packet type `3` (`PUBLISH`, `0x30..=0x3F`) is **physically absent** from this enum:
/// CTDS cannot express or transmit any outbound `PUBLISH` command/configuration payload to a sensor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOnlyMqttOutbound {
    /// Server `CONNACK` (`0x20`) acknowledging or rejecting a sensor connection.
    ConnAck {
        /// MQTT protocol level (`4` for v3.1.1, `5` for v5.0).
        proto_level: u8,
        /// Return/reason code (`0x00` accepted, `0x04`/`0x05`/`0x87` auth rejected, etc.).
        reason_code: u8,
    },
    /// `PUBACK` (`0x40`) acknowledging QoS 1 incoming sensor reading.
    PubAck {
        /// MQTT protocol level (`4` or `5`).
        proto_level: u8,
        /// Non-zero MQTT packet identifier.
        packet_id: u16,
    },
    /// `PUBREC` (`0x50`) step-1 acknowledgement for QoS 2 incoming reading.
    PubRec {
        /// MQTT protocol level (`4` or `5`).
        proto_level: u8,
        /// Non-zero MQTT packet identifier.
        packet_id: u16,
    },
    /// `PUBCOMP` (`0x70`) step-2 completion for QoS 2 `PUBREL`.
    PubComp {
        /// MQTT protocol level (`4` or `5`).
        proto_level: u8,
        /// Non-zero MQTT packet identifier.
        packet_id: u16,
    },
    /// Client `SUBSCRIBE` (`0x82`) used ONLY in subscriber mode on `airgradient/readings/<id>`.
    SubscribeReadings {
        /// MQTT protocol level (`4` or `5`).
        proto_level: u8,
        /// Non-zero MQTT packet identifier.
        packet_id: u16,
        /// Validated read-only telemetry topic (`airgradient/readings/<hex>` or `airgradient/readings/+`).
        readings_topic_filter: String,
    },
    /// Server `SUBACK` (`0x90`) unconditionally returning `0x80` Failure so CTDS's embedded
    /// listener never acts as a message-forwarding broker.
    SubAckRefused {
        /// MQTT protocol level (`4` or `5`).
        proto_level: u8,
        /// Packet identifier echoed from client `SUBSCRIBE`.
        packet_id: u16,
    },
    /// Client `CONNECT` (`0x10`) used ONLY in outbound subscriber mode to an existing broker.
    SubscriberConnect {
        /// MQTT protocol level (`4` for v3.1.1).
        proto_level: u8,
        /// Client identifier (`"ctds-readonly-sub"`).
        client_id: String,
        /// Keep-alive interval in seconds.
        keep_alive_secs: u16,
    },
    /// Keep-alive `PINGREQ` (`0xC0`).
    PingReq,
    /// Keep-alive `PINGRESP` (`0xD0`).
    PingResp,
    /// Clean `DISCONNECT` (`0xE0`).
    Disconnect,
}

impl ReadOnlyMqttOutbound {
    /// Returns the fixed-header control packet type byte (`(type_nibble << 4) | flags`),
    /// guaranteed never to lie in `0x30..=0x3F` (`PUBLISH`).
    #[must_use]
    pub const fn fixed_header_first_byte(&self) -> u8 {
        match self {
            Self::SubscriberConnect { .. } => 0x10,
            Self::ConnAck { .. } => 0x20,
            Self::PubAck { .. } => 0x40,
            Self::PubRec { .. } => 0x50,
            Self::PubComp { .. } => 0x70,
            Self::SubscribeReadings { .. } => 0x82,
            Self::SubAckRefused { .. } => 0x90,
            Self::PingReq => 0xC0,
            Self::PingResp => 0xD0,
            Self::Disconnect => 0xE0,
        }
    }

    /// Returns `true` if and only if the packet header is strictly non-`PUBLISH` (`(byte & 0xF0) != 0x30`).
    #[must_use]
    pub const fn is_guaranteed_non_publish(&self) -> bool {
        (self.fixed_header_first_byte() & 0xF0) != 0x30
    }
}

/// Unwraps IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d` -> `IpAddr::V4(a.b.c.d)`).
#[must_use]
pub const fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
    }
}

/// Checks whether a TCP peer IP is permitted to connect to CTDS's local MQTT listener
/// (loopback, RFC 1918 / RFC 4193 ULA private LAN, or link-local; rejects unspecified, multicast, and public WAN).
#[must_use]
pub fn is_allowed_mqtt_peer_ip(peer_ip: IpAddr) -> bool {
    match canonical_ip(peer_ip) {
        IpAddr::V4(v4) => {
            if v4.is_unspecified() || v4.is_multicast() || v4.is_broadcast() {
                return false;
            }
            v4.is_loopback() || v4.is_private() || v4.is_link_local()
        }
        IpAddr::V6(v6) => {
            if v6.is_unspecified() || v6.is_multicast() {
                return false;
            }
            let seg0 = v6.segments().first().copied().unwrap_or(0);
            let is_ula = (seg0 & 0xfe00) == 0xfc00;
            let is_link_local = (seg0 & 0xffc0) == 0xfe80;
            v6.is_loopback() || is_ula || is_link_local
        }
    }
}

/// Validates an incoming MQTT `PUBLISH` topic: must match `^airgradient/readings/([0-9a-fA-F]{6,16})$`
/// with no NUL bytes, wildcards, or control sub-paths, and must match `expected_sensor` if bound.
///
/// # Errors
/// Returns [`GovernanceError::MqttTopicRejected`] for any non-readings or malformed topic, or
/// [`GovernanceError::MqttSensorMismatch`] if the parsed sensor ID differs from `expected_sensor`.
pub fn validate_airgradient_readings_topic(
    topic: &str,
    expected_sensor: Option<&SensorHexId>,
) -> Result<SensorHexId, GovernanceError> {
    if topic.bytes().any(|b| b == 0) {
        return Err(GovernanceError::MqttTopicRejected);
    }
    let Some(sensor_part) = topic.strip_prefix("airgradient/readings/") else {
        return Err(GovernanceError::MqttTopicRejected);
    };
    let sensor = SensorHexId::parse(sensor_part).map_err(|_| GovernanceError::MqttTopicRejected)?;
    if let Some(expected) = expected_sensor {
        if &sensor != expected {
            return Err(GovernanceError::MqttSensorMismatch);
        }
    }
    Ok(sensor)
}

/// Verifies a candidate credential byte slice against `expected` in constant time without
/// leaking the secret's length through early short-circuiting.
///
/// Both inputs are hashed with SHA-256 into fixed 32-byte digests and compared via
/// `subtle::ConstantTimeEq`, combined with a constant-time length equality mask so SHA-256
/// domain collisions or length timing differences cannot leak secret structure.
#[must_use]
pub fn verify_constant_time_secret(expected: &SecretString, candidate: &[u8]) -> bool {
    let exp_bytes = expected.expose_secret().as_bytes();
    let exp_hash = Sha256::digest(exp_bytes);
    let cand_hash = Sha256::digest(candidate);
    let hashes_eq = exp_hash.ct_eq(&cand_hash);
    let len_eq = exp_bytes.len().ct_eq(&candidate.len());
    bool::from(hashes_eq & len_eq)
}
