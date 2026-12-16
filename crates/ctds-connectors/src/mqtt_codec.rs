//! Zero-`unsafe`, panic-free MQTT v3.1.1 & v5.0 read-only wire codec, QoS 1 deduplicator,
//! and ledger ingestion pipeline (`mqtt_adapter.py` parity).
//!
//! ## Safety & Read-Only Invariants
//! 1. **Zero Unchecked Indexing**: Every byte access uses `.get(...)`, making buffer overreads
//!    or panics on malformed/fuzzed TCP streams impossible.
//! 2. **Structural Outbound Non-`PUBLISH` Proof**: [`encode_readonly_outbound`] accepts only
//!    [`ReadOnlyMqttOutbound`] (which has no `Publish` variant) and verifies `(byte0 & 0xF0) != 0x30`.
//! 3. **Honest Protocol Metadata**: MQTT attempts always record `http_status: None` and
//!    `ObservationTime::ReceiptOnly` (never fabricating HTTP codes or device timestamps).

use std::collections::VecDeque;
use std::sync::Mutex;

use ctds_core::{Clock, LedgerWriter, NodeConfig};
use ctds_governance::{
    validate_airgradient_readings_topic, verify_constant_time_secret, GovernanceError,
    ReadOnlyMqttOutbound,
};
use ctds_ledger::{NaturalEventKey, Sha256Digest};
use ctds_types::{
    DataProvenance, IngestionAttemptRecord, ObservationTime, SecretString, SourceDbStatus,
    UtcTimestamp,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::ag_http::{
    next_attempt_id, normalize_airgradient_payload, AgMappingProfile, AgNormalizeContext,
    AG_MAX_PAYLOAD_BYTES,
};
use crate::error::ConnectorError;

/// Canonical MQTT attempt outcome: valid telemetry frame ingested.
pub const MQTT_OK: &str = "MQTT_OK";
/// Canonical MQTT attempt outcome: QoS 1 retransmission or burst duplicate suppressed.
pub const MQTT_DUPLICATE: &str = "MQTT_DUPLICATE";
/// Canonical MQTT attempt outcome: non-readings/control topic rejected.
pub const MQTT_TOPIC_REJECTED: &str = "MQTT_TOPIC_REJECTED";
/// Canonical MQTT attempt outcome: sensor hex ID in topic differed from bound sensor.
pub const MQTT_SENSOR_MISMATCH: &str = "MQTT_SENSOR_MISMATCH";
/// Canonical MQTT attempt outcome: packet or JSON payload exceeded `max_bytes`.
pub const MQTT_TOO_LARGE: &str = "MQTT_TOO_LARGE";
/// Canonical MQTT attempt outcome: username/password rejected (`CONNACK 0x04/0x05/0x86`).
pub const MQTT_AUTH_REJECTED: &str = "MQTT_AUTH_REJECTED";
/// Canonical MQTT attempt outcome: socket disconnected or `PINGRESP` timed out.
pub const MQTT_DISCONNECTED: &str = "MQTT_DISCONNECTED";

/// Notice emitted on the optional supervisor outcome channel after each MQTT event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttOutcomeNotice {
    /// Canonical `MQTT_*` or `INVALID_PAYLOAD` outcome code.
    pub outcome: &'static str,
    /// UTC timestamp when the outcome was recorded.
    pub at: UtcTimestamp,
}

/// Wire-level MQTT frame decoding failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MqttWireError {
    /// Clean EOF on packet boundary before any byte of a new frame was read.
    CleanEof,
    /// Socket closed or errored mid-frame.
    ConnectionClosed,
    /// First packet was not `CONNECT` when `expected_ptype == Some(1)` (fast-drop without logging error attempt).
    UnexpectedInitialPacket {
        /// Observed upper 4-bit control packet type.
        packet_type: u8,
    },
    /// Remaining length exceeded `max_bytes` (`MQTT_TOO_LARGE`).
    TooLarge,
    /// Malformed varint, invalid UTF-8, embedded NUL (`\0`), unsupported protocol, or QoS 3 (`INVALID_PAYLOAD`).
    InvalidPayload(&'static str),
}

/// Parsed inbound MQTT `CONNECT` header & credentials (`client_id` is discarded for privacy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedMqttConnect {
    /// Protocol level (`3` for MQIsdp v3.1, `4` for MQTT v3.1.1, `5` for MQTT v5.0).
    pub protocol_level: u8,
    /// Client-requested keep-alive interval in seconds.
    pub keep_alive_secs: u16,
    /// Optional UTF-8 username.
    pub username: Option<String>,
    /// Optional raw password bytes.
    pub password: Option<Vec<u8>>,
}

/// Parsed inbound MQTT `PUBLISH` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedMqttPublish {
    /// `DUP` retransmission flag (`first_byte & 0x08 != 0`).
    pub dup: bool,
    /// QoS level (`0`, `1`, or `2`).
    pub qos: u8,
    /// 16-bit packet identifier (`Some` iff `qos > 0`).
    pub packet_id: Option<u16>,
    /// Validated NUL-free UTF-8 topic string.
    pub topic: String,
    /// Raw application payload bytes.
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone)]
struct DedupEntry {
    topic_sha: Sha256Digest,
    payload_sha: Sha256Digest,
    seen_epoch_ms: i64,
}

/// Bounded time-window deduplicator for QoS 1 retransmissions and burst duplicates (`MqttDeduplicator` parity).
pub struct MqttDeduplicator {
    window_ms: i64,
    dup_flag_window_ms: i64,
    max_entries: usize,
    entries: Mutex<VecDeque<DedupEntry>>,
}

impl std::fmt::Debug for MqttDeduplicator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MqttDeduplicator")
            .field("window_ms", &self.window_ms)
            .field("dup_flag_window_ms", &self.dup_flag_window_ms)
            .field("max_entries", &self.max_entries)
            .finish_non_exhaustive()
    }
}

impl MqttDeduplicator {
    /// Creates a bounded deduplicator with normal `window_secs` (e.g. `15.0`), extended `dup_flag_window_secs`
    /// (`120.0` when MQTT `DUP=1`), and ring capacity `max_entries` (`256`).
    #[must_use]
    pub fn new(window_secs: f64, dup_flag_window_secs: f64, max_entries: usize) -> Self {
        let win_ms = ((window_secs.max(0.0)) * 1_000.0).round() as i64;
        let dup_ms = ((dup_flag_window_secs.max(0.0)) * 1_000.0).round() as i64;
        let cap = max_entries.max(1);
        Self {
            window_ms: win_ms,
            dup_flag_window_ms: dup_ms,
            max_entries: cap,
            entries: Mutex::new(VecDeque::with_capacity(cap)),
        }
    }

    /// Returns `true` if `(topic_sha, payload_sha)` was already seen within the active window
    /// (allowing up to `-5000 ms` minor NTP backward slew); otherwise records it and returns `false`.
    #[must_use]
    pub fn check_and_record(
        &self,
        topic_sha: Sha256Digest,
        payload_sha: Sha256Digest,
        rx_at: UtcTimestamp,
        dup_flag: bool,
    ) -> bool {
        let rx_ms = rx_at.as_unix_millis();
        let eff_window_ms = if dup_flag {
            self.window_ms.max(self.dup_flag_window_ms)
        } else {
            self.window_ms
        };

        let Ok(mut guard) = self.entries.lock() else {
            return false;
        };

        if eff_window_ms > 0 {
            for prev in guard.iter().rev() {
                let age_ms = rx_ms.saturating_sub(prev.seen_epoch_ms);
                if prev.topic_sha == topic_sha
                    && prev.payload_sha == payload_sha
                    && (-5_000..=eff_window_ms).contains(&age_ms)
                {
                    return true;
                }
            }
        }

        if guard.len() >= self.max_entries {
            guard.pop_front();
        }
        guard.push_back(DedupEntry {
            topic_sha,
            payload_sha,
            seen_epoch_ms: rx_ms,
        });
        false
    }
}

/// Encodes an MQTT Remaining Length integer (`0..=268_435_455`) into `1..=4` variable-length bytes.
///
/// # Errors
/// Returns [`ConnectorError::PayloadTooLarge`] if `len > 268_435_455`.
pub fn encode_remaining_length(mut len: usize) -> Result<Vec<u8>, ConnectorError> {
    if len > 268_435_455 {
        return Err(ConnectorError::PayloadTooLarge {
            outcome_code: MQTT_TOO_LARGE,
            max_bytes: 268_435_455,
        });
    }
    let mut out = Vec::with_capacity(4);
    loop {
        let mut digit = u8::try_from(len % 128).unwrap_or(0);
        len /= 128;
        if len > 0 {
            digit |= 0x80;
        }
        out.push(digit);
        if len == 0 {
            break;
        }
    }
    Ok(out)
}

/// Decodes an MQTT variable-byte integer from `buf` starting at `pos`, returning `(value, next_pos)`.
///
/// # Errors
/// Returns [`MqttWireError::InvalidPayload`] if truncated or exceeding 4 continuation bytes.
pub fn decode_varint_from_slice(
    buf: &[u8],
    mut pos: usize,
) -> Result<(usize, usize), MqttWireError> {
    let mut multiplier: usize = 1;
    let mut value: usize = 0;
    for _ in 0..4 {
        let Some(&b) = buf.get(pos) else {
            return Err(MqttWireError::InvalidPayload("truncated MQTT varint"));
        };
        pos += 1;
        value = value.saturating_add(usize::from(b & 0x7F).saturating_mul(multiplier));
        if (b & 0x80) == 0 {
            return Ok((value, pos));
        }
        multiplier = multiplier.saturating_mul(128);
    }
    Err(MqttWireError::InvalidPayload(
        "malformed 5-byte MQTT varint",
    ))
}

/// Decodes a 2-byte big-endian length-prefixed MQTT UTF-8 string from `buf[pos..]`, rejecting
/// invalid UTF-8 and embedded NUL (`\0`) characters per MQTT v3.1.1 §1.5.3.
///
/// # Errors
/// Returns [`MqttWireError::InvalidPayload`] on truncation, bad UTF-8, or embedded `\0`.
pub fn decode_mqtt_utf8(buf: &[u8], pos: usize) -> Result<(&str, usize), MqttWireError> {
    let len = read_u16_be(buf, pos)? as usize;
    let start = pos + 2;
    let end = start + len;
    let Some(raw) = buf.get(start..end) else {
        return Err(MqttWireError::InvalidPayload("truncated MQTT UTF-8 string"));
    };
    let s = std::str::from_utf8(raw)
        .map_err(|_| MqttWireError::InvalidPayload("invalid UTF-8 in MQTT string"))?;
    if s.bytes().any(|b| b == 0) {
        return Err(MqttWireError::InvalidPayload(
            "NUL character forbidden in MQTT UTF-8 string",
        ));
    }
    Ok((s, end))
}

fn read_u16_be(buf: &[u8], pos: usize) -> Result<u16, MqttWireError> {
    let Some(&hi) = buf.get(pos) else {
        return Err(MqttWireError::InvalidPayload("truncated u16 length"));
    };
    let Some(&lo) = buf.get(pos + 1) else {
        return Err(MqttWireError::InvalidPayload("truncated u16 length"));
    };
    Ok((u16::from(hi) << 8) | u16::from(lo))
}

fn write_mqtt_utf8(s: &str, out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    let len_u16 = u16::try_from(s.len()).map_err(|_| ConnectorError::InvalidPayload {
        reason: "MQTT UTF-8 string exceeds 65535 bytes".to_owned(),
    })?;
    out.extend_from_slice(&len_u16.to_be_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

/// Reads one complete MQTT packet `(first_byte, remaining_body)` from `reader` with size ceiling `max_bytes`.
///
/// When `expected_ptype` is `Some(1)` (`CONNECT`), any non-`CONNECT` first byte returns
/// [`MqttWireError::UnexpectedInitialPacket`] immediately on the first byte without reading further.
///
/// # Errors
/// Returns [`MqttWireError`] on EOF, truncation, malformed varint, or `rem_len > max_bytes`.
pub async fn read_mqtt_packet<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
    expected_ptype: Option<u8>,
) -> Result<(u8, Vec<u8>), MqttWireError> {
    let mut first_buf = [0u8; 1];
    match reader.read(&mut first_buf).await {
        Ok(0) => return Err(MqttWireError::CleanEof),
        Ok(_) => {}
        Err(_) => return Err(MqttWireError::ConnectionClosed),
    }
    let first = first_buf[0];
    if let Some(exp) = expected_ptype {
        if (first >> 4) != exp {
            return Err(MqttWireError::UnexpectedInitialPacket {
                packet_type: first >> 4,
            });
        }
    }

    let mut multiplier: usize = 1;
    let mut rem_len: usize = 0;
    let mut finished_varint = false;
    for _ in 0..4 {
        let mut b_buf = [0u8; 1];
        reader
            .read_exact(&mut b_buf)
            .await
            .map_err(|_| MqttWireError::ConnectionClosed)?;
        let b = b_buf[0];
        rem_len = rem_len.saturating_add(usize::from(b & 0x7F).saturating_mul(multiplier));
        if (b & 0x80) == 0 {
            finished_varint = true;
            break;
        }
        multiplier = multiplier.saturating_mul(128);
    }
    if !finished_varint {
        return Err(MqttWireError::InvalidPayload(
            "malformed MQTT remaining length varint",
        ));
    }
    if rem_len > max_bytes {
        return Err(MqttWireError::TooLarge);
    }

    let mut body = vec![0u8; rem_len];
    if rem_len > 0 {
        reader
            .read_exact(&mut body)
            .await
            .map_err(|_| MqttWireError::ConnectionClosed)?;
    }
    Ok((first, body))
}

/// Parses an MQTT v3.1 / v3.1.1 / v5.0 `CONNECT` packet body (`_parse_connect` parity).
///
/// # Errors
/// Returns [`MqttWireError::InvalidPayload`] if truncated, protocol name/level is unsupported,
/// or UTF-8 fields contain NUL/invalid sequences.
pub fn parse_connect_body(body: &[u8]) -> Result<ParsedMqttConnect, MqttWireError> {
    let (proto_name, mut pos) = decode_mqtt_utf8(body, 0)?;
    let Some(&proto_level) = body.get(pos) else {
        return Err(MqttWireError::InvalidPayload("truncated CONNECT level"));
    };
    let Some(&flags) = body.get(pos + 1) else {
        return Err(MqttWireError::InvalidPayload("truncated CONNECT flags"));
    };
    let keep_alive_secs = read_u16_be(body, pos + 2)?;
    pos += 4;

    let supported = matches!(
        (proto_name, proto_level),
        ("MQTT", 4) | ("MQTT", 5) | ("MQIsdp", 3)
    );
    if !supported {
        return Err(MqttWireError::InvalidPayload("unsupported MQTT protocol"));
    }

    if proto_level == 5 {
        let (prop_len, after_varint) = decode_varint_from_slice(body, pos)?;
        pos = after_varint.saturating_add(prop_len);
        if pos > body.len() {
            return Err(MqttWireError::InvalidPayload(
                "truncated MQTT v5 CONNECT properties",
            ));
        }
    }

    // Client Identifier (validated UTF-8 without NUL, intentionally discarded)
    let (_, after_cid) = decode_mqtt_utf8(body, pos)?;
    pos = after_cid;

    // Will Flag (0x04)
    if (flags & 0x04) != 0 {
        if proto_level == 5 {
            let (wprop_len, after_wvar) = decode_varint_from_slice(body, pos)?;
            pos = after_wvar.saturating_add(wprop_len);
            if pos > body.len() {
                return Err(MqttWireError::InvalidPayload(
                    "truncated MQTT v5 Will properties",
                ));
            }
        }
        let (_, after_wtopic) = decode_mqtt_utf8(body, pos)?;
        pos = after_wtopic;
        let wlen = read_u16_be(body, pos)? as usize;
        pos = pos.saturating_add(2).saturating_add(wlen);
        if pos > body.len() {
            return Err(MqttWireError::InvalidPayload("truncated Will payload"));
        }
    }

    let username = if (flags & 0x80) != 0 {
        let (u, next) = decode_mqtt_utf8(body, pos)?;
        pos = next;
        Some(u.to_owned())
    } else {
        None
    };

    let password = if (flags & 0x40) != 0 {
        let plen = read_u16_be(body, pos)? as usize;
        let start = pos + 2;
        let end = start + plen;
        let Some(pw_slice) = body.get(start..end) else {
            return Err(MqttWireError::InvalidPayload("truncated CONNECT password"));
        };
        Some(pw_slice.to_vec())
    } else {
        None
    };

    Ok(ParsedMqttConnect {
        protocol_level: proto_level,
        keep_alive_secs,
        username,
        password,
    })
}

/// Parses an MQTT v3.1.1 / v5.0 `PUBLISH` packet (`_parse_publish` parity).
///
/// # Errors
/// Returns [`MqttWireError::InvalidPayload`] if QoS is `3`, topic is malformed/contains NUL, or
/// packet ID / v5 properties are truncated.
pub fn parse_publish_packet(
    first_byte: u8,
    body: &[u8],
    proto_level: u8,
) -> Result<ParsedMqttPublish, MqttWireError> {
    let dup = (first_byte & 0x08) != 0;
    let qos = (first_byte >> 1) & 0x03;
    if qos == 3 {
        return Err(MqttWireError::InvalidPayload("invalid MQTT QoS 3"));
    }

    let (topic_ref, mut pos) = decode_mqtt_utf8(body, 0)?;
    let topic = topic_ref.to_owned();

    let packet_id = if qos > 0 {
        let pid = read_u16_be(body, pos)?;
        pos += 2;
        Some(pid)
    } else {
        None
    };

    if proto_level == 5 {
        let (prop_len, after_varint) = decode_varint_from_slice(body, pos)?;
        pos = after_varint.saturating_add(prop_len);
        if pos > body.len() {
            return Err(MqttWireError::InvalidPayload(
                "truncated MQTT v5 PUBLISH properties",
            ));
        }
    }

    let payload = body.get(pos..).unwrap_or(&[]).to_vec();
    Ok(ParsedMqttPublish {
        dup,
        qos,
        packet_id,
        topic,
        payload,
    })
}

/// Encodes a [`ReadOnlyMqttOutbound`] control packet into raw wire bytes.
///
/// Because [`ReadOnlyMqttOutbound`] physically omits a `Publish` variant, encoding an outbound
/// `PUBLISH` (`0x30..=0x3F`) is impossible at compile time, and double-checked before returning.
///
/// # Errors
/// Returns [`ConnectorError`] if any string or variable-length header exceeds MQTT bounds.
pub fn encode_readonly_outbound(
    pkt: &ReadOnlyMqttOutbound,
    sub_username: Option<&str>,
    sub_password: Option<&SecretString>,
) -> Result<Vec<u8>, ConnectorError> {
    let bytes = match pkt {
        ReadOnlyMqttOutbound::ConnAck {
            proto_level,
            reason_code,
        } => {
            if *proto_level == 5 {
                vec![0x20, 0x03, 0x00, *reason_code, 0x00]
            } else {
                vec![0x20, 0x02, 0x00, *reason_code]
            }
        }
        ReadOnlyMqttOutbound::PubAck {
            proto_level,
            packet_id,
        } => {
            let [hi, lo] = packet_id.to_be_bytes();
            if *proto_level == 5 {
                vec![0x40, 0x04, hi, lo, 0x00, 0x00]
            } else {
                vec![0x40, 0x02, hi, lo]
            }
        }
        ReadOnlyMqttOutbound::PubRec {
            proto_level,
            packet_id,
        } => {
            let [hi, lo] = packet_id.to_be_bytes();
            if *proto_level == 5 {
                vec![0x50, 0x04, hi, lo, 0x00, 0x00]
            } else {
                vec![0x50, 0x02, hi, lo]
            }
        }
        ReadOnlyMqttOutbound::PubComp {
            proto_level,
            packet_id,
        } => {
            let [hi, lo] = packet_id.to_be_bytes();
            if *proto_level == 5 {
                vec![0x70, 0x04, hi, lo, 0x00, 0x00]
            } else {
                vec![0x70, 0x02, hi, lo]
            }
        }
        ReadOnlyMqttOutbound::SubAckRefused {
            proto_level,
            packet_id,
        } => {
            let [hi, lo] = packet_id.to_be_bytes();
            if *proto_level == 5 {
                vec![0x90, 0x04, hi, lo, 0x00, 0x80]
            } else {
                vec![0x90, 0x03, hi, lo, 0x80]
            }
        }
        ReadOnlyMqttOutbound::SubscriberConnect {
            proto_level,
            client_id,
            keep_alive_secs,
        } => {
            let mut flags: u8 = 0x02; // Clean Session
            let mut payload = Vec::with_capacity(64);
            write_mqtt_utf8(client_id, &mut payload)?;
            if let Some(u) = sub_username {
                flags |= 0x80;
                write_mqtt_utf8(u, &mut payload)?;
            }
            if let Some(pw) = sub_password {
                flags |= 0x40;
                let pw_bytes = pw.expose_secret().as_bytes();
                let pw_len =
                    u16::try_from(pw_bytes.len()).map_err(|_| ConnectorError::InvalidPayload {
                        reason: "MQTT password exceeds 65535 bytes".to_owned(),
                    })?;
                payload.extend_from_slice(&pw_len.to_be_bytes());
                payload.extend_from_slice(pw_bytes);
            }
            let mut var_hdr = Vec::with_capacity(12 + payload.len());
            write_mqtt_utf8("MQTT", &mut var_hdr)?;
            var_hdr.push(*proto_level);
            var_hdr.push(flags);
            var_hdr.extend_from_slice(&keep_alive_secs.to_be_bytes());
            if *proto_level == 5 {
                var_hdr.push(0x00); // 0-length CONNECT properties
            }
            var_hdr.extend_from_slice(&payload);

            let mut frame = Vec::with_capacity(5 + var_hdr.len());
            frame.push(0x10);
            frame.extend_from_slice(&encode_remaining_length(var_hdr.len())?);
            frame.extend_from_slice(&var_hdr);
            frame
        }
        ReadOnlyMqttOutbound::SubscribeReadings {
            proto_level,
            packet_id,
            readings_topic_filter,
        } => {
            let mut body = Vec::with_capacity(8 + readings_topic_filter.len());
            body.extend_from_slice(&packet_id.to_be_bytes());
            if *proto_level == 5 {
                body.push(0x00); // 0-length SUBSCRIBE properties
            }
            write_mqtt_utf8(readings_topic_filter, &mut body)?;
            body.push(0x01); // QoS 1 max

            let mut frame = Vec::with_capacity(5 + body.len());
            frame.push(0x82);
            frame.extend_from_slice(&encode_remaining_length(body.len())?);
            frame.extend_from_slice(&body);
            frame
        }
        ReadOnlyMqttOutbound::PingReq => vec![0xC0, 0x00],
        ReadOnlyMqttOutbound::PingResp => vec![0xD0, 0x00],
        ReadOnlyMqttOutbound::Disconnect => vec![0xE0, 0x00],
    };

    if !pkt.is_guaranteed_non_publish() || bytes.first().is_none_or(|b| (*b & 0xF0) == 0x30) {
        return Err(ConnectorError::InvalidPayload {
            reason: "READ_ONLY_VIOLATION: outbound MQTT PUBLISH is forbidden".to_owned(),
        });
    }
    Ok(bytes)
}

/// Transmits an encoded [`ReadOnlyMqttOutbound`] packet over `writer`.
///
/// # Errors
/// Returns [`ConnectorError`] if encoding or socket write fails.
pub async fn send_readonly_mqtt_packet<W: AsyncWrite + Unpin>(
    writer: &mut W,
    pkt: &ReadOnlyMqttOutbound,
    sub_username: Option<&str>,
    sub_password: Option<&SecretString>,
) -> Result<(), ConnectorError> {
    let bytes = encode_readonly_outbound(pkt, sub_username, sub_password)?;
    writer
        .write_all(&bytes)
        .await
        .map_err(|e| ConnectorError::Transport {
            outcome_code: MQTT_DISCONNECTED,
            detail: e.to_string(),
        })
}

/// Verifies inbound MQTT `CONNECT` credentials in constant time against configured expectations.
#[must_use]
pub fn verify_mqtt_connect_credentials(
    expected_username: Option<&str>,
    expected_password: Option<&SecretString>,
    conn_info: &ParsedMqttConnect,
) -> bool {
    if expected_username.is_none() && expected_password.is_none() {
        return true;
    }
    if let Some(exp_u) = expected_username {
        let Ok(exp_u_secret) = SecretString::new(exp_u) else {
            return false;
        };
        let Some(ref got_u) = conn_info.username else {
            return false;
        };
        if !verify_constant_time_secret(&exp_u_secret, got_u.as_bytes()) {
            return false;
        }
    }
    if let Some(exp_pw) = expected_password {
        let Some(ref got_pw) = conn_info.password else {
            return false;
        };
        if !verify_constant_time_secret(exp_pw, got_pw) {
            return false;
        }
    }
    true
}

/// Appends a non-observation MQTT `ingestion_attempt` row (`http_status = None` always) and updates
/// `source_registration.status = AUTH_PAUSED` if `outcome == MQTT_AUTH_REJECTED`.
///
/// # Errors
/// Returns [`ConnectorError`] if ledger persistence fails.
pub fn record_mqtt_attempt(
    writer: &dyn LedgerWriter,
    cfg: &NodeConfig,
    outcome: &'static str,
    started_at: UtcTimestamp,
    received_at: Option<UtcTimestamp>,
    payload_jcs_hash: Option<Sha256Digest>,
    provenance: DataProvenance,
) -> Result<&'static str, ConnectorError> {
    let attempt_id = next_attempt_id("ag-mqtt", started_at)?;
    let attempt = IngestionAttemptRecord {
        attempt_id,
        source_id: cfg.source.source_id.clone(),
        request_started_at: started_at,
        response_received_at: received_at,
        outcome: outcome.to_owned(),
        http_status: None,
        payload_sha256: payload_jcs_hash.map(Sha256Digest::to_hex),
        data_provenance: provenance,
        observations_written: 0,
    };
    writer.append_attempt_batch(attempt, Vec::new(), payload_jcs_hash)?;
    if outcome == MQTT_AUTH_REJECTED {
        writer.set_source_status(
            &cfg.source.source_id,
            SourceDbStatus::AuthPaused,
            received_at.unwrap_or(started_at),
        )?;
    }
    Ok(outcome)
}

/// Inbound MQTT application frame view passed to [`ingest_mqtt_message`].
#[derive(Debug, Clone, Copy)]
pub struct MqttInboundFrame<'a> {
    /// Decoded UTF-8 topic name.
    pub topic: &'a str,
    /// Raw application payload bytes.
    pub payload: &'a [u8],
    /// MQTT `DUP` retransmission flag.
    pub dup_flag: bool,
}

/// Validates topic/sensor/size, deduplicates QoS 1 retransmissions, normalizes 9PSL & 8PSL JSON,
/// and commits the attempt + observations into `writer` (`ingest_mqtt_message` parity).
///
/// # Errors
/// Returns [`ConnectorError`] only if `LedgerWriter` persistence fails; protocol/topic/JSON rejections
/// are recorded as typed `MQTT_*` / `INVALID_PAYLOAD` ledger attempts.
pub fn ingest_mqtt_message(
    writer: &dyn LedgerWriter,
    cfg: &NodeConfig,
    frame: MqttInboundFrame<'_>,
    deduplicator: Option<&MqttDeduplicator>,
    clock: &dyn Clock,
    max_bytes: usize,
) -> Result<&'static str, ConnectorError> {
    let rx_at = clock.now_utc();
    let provenance = cfg.source.mode.provenance();

    match validate_airgradient_readings_topic(
        frame.topic,
        cfg.source.mqtt_expected_sensor_id.as_ref(),
    ) {
        Ok(_) => {}
        Err(GovernanceError::MqttSensorMismatch) => {
            return record_mqtt_attempt(
                writer,
                cfg,
                MQTT_SENSOR_MISMATCH,
                rx_at,
                Some(rx_at),
                None,
                provenance,
            );
        }
        Err(_) => {
            return record_mqtt_attempt(
                writer,
                cfg,
                MQTT_TOPIC_REJECTED,
                rx_at,
                Some(rx_at),
                None,
                provenance,
            );
        }
    }

    if frame.payload.len() > max_bytes {
        return record_mqtt_attempt(
            writer,
            cfg,
            MQTT_TOO_LARGE,
            rx_at,
            Some(rx_at),
            None,
            provenance,
        );
    }

    let natural_key = NaturalEventKey::LocalReceipt {
        protocol_tag: "mqtt-local",
        receipt_ms: rx_at.as_unix_millis(),
    };
    let time = ObservationTime::ReceiptOnly {
        gateway_received_at: rx_at,
    };

    let batch = match normalize_airgradient_payload(
        frame.payload,
        max_bytes.min(AG_MAX_PAYLOAD_BYTES),
        &AgNormalizeContext {
            source_id: &cfg.source.source_id,
            room_id: &cfg.room_id,
            natural_key: &natural_key,
            time,
            provenance,
            profile: AgMappingProfile::LocalMqtt,
        },
    ) {
        Ok(b) => b,
        Err(ConnectorError::PayloadTooLarge { .. }) => {
            return record_mqtt_attempt(
                writer,
                cfg,
                MQTT_TOO_LARGE,
                rx_at,
                Some(rx_at),
                None,
                provenance,
            );
        }
        Err(_) => {
            let raw_sha = Sha256Digest::hash_bytes(frame.payload);
            return record_mqtt_attempt(
                writer,
                cfg,
                "INVALID_PAYLOAD",
                rx_at,
                Some(rx_at),
                Some(raw_sha),
                provenance,
            );
        }
    };

    if let Some(dedup) = deduplicator {
        let topic_sha = Sha256Digest::hash_bytes(frame.topic.as_bytes());
        if dedup.check_and_record(topic_sha, batch.sanitized_jcs_hash, rx_at, frame.dup_flag) {
            return record_mqtt_attempt(
                writer,
                cfg,
                MQTT_DUPLICATE,
                rx_at,
                Some(rx_at),
                Some(batch.sanitized_jcs_hash),
                provenance,
            );
        }
    }

    let attempt_id = next_attempt_id("ag-mqtt", rx_at)?;
    let attempt = IngestionAttemptRecord {
        attempt_id,
        source_id: cfg.source.source_id.clone(),
        request_started_at: rx_at,
        response_received_at: Some(rx_at),
        outcome: MQTT_OK.to_owned(),
        http_status: None,
        payload_sha256: Some(batch.sanitized_jcs_hash.to_hex()),
        data_provenance: provenance,
        observations_written: u32::try_from(batch.observations.len()).unwrap_or(0),
    };
    writer.append_attempt_batch(attempt, batch.observations, Some(batch.sanitized_jcs_hash))?;
    Ok(MQTT_OK)
}
