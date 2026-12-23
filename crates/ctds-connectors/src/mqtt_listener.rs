//! Embedded read-only MQTT v3.1.1 / v5.0 TCP telemetry sink (`MqttReadOnlyListener`, default `:1883`).
//!
//! ## Operational & Security Boundaries
//! - Accepts connections **only** from loopback, RFC 1918 / ULA private LAN, or link-local peers.
//! - Caps concurrent client sockets via `Semaphore` (`max_clients = 8`).
//! - Fast-drops non-MQTT garbage (e.g. HTTP port probes) on the very first byte without stalling.
//! - Constant-time credential verification via [`verify_mqtt_connect_credentials`]; auth failure
//!   sends `CONNACK` rejection (`0x04` v3.1.1 / `0x86` v5.0), logs `MQTT_AUTH_REJECTED`, and sets
//!   `SourceDbStatus::AuthPaused`.
//! - Refuses all `SUBSCRIBE` requests with `SUBACK 0x80` Failure (read-only sink, never a broker)
//!   and never transmits an outbound `PUBLISH`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use ctds_core::{Clock, LedgerWriter, NodeConfig};
use ctds_governance::{is_allowed_mqtt_peer_ip, ReadOnlyMqttOutbound};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::ag_http::AG_MAX_PAYLOAD_BYTES;
use crate::error::ConnectorError;
use crate::mqtt_codec::{
    ingest_mqtt_message, parse_connect_body, parse_publish_packet, read_mqtt_packet,
    record_mqtt_attempt, send_readonly_mqtt_packet, verify_mqtt_connect_credentials,
    MqttDeduplicator, MqttInboundFrame, MqttOutcomeNotice, MqttWireError, MQTT_AUTH_REJECTED,
    MQTT_TOO_LARGE,
};

/// Default maximum concurrent TCP sensor connections accepted by [`MqttReadOnlyListenerHandle`].
pub const DEFAULT_MQTT_MAX_CLIENTS: usize = 8;

/// Running handle to the embedded read-only MQTT listener task.
pub struct MqttReadOnlyListenerHandle {
    bound_addr: SocketAddr,
    cancel: CancellationToken,
    join_handle: JoinHandle<()>,
}

impl std::fmt::Debug for MqttReadOnlyListenerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MqttReadOnlyListenerHandle")
            .field("bound_addr", &self.bound_addr)
            .finish_non_exhaustive()
    }
}

impl MqttReadOnlyListenerHandle {
    /// Returns the actual local `(ip, port)` socket address bound by the listener.
    #[must_use]
    pub const fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    /// Signals cancellation and awaits clean shutdown of the accept loop and active client tasks.
    pub async fn stop(self) {
        self.cancel.cancel();
        let _ = self.join_handle.await;
    }
}

/// Configuration options for spawning [`start_mqtt_readonly_listener`].
pub struct MqttListenerOptions {
    /// Maximum concurrent sensor connections (`8`).
    pub max_clients: usize,
    /// Initial `CONNECT` handshake timeout (`5s`).
    pub handshake_timeout: Duration,
    /// Maximum MQTT frame payload bytes (`65_536`).
    pub max_packet_bytes: usize,
    /// Optional outcome notification sender for supervisor gap-detection & health tracking.
    pub outcome_tx: Option<mpsc::UnboundedSender<MqttOutcomeNotice>>,
}

impl Default for MqttListenerOptions {
    fn default() -> Self {
        Self {
            max_clients: DEFAULT_MQTT_MAX_CLIENTS,
            handshake_timeout: Duration::from_secs(5),
            max_packet_bytes: AG_MAX_PAYLOAD_BYTES,
            outcome_tx: None,
        }
    }
}

/// Binds and spawns the embedded read-only MQTT v3.1.1 / v5.0 listener on
/// `(cfg.source.mqtt_listen_host, cfg.source.mqtt_listen_port)`.
///
/// # Errors
/// Returns [`ConnectorError::Transport`] (`EADDRINUSE`, invalid bind address, etc.) if TCP bind fails.
pub async fn start_mqtt_readonly_listener(
    cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    deduplicator: Arc<MqttDeduplicator>,
    cancel: CancellationToken,
    options: MqttListenerOptions,
) -> Result<MqttReadOnlyListenerHandle, ConnectorError> {
    let bind_spec = if cfg.source.mqtt_listen_host.contains(':')
        && !cfg.source.mqtt_listen_host.starts_with('[')
    {
        format!(
            "[{}]:{}",
            cfg.source.mqtt_listen_host, cfg.source.mqtt_listen_port
        )
    } else {
        format!(
            "{}:{}",
            cfg.source.mqtt_listen_host, cfg.source.mqtt_listen_port
        )
    };

    let listener = TcpListener::bind(&bind_spec)
        .await
        .map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: format!("failed to bind MQTT listener on {bind_spec}: {e}"),
        })?;
    let bound_addr = listener
        .local_addr()
        .map_err(|e| ConnectorError::Transport {
            outcome_code: "NO_CONNECTION",
            detail: e.to_string(),
        })?;

    let sem = Arc::new(Semaphore::new(options.max_clients.max(1)));
    let loop_cancel = cancel.clone();

    let join_handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                () = loop_cancel.cancelled() => break,
                res = listener.accept() => res,
            };
            let Ok((stream, peer_addr)) = accept_res else {
                break;
            };
            if !is_allowed_mqtt_peer_ip(peer_addr.ip()) {
                tracing::warn!(peer = %peer_addr.ip(), "rejected non-LAN MQTT connection");
                drop(stream);
                continue;
            }
            let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
                drop(stream);
                continue;
            };

            let c_cfg = Arc::clone(&cfg);
            let c_writer = Arc::clone(&writer);
            let c_clock = Arc::clone(&clock);
            let c_dedup = Arc::clone(&deduplicator);
            let c_cancel = loop_cancel.child_token();
            let c_tx = options.outcome_tx.clone();
            let handshake_to = options.handshake_timeout;
            let max_pkt = options.max_packet_bytes;

            tokio::spawn(async move {
                let _permit = permit;
                handle_mqtt_client(
                    stream,
                    c_cfg,
                    c_writer,
                    c_clock,
                    c_dedup,
                    c_cancel,
                    c_tx,
                    handshake_to,
                    max_pkt,
                )
                .await;
            });
        }
    });

    Ok(MqttReadOnlyListenerHandle {
        bound_addr,
        cancel,
        join_handle,
    })
}

#[allow(clippy::too_many_arguments)]
async fn handle_mqtt_client(
    mut stream: TcpStream,
    cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    deduplicator: Arc<MqttDeduplicator>,
    cancel: CancellationToken,
    outcome_tx: Option<mpsc::UnboundedSender<MqttOutcomeNotice>>,
    handshake_timeout: Duration,
    max_packet_bytes: usize,
) {
    let _ = stream.set_nodelay(true);
    let provenance = cfg.source.mode.provenance();

    let first_pkt = tokio::select! {
        () = cancel.cancelled() => return,
        res = timeout(handshake_timeout, read_mqtt_packet(&mut stream, max_packet_bytes, Some(1))) => res,
    };

    let body = match first_pkt {
        Ok(Ok((_, b))) => b,
        Ok(Err(
            MqttWireError::UnexpectedInitialPacket { .. }
            | MqttWireError::CleanEof
            | MqttWireError::ConnectionClosed,
        ))
        | Err(_) => {
            // Non-MQTT probe or immediate disconnect: drop silently without polluting ledger attempts.
            return;
        }
        Ok(Err(MqttWireError::TooLarge)) => {
            emit_attempt_and_notify(
                &*writer,
                &cfg,
                &*clock,
                MQTT_TOO_LARGE,
                provenance,
                outcome_tx.as_ref(),
            );
            return;
        }
        Ok(Err(MqttWireError::InvalidPayload(_))) => {
            emit_attempt_and_notify(
                &*writer,
                &cfg,
                &*clock,
                "INVALID_PAYLOAD",
                provenance,
                outcome_tx.as_ref(),
            );
            return;
        }
    };

    let conn_info = match parse_connect_body(&body) {
        Ok(info) => info,
        Err(_) => {
            emit_attempt_and_notify(
                &*writer,
                &cfg,
                &*clock,
                "INVALID_PAYLOAD",
                provenance,
                outcome_tx.as_ref(),
            );
            return;
        }
    };

    let proto_level = conn_info.protocol_level;
    if !verify_mqtt_connect_credentials(
        cfg.source.mqtt_username.as_deref(),
        cfg.source.mqtt_password.as_ref(),
        &conn_info,
    ) {
        let rc = if proto_level == 5 { 0x86 } else { 0x04 };
        let reject_pkt = ReadOnlyMqttOutbound::ConnAck {
            proto_level,
            reason_code: rc,
        };
        let _ = send_readonly_mqtt_packet(&mut stream, &reject_pkt, None, None).await;
        emit_attempt_and_notify(
            &*writer,
            &cfg,
            &*clock,
            MQTT_AUTH_REJECTED,
            provenance,
            outcome_tx.as_ref(),
        );
        return;
    }

    let ok_ack = ReadOnlyMqttOutbound::ConnAck {
        proto_level,
        reason_code: 0x00,
    };
    if send_readonly_mqtt_packet(&mut stream, &ok_ack, None, None)
        .await
        .is_err()
    {
        return;
    }

    let ka_secs = if conn_info.keep_alive_secs == 0 {
        60.0
    } else {
        f64::from(conn_info.keep_alive_secs)
    };
    let idle_secs = (ka_secs * 1.5)
        .max(handshake_timeout.as_secs_f64())
        .min(180.0);
    let idle_timeout = Duration::from_secs_f64(idle_secs);
    let mut qos2_inflight = std::collections::HashSet::<u16>::new();

    loop {
        let next_pkt = tokio::select! {
            () = cancel.cancelled() => break,
            res = timeout(idle_timeout, read_mqtt_packet(&mut stream, max_packet_bytes, None)) => res,
        };

        let (first, pkt_body) = match next_pkt {
            Ok(Ok(pair)) => pair,
            Ok(Err(MqttWireError::TooLarge)) => {
                emit_attempt_and_notify(
                    &*writer,
                    &cfg,
                    &*clock,
                    MQTT_TOO_LARGE,
                    provenance,
                    outcome_tx.as_ref(),
                );
                break;
            }
            Ok(Err(MqttWireError::InvalidPayload(_))) => {
                emit_attempt_and_notify(
                    &*writer,
                    &cfg,
                    &*clock,
                    "INVALID_PAYLOAD",
                    provenance,
                    outcome_tx.as_ref(),
                );
                break;
            }
            Ok(Err(
                MqttWireError::CleanEof
                | MqttWireError::ConnectionClosed
                | MqttWireError::UnexpectedInitialPacket { .. },
            ))
            | Err(_) => break,
        };

        let ptype = first >> 4;
        match ptype {
            3 => {
                // PUBLISH
                let pub_frame = match parse_publish_packet(first, &pkt_body, proto_level) {
                    Ok(p) => p,
                    Err(_) => {
                        emit_attempt_and_notify(
                            &*writer,
                            &cfg,
                            &*clock,
                            "INVALID_PAYLOAD",
                            provenance,
                            outcome_tx.as_ref(),
                        );
                        break;
                    }
                };
                if pub_frame.qos == 2 {
                    if let Some(pid) = pub_frame.packet_id {
                        if qos2_inflight.contains(&pid) {
                            let rec = ReadOnlyMqttOutbound::PubRec {
                                proto_level,
                                packet_id: pid,
                            };
                            if send_readonly_mqtt_packet(&mut stream, &rec, None, None)
                                .await
                                .is_err()
                            {
                                break;
                            }
                            continue;
                        }
                    }
                }

                let outcome = match ingest_mqtt_message(
                    &*writer,
                    &cfg,
                    MqttInboundFrame {
                        topic: &pub_frame.topic,
                        payload: &pub_frame.payload,
                        dup_flag: pub_frame.dup,
                    },
                    Some(&*deduplicator),
                    &*clock,
                    max_packet_bytes,
                ) {
                    Ok(code) => code,
                    Err(e) => {
                        tracing::error!(error = %e, "MQTT ledger commit failed");
                        break;
                    }
                };

                if pub_frame.qos == 1 {
                    if let Some(pid) = pub_frame.packet_id {
                        let ack = ReadOnlyMqttOutbound::PubAck {
                            proto_level,
                            packet_id: pid,
                        };
                        if send_readonly_mqtt_packet(&mut stream, &ack, None, None)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                } else if pub_frame.qos == 2 {
                    if let Some(pid) = pub_frame.packet_id {
                        if qos2_inflight.len() < 256 {
                            qos2_inflight.insert(pid);
                        }
                        let rec = ReadOnlyMqttOutbound::PubRec {
                            proto_level,
                            packet_id: pid,
                        };
                        if send_readonly_mqtt_packet(&mut stream, &rec, None, None)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }

                if let Some(ref tx) = outcome_tx {
                    let _ = tx.send(MqttOutcomeNotice {
                        outcome,
                        at: clock.now_utc(),
                    });
                }
            }
            6 => {
                // PUBREL -> PUBCOMP
                if let (Some(&hi), Some(&lo)) = (pkt_body.first(), pkt_body.get(1)) {
                    let pid = (u16::from(hi) << 8) | u16::from(lo);
                    qos2_inflight.remove(&pid);
                    let comp = ReadOnlyMqttOutbound::PubComp {
                        proto_level,
                        packet_id: pid,
                    };
                    if send_readonly_mqtt_packet(&mut stream, &comp, None, None)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
            8 => {
                // SUBSCRIBE -> unconditionally return SUBACK 0x80 Failure (read-only sink, never a broker!)
                if let (Some(&hi), Some(&lo)) = (pkt_body.first(), pkt_body.get(1)) {
                    let pid = (u16::from(hi) << 8) | u16::from(lo);
                    let suback = ReadOnlyMqttOutbound::SubAckRefused {
                        proto_level,
                        packet_id: pid,
                    };
                    if send_readonly_mqtt_packet(&mut stream, &suback, None, None)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
            12 => {
                // PINGREQ -> PINGRESP
                if send_readonly_mqtt_packet(
                    &mut stream,
                    &ReadOnlyMqttOutbound::PingResp,
                    None,
                    None,
                )
                .await
                .is_err()
                {
                    break;
                }
            }
            14 => break, // DISCONNECT
            _ => break,
        }
    }
}

fn emit_attempt_and_notify(
    writer: &dyn LedgerWriter,
    cfg: &NodeConfig,
    clock: &dyn Clock,
    outcome: &'static str,
    provenance: ctds_types::DataProvenance,
    outcome_tx: Option<&mpsc::UnboundedSender<MqttOutcomeNotice>>,
) {
    let at = clock.now_utc();
    let _ = record_mqtt_attempt(writer, cfg, outcome, at, Some(at), None, provenance);
    if let Some(tx) = outcome_tx {
        let _ = tx.send(MqttOutcomeNotice { outcome, at });
    }
}
