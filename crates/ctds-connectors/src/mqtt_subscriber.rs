//! Outbound read-only MQTT v3.1.1 subscriber (`MqttReadOnlySubscriber`) for external LAN brokers
//! (`mqtt://host[:port]`).
//!
//! ## Safety & Resilience Invariants
//! - Subscribes **only** to `airgradient/readings/<expected_hex>` (or `airgradient/readings/+`).
//! - Never transmits an outbound `PUBLISH` packet (`ReadOnlyMqttOutbound`).
//! - Halts immediately without retry storm on `CONNACK` `0x04`/`0x05` (`MQTT_AUTH_REJECTED` -> `AuthPaused`).
//! - Detects half-open dead TCP connections via active `PINGREQ -> PINGRESP` timeouts, recording
//!   `MQTT_DISCONNECTED` and reconnecting with bounded exponential backoff.

use std::sync::Arc;
use std::time::Duration;

use ctds_core::{Clock, LedgerWriter, NodeConfig};
use ctds_governance::ReadOnlyMqttOutbound;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

use crate::ag_http::{next_attempt_id, AG_MAX_PAYLOAD_BYTES};
use crate::error::ConnectorError;
use crate::mqtt_codec::{
    ingest_mqtt_message, parse_publish_packet, read_mqtt_packet, record_mqtt_attempt,
    send_readonly_mqtt_packet, MqttDeduplicator, MqttInboundFrame, MqttOutcomeNotice,
    MqttWireError, MQTT_AUTH_REJECTED, MQTT_DISCONNECTED, MQTT_TOO_LARGE,
};

/// Configuration options for [`start_mqtt_readonly_subscriber`].
pub struct MqttSubscriberOptions {
    /// TCP connect & handshake timeout (`5s`).
    pub connect_timeout: Duration,
    /// MQTT `CONNECT` keep-alive interval (`30s`; `PINGREQ` fires after `keep_alive / 2` idle).
    pub keep_alive: Duration,
    /// Maximum MQTT frame byte size (`65_536`).
    pub max_packet_bytes: usize,
    /// Optional outcome notification sender.
    pub outcome_tx: Option<mpsc::UnboundedSender<MqttOutcomeNotice>>,
}

impl Default for MqttSubscriberOptions {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            keep_alive: Duration::from_secs(30),
            max_packet_bytes: AG_MAX_PAYLOAD_BYTES,
            outcome_tx: None,
        }
    }
}

/// Running handle to the background `MqttReadOnlySubscriber` task.
pub struct MqttReadOnlySubscriberHandle {
    broker_endpoint: String,
    cancel: CancellationToken,
    join_handle: JoinHandle<()>,
}

impl std::fmt::Debug for MqttReadOnlySubscriberHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MqttReadOnlySubscriberHandle")
            .field("broker_endpoint", &self.broker_endpoint)
            .finish_non_exhaustive()
    }
}

impl MqttReadOnlySubscriberHandle {
    /// Returns the validated `"host:port"` broker target.
    #[must_use]
    pub fn broker_endpoint(&self) -> &str {
        &self.broker_endpoint
    }

    /// Cancels and awaits clean shutdown of the subscriber task.
    pub async fn stop(self) {
        self.cancel.cancel();
        let _ = self.join_handle.await;
    }
}

/// Parses a validated `mqtt://host[:port]` URL into `(host_port_socket_str, port)`.
///
/// # Errors
/// Returns [`ConnectorError::InvalidConfig`] if `mqtt_broker_url` is missing or malformed.
pub fn parse_mqtt_broker_endpoint(raw_url: &str) -> Result<String, ConnectorError> {
    if raw_url
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '\\' | '%'))
    {
        return Err(ConnectorError::InvalidConfig {
            reason: "mqtt_broker_url must not contain whitespace, control, backslash, or percent characters",
        });
    }
    let Some(rest) = raw_url.strip_prefix("mqtt://") else {
        return Err(ConnectorError::InvalidConfig {
            reason: "mqtt_broker_url must start with mqtt://",
        });
    };
    let clean = rest.strip_suffix('/').unwrap_or(rest);
    if clean.is_empty()
        || clean.contains('/')
        || clean.contains('?')
        || clean.contains('#')
        || clean.contains('@')
    {
        return Err(ConnectorError::InvalidConfig {
            reason: "mqtt_broker_url must not carry path, query, or credentials",
        });
    }
    if clean.starts_with('[') {
        if clean.ends_with(']') {
            Ok(format!("{clean}:1883"))
        } else {
            Ok(clean.to_owned())
        }
    } else if clean.contains(':') {
        Ok(clean.to_owned())
    } else {
        Ok(format!("{clean}:1883"))
    }
}

/// Starts the background read-only MQTT subscriber task against `cfg.source.mqtt_broker_url`.
///
/// # Errors
/// Returns [`ConnectorError::InvalidConfig`] immediately if `mqtt_broker_url` is missing or malformed.
pub fn start_mqtt_readonly_subscriber(
    cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    deduplicator: Arc<MqttDeduplicator>,
    cancel: CancellationToken,
    options: MqttSubscriberOptions,
) -> Result<MqttReadOnlySubscriberHandle, ConnectorError> {
    let Some(ref broker_url) = cfg.source.mqtt_broker_url else {
        return Err(ConnectorError::InvalidConfig {
            reason: "mqtt_broker_url is required for MQTT subscribe mode",
        });
    };
    let endpoint = parse_mqtt_broker_endpoint(broker_url)?;
    let loop_endpoint = endpoint.clone();
    let loop_cancel = cancel.clone();

    let join_handle = tokio::spawn(async move {
        run_subscriber_loop(
            loop_endpoint,
            cfg,
            writer,
            clock,
            deduplicator,
            loop_cancel,
            options,
        )
        .await;
    });

    Ok(MqttReadOnlySubscriberHandle {
        broker_endpoint: endpoint,
        cancel,
        join_handle,
    })
}

enum SessionExit {
    Cancelled,
    AuthRejectedPermanent,
    Disconnected { connected_ok: bool },
}

async fn run_subscriber_loop(
    endpoint: String,
    cfg: Arc<NodeConfig>,
    writer: Arc<dyn LedgerWriter>,
    clock: Arc<dyn Clock>,
    deduplicator: Arc<MqttDeduplicator>,
    cancel: CancellationToken,
    options: MqttSubscriberOptions,
) {
    let topic_filter = match cfg.source.mqtt_expected_sensor_id.as_ref() {
        Some(hex_id) => format!("airgradient/readings/{}", hex_id.expose_canonical_hex()),
        None => "airgradient/readings/+".to_owned(),
    };
    let max_backoff_s = f64::from(cfg.max_backoff_s.max(1));
    let mut backoff_s = 1.0_f64;

    loop {
        if cancel.is_cancelled() {
            break;
        }
        let exit = run_single_subscriber_session(
            &endpoint,
            &topic_filter,
            &cfg,
            &*writer,
            &*clock,
            &deduplicator,
            &cancel,
            &options,
        )
        .await;

        match exit {
            SessionExit::Cancelled | SessionExit::AuthRejectedPermanent => break,
            SessionExit::Disconnected { connected_ok } => {
                if connected_ok {
                    backoff_s = 1.0;
                }
                let wait_dur = Duration::from_secs_f64(backoff_s);
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = sleep(wait_dur) => {}
                }
                backoff_s = (backoff_s * 2.0).min(max_backoff_s);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_subscriber_session(
    endpoint: &str,
    topic_filter: &str,
    cfg: &NodeConfig,
    writer: &dyn LedgerWriter,
    clock: &dyn Clock,
    deduplicator: &MqttDeduplicator,
    cancel: &CancellationToken,
    options: &MqttSubscriberOptions,
) -> SessionExit {
    let provenance = cfg.source.mode.provenance();
    let conn_fut = timeout(options.connect_timeout, TcpStream::connect(endpoint));
    let mut stream = tokio::select! {
        () = cancel.cancelled() => return SessionExit::Cancelled,
        res = conn_fut => match res {
            Ok(Ok(s)) => s,
            _ => {
                notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
                return SessionExit::Disconnected { connected_ok: false };
            }
        }
    };
    let _ = stream.set_nodelay(true);

    let now = clock.now_utc();
    let client_suffix = next_attempt_id("ro", now)
        .map(|a| a.as_str().to_owned())
        .unwrap_or_else(|_| "0".to_owned());
    let ka_u16 = u16::try_from(options.keep_alive.as_secs().clamp(1, 3_600)).unwrap_or(30);
    let connect_pkt = ReadOnlyMqttOutbound::SubscriberConnect {
        proto_level: 4,
        client_id: format!("ctds-{client_suffix}"),
        keep_alive_secs: ka_u16,
    };

    if send_readonly_mqtt_packet(
        &mut stream,
        &connect_pkt,
        cfg.source.mqtt_username.as_deref(),
        cfg.source.mqtt_password.as_ref(),
    )
    .await
    .is_err()
    {
        notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
        return SessionExit::Disconnected {
            connected_ok: false,
        };
    }

    let connack = timeout(
        options.connect_timeout,
        read_mqtt_packet(&mut stream, options.max_packet_bytes, None),
    )
    .await;
    match connack {
        Ok(Ok((first, body))) if (first >> 4) == 2 && body.len() >= 2 => {
            let rc = body.get(1).copied().unwrap_or(0xFF);
            if rc == 4 || rc == 5 {
                let at = clock.now_utc();
                let _ = record_mqtt_attempt(
                    writer,
                    cfg,
                    MQTT_AUTH_REJECTED,
                    at,
                    Some(at),
                    None,
                    provenance,
                );
                if let Some(ref tx) = options.outcome_tx {
                    let _ = tx.send(MqttOutcomeNotice {
                        outcome: MQTT_AUTH_REJECTED,
                        at,
                    });
                }
                return SessionExit::AuthRejectedPermanent;
            }
            if rc != 0 {
                notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
                return SessionExit::Disconnected {
                    connected_ok: false,
                };
            }
        }
        _ => {
            notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
            return SessionExit::Disconnected {
                connected_ok: false,
            };
        }
    }

    let sub_pkt = ReadOnlyMqttOutbound::SubscribeReadings {
        proto_level: 4,
        packet_id: 1,
        readings_topic_filter: topic_filter.to_owned(),
    };
    if send_readonly_mqtt_packet(&mut stream, &sub_pkt, None, None)
        .await
        .is_err()
    {
        notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
        return SessionExit::Disconnected {
            connected_ok: false,
        };
    }

    let suback = timeout(
        options.connect_timeout,
        read_mqtt_packet(&mut stream, options.max_packet_bytes, None),
    )
    .await;
    match suback {
        Ok(Ok((first, body)))
            if (first >> 4) == 9 && body.len() >= 3 && body.get(2) != Some(&0x80) => {}
        _ => {
            notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
            return SessionExit::Disconnected {
                connected_ok: false,
            };
        }
    }

    let ping_interval = Duration::from_secs_f64((options.keep_alive.as_secs_f64() / 2.0).max(0.15));
    let mut awaiting_pingresp = false;

    loop {
        let step = tokio::select! {
            () = cancel.cancelled() => {
                let _ = send_readonly_mqtt_packet(&mut stream, &ReadOnlyMqttOutbound::Disconnect, None, None).await;
                return SessionExit::Cancelled;
            }
            res = timeout(ping_interval, read_mqtt_packet(&mut stream, options.max_packet_bytes, None)) => res,
        };

        match step {
            Err(_) => {
                // Idle timeout expired: if we were already awaiting PINGRESP, the connection is half-open dead!
                if awaiting_pingresp {
                    notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
                    return SessionExit::Disconnected { connected_ok: true };
                }
                if send_readonly_mqtt_packet(
                    &mut stream,
                    &ReadOnlyMqttOutbound::PingReq,
                    None,
                    None,
                )
                .await
                .is_err()
                {
                    notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
                    return SessionExit::Disconnected { connected_ok: true };
                }
                awaiting_pingresp = true;
            }
            Ok(Ok((first, body))) => {
                awaiting_pingresp = false;
                let ptype = first >> 4;
                match ptype {
                    3 => {
                        let Ok(pub_frame) = parse_publish_packet(first, &body, 4) else {
                            let at = clock.now_utc();
                            let _ = record_mqtt_attempt(
                                writer,
                                cfg,
                                "INVALID_PAYLOAD",
                                at,
                                Some(at),
                                None,
                                provenance,
                            );
                            continue;
                        };
                        if let Ok(outcome) = ingest_mqtt_message(
                            writer,
                            cfg,
                            MqttInboundFrame {
                                topic: &pub_frame.topic,
                                payload: &pub_frame.payload,
                                dup_flag: pub_frame.dup,
                            },
                            Some(deduplicator),
                            clock,
                            options.max_packet_bytes,
                        ) {
                            if pub_frame.qos == 1 {
                                if let Some(pid) = pub_frame.packet_id {
                                    let ack = ReadOnlyMqttOutbound::PubAck {
                                        proto_level: 4,
                                        packet_id: pid,
                                    };
                                    let _ =
                                        send_readonly_mqtt_packet(&mut stream, &ack, None, None)
                                            .await;
                                }
                            }
                            if let Some(ref tx) = options.outcome_tx {
                                let _ = tx.send(MqttOutcomeNotice {
                                    outcome,
                                    at: clock.now_utc(),
                                });
                            }
                        }
                    }
                    13 => {} // PINGRESP
                    14 => {
                        notify_disconnect(
                            writer,
                            cfg,
                            clock,
                            provenance,
                            options.outcome_tx.as_ref(),
                        );
                        return SessionExit::Disconnected { connected_ok: true };
                    }
                    _ => {}
                }
            }
            Ok(Err(MqttWireError::TooLarge)) => {
                let at = clock.now_utc();
                let _ = record_mqtt_attempt(
                    writer,
                    cfg,
                    MQTT_TOO_LARGE,
                    at,
                    Some(at),
                    None,
                    provenance,
                );
                return SessionExit::Disconnected { connected_ok: true };
            }
            Ok(Err(_)) => {
                notify_disconnect(writer, cfg, clock, provenance, options.outcome_tx.as_ref());
                return SessionExit::Disconnected { connected_ok: true };
            }
        }
    }
}

fn notify_disconnect(
    writer: &dyn LedgerWriter,
    cfg: &NodeConfig,
    clock: &dyn Clock,
    provenance: ctds_types::DataProvenance,
    outcome_tx: Option<&mpsc::UnboundedSender<MqttOutcomeNotice>>,
) {
    let at = clock.now_utc();
    let _ = record_mqtt_attempt(writer, cfg, MQTT_DISCONNECTED, at, None, None, provenance);
    if let Some(tx) = outcome_tx {
        let _ = tx.send(MqttOutcomeNotice {
            outcome: MQTT_DISCONNECTED,
            at,
        });
    }
}
