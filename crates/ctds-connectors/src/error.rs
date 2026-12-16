//! Error hierarchy for southbound read-only connectors, implementing [`ClassifyFailure`].

use std::time::Duration;

use ctds_core::CoreError;
use ctds_governance::{classify_http_status, ClassifyFailure, FailureAction, GovernanceError};
use ctds_ledger::LedgerError;
use ctds_types::TypesError;
use thiserror::Error;

/// Error returned by southbound read-only connectors (`ag_http`, `mqtt_*`, `ag_cloud`, `eight_sleep`).
#[derive(Debug, Error)]
pub enum ConnectorError {
    /// Domain core / ledger writer failure.
    #[error(transparent)]
    Core(#[from] CoreError),

    /// Tier 0 primitive validation failure.
    #[error(transparent)]
    Types(#[from] TypesError),

    /// Tier 1 strict JSON / JCS ledger error.
    #[error(transparent)]
    Ledger(#[from] LedgerError),

    /// Tier 1 governance / protocol guard failure.
    #[error(transparent)]
    Governance(#[from] GovernanceError),

    /// Southbound credentials rejected (`401`/`403`, OAuth `400`, or MQTT `CONNACK 0x04/0x05`).
    #[error("AUTH_REJECTED: {reason}")]
    AuthRejected {
        /// Safe static explanation (never includes secrets).
        reason: &'static str,
    },

    /// Upstream HTTP `429 Too Many Requests` rate limit.
    #[error("RATE_LIMITED")]
    RateLimited {
        /// Optional parsed `Retry-After` duration.
        retry_after: Option<Duration>,
    },

    /// Upstream HTTP error status code.
    #[error("HTTP status {status}")]
    HttpStatus {
        /// HTTP status code.
        status: u16,
        /// True if raised by an OAuth token endpoint.
        is_oauth_token_endpoint: bool,
        /// True if raised by an optional sub-feature endpoint (e.g. adjustable bed base).
        is_optional_sub_endpoint: bool,
    },

    /// Transport connection, DNS, TLS, or socket timeout failure.
    #[error("transport error ({outcome_code}): {detail}")]
    Transport {
        /// Canonical outcome literal (`"TIMEOUT"`, `"NO_CONNECTION"`, `"REDIRECT_REFUSED"`, `"MQTT_DISCONNECTED"`).
        outcome_code: &'static str,
        /// Safe error summary.
        detail: String,
    },

    /// Payload exceeded bounded read limit (`TOO_LARGE` / `MQTT_TOO_LARGE`).
    #[error("{outcome_code}: payload exceeded {max_bytes} bytes")]
    PayloadTooLarge {
        /// `"TOO_LARGE"` or `"MQTT_TOO_LARGE"`.
        outcome_code: &'static str,
        /// Configured byte cap.
        max_bytes: usize,
    },

    /// Malformed HTTP JSON or MQTT wire frame (`INVALID_PAYLOAD`).
    #[error("INVALID_PAYLOAD: {reason}")]
    InvalidPayload {
        /// Safe structural explanation.
        reason: String,
    },

    /// Configuration missing required live endpoint parameters.
    #[error("CONFIG_INVALID: {reason}")]
    InvalidConfig {
        /// Safe static configuration explanation.
        reason: &'static str,
    },
}

impl ClassifyFailure for ConnectorError {
    fn failure_action(&self) -> FailureAction {
        match self {
            Self::AuthRejected { .. } | Self::Governance(GovernanceError::MqttAuthRejected) => {
                FailureAction::PauseSourceAuth
            }
            Self::RateLimited { retry_after } => FailureAction::RateLimitCooldown {
                retry_after: *retry_after,
            },
            Self::HttpStatus {
                status,
                is_oauth_token_endpoint,
                is_optional_sub_endpoint,
            } => classify_http_status(
                *status,
                *is_oauth_token_endpoint,
                *is_optional_sub_endpoint,
                None,
            ),
            Self::Core(_)
            | Self::Types(_)
            | Self::Ledger(_)
            | Self::Governance(_)
            | Self::Transport { .. }
            | Self::PayloadTooLarge { .. }
            | Self::InvalidPayload { .. }
            | Self::InvalidConfig { .. } => FailureAction::TransientBackoff,
        }
    }
}
