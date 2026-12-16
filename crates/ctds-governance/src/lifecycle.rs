//! Pure, zero-I/O source lifecycle state machine (`SourceLifecycleState`) and failure classifier.
//!
//! ## Key Safety Invariants
//! 1. **OAuth `HTTP 400` Fix (`[AMBIGUITY-03] = A`)**: `HTTP 400` on an OAuth token endpoint
//!    (`invalid_grant` / `invalid_client`) maps to [`FailureAction::PauseSourceAuth`] alongside
//!    `401`/`403`, permanently eliminating the legacy `400 -> 5m -> 429 -> 60m` infinite loop.
//! 2. **Zero Blind Retry in `AuthPaused`**: Once a source enters `AuthPaused`, no failure or poll
//!    event can transition it back to active polling; ONLY an explicit [`SourceEvent::ConfigRebound`]
//!    with `new_revision > paused_revision` unpauses the source.
//! 3. **Honored `429` Rate-Limit Window**: `RateLimitCooldown` enforces `clamp(max(retry_after, base * 2^n), 900s, 3600s)`.

use std::time::Duration;

use ctds_types::{BindingRevision, SourceDbStatus, UtcTimestamp};

/// Mandatory recovery policy associated with every southbound failure condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureAction {
    /// Credentials rejected (`401`/`403`, OAuth `400`, or MQTT `CONNACK` auth failure) -> enter `AuthPaused` immediately.
    PauseSourceAuth,
    /// Upstream rate-limited (`HTTP 429`) -> enter long cooldown (`900s..=3600s`, honoring `Retry-After`).
    RateLimitCooldown {
        /// Parsed `Retry-After` header duration if supplied by the server.
        retry_after: Option<Duration>,
    },
    /// Transient transport/timeout/`5xx` failure -> bounded exponential backoff.
    TransientBackoff,
    /// Optional sub-endpoint unavailable (`404` on absent adjustable base or feature-gated sub-resource)
    /// -> degrade sub-feature locally without pausing or backing off the parent source.
    DegradeOptionalEndpoint,
}

/// Contract requiring southbound connector error types to declare an explicit [`FailureAction`].
pub trait ClassifyFailure {
    /// Maps this error to its deterministic supervisor recovery action.
    fn failure_action(&self) -> FailureAction;
}

/// Classifies an HTTP status code into a [`FailureAction`], distinguishing OAuth token endpoints
/// (where `HTTP 400` signals `invalid_grant`/`invalid_client` credential failure) from data endpoints.
#[must_use]
pub const fn classify_http_status(
    status: u16,
    is_oauth_token_endpoint: bool,
    is_optional_sub_endpoint: bool,
    retry_after: Option<Duration>,
) -> FailureAction {
    match status {
        400 if is_oauth_token_endpoint => FailureAction::PauseSourceAuth,
        401 => FailureAction::PauseSourceAuth,
        403 if is_optional_sub_endpoint => FailureAction::DegradeOptionalEndpoint,
        403 => FailureAction::PauseSourceAuth,
        404 if is_optional_sub_endpoint => FailureAction::DegradeOptionalEndpoint,
        429 => FailureAction::RateLimitCooldown { retry_after },
        _ => FailureAction::TransientBackoff,
    }
}

/// Timing bounds governing exponential backoff and `HTTP 429` cooldown calculations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPolicy {
    /// Normal polling interval (e.g. `60s`).
    pub base_interval: Duration,
    /// Maximum transient exponential backoff (e.g. `300s`).
    pub max_backoff: Duration,
    /// Minimum `HTTP 429` cooldown floor (default `900s` = 15 minutes).
    pub min_rate_limit_cooldown: Duration,
    /// Maximum `HTTP 429` cooldown ceiling (default `3600s` = 60 minutes).
    pub max_rate_limit_cooldown: Duration,
}

impl BackoffPolicy {
    /// Standard C01 backoff policy given `base_interval_secs` and `max_backoff_secs`.
    #[must_use]
    pub const fn standard(base_interval_secs: u64, max_backoff_secs: u64) -> Self {
        Self {
            base_interval: Duration::from_secs(base_interval_secs),
            max_backoff: Duration::from_secs(max_backoff_secs),
            min_rate_limit_cooldown: Duration::from_secs(900),
            max_rate_limit_cooldown: Duration::from_secs(3_600),
        }
    }
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self::standard(60, 300)
    }
}

/// Closed algebraic lifecycle state of a single ingestion source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceLifecycleState {
    /// Source has not yet been registered with the ledger.
    Unregistered,
    /// Source is registered as a `READY_NOT_CONNECTED` placeholder (zero network polling).
    ReadyPlaceholder {
        /// Current binding revision.
        revision: BindingRevision,
    },
    /// Source is healthy and polling on its normal cadence.
    Active {
        /// Current binding revision.
        revision: BindingRevision,
        /// Timestamp of most recent successful ingestion (`None` before first poll).
        last_ok_at: Option<UtcTimestamp>,
        /// Next scheduled normal poll timestamp (`None` if immediately due).
        next_poll_at: Option<UtcTimestamp>,
    },
    /// Source experienced `>= 1` transient failures and is waiting until `next_retry_at`.
    TransientBackoff {
        /// Current binding revision.
        revision: BindingRevision,
        /// Count of consecutive transient/rate-limit failures (`>= 1`).
        consecutive_failures: u32,
        /// Earliest UTC instant at which the next retry is permitted.
        next_retry_at: UtcTimestamp,
    },
    /// Source received `HTTP 429` and is cooling down until `cooldown_until`.
    RateLimitCooldown {
        /// Current binding revision.
        revision: BindingRevision,
        /// Count of consecutive failures (`>= 1`).
        consecutive_failures: u32,
        /// Earliest UTC instant at which polling may resume after rate limiting.
        cooldown_until: UtcTimestamp,
    },
    /// Source credentials were rejected; all polling is halted until `binding_revision > paused_revision`.
    AuthPaused {
        /// UTC instant when authentication failure occurred.
        paused_at: UtcTimestamp,
        /// `BindingRevision` active when authentication was rejected.
        paused_revision: BindingRevision,
    },
}

/// Input event driving pure transitions on [`SourceLifecycleState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceEvent {
    /// Source registered for active `LIVE` or `SYNTHETIC` collection at `revision`.
    RegisteredActive {
        /// Configured binding revision.
        revision: BindingRevision,
    },
    /// Source registered in `READY` placeholder mode (`READY_NOT_CONNECTED`).
    RegisteredReady {
        /// Configured binding revision.
        revision: BindingRevision,
    },
    /// Poll/frame ingestion succeeded at `at`.
    IngestSucceeded {
        /// Completion timestamp in UTC.
        at: UtcTimestamp,
    },
    /// Poll/frame ingestion failed at `at` with classified `action`.
    IngestFailed {
        /// Failure timestamp in UTC.
        at: UtcTimestamp,
        /// Classified recovery action.
        action: FailureAction,
    },
    /// Operator updated configuration on disk to `new_revision`.
    ConfigRebound {
        /// Reloaded binding revision from `config.json`.
        new_revision: BindingRevision,
        /// Whether the reloaded source mode is active (`true`) or `READY` placeholder (`false`).
        active_mode: bool,
    },
}

/// Pure, deterministic state transition function for a single ingestion source.
#[must_use]
pub fn step_source_lifecycle(
    state: SourceLifecycleState,
    event: SourceEvent,
    policy: BackoffPolicy,
) -> SourceLifecycleState {
    match (state, event) {
        (_, SourceEvent::RegisteredReady { revision }) => {
            SourceLifecycleState::ReadyPlaceholder { revision }
        }
        (
            SourceLifecycleState::AuthPaused {
                paused_at,
                paused_revision,
            },
            evt,
        ) => match evt {
            SourceEvent::ConfigRebound {
                new_revision,
                active_mode,
            } if new_revision > paused_revision => {
                if active_mode {
                    SourceLifecycleState::Active {
                        revision: new_revision,
                        last_ok_at: None,
                        next_poll_at: None,
                    }
                } else {
                    SourceLifecycleState::ReadyPlaceholder {
                        revision: new_revision,
                    }
                }
            }
            SourceEvent::RegisteredActive { revision } if revision > paused_revision => {
                SourceLifecycleState::Active {
                    revision,
                    last_ok_at: None,
                    next_poll_at: None,
                }
            }
            // Any stale rebind or stray ingest event while AuthPaused keeps the source strictly paused!
            _ => SourceLifecycleState::AuthPaused {
                paused_at,
                paused_revision,
            },
        },
        (_, SourceEvent::RegisteredActive { revision }) => SourceLifecycleState::Active {
            revision,
            last_ok_at: None,
            next_poll_at: None,
        },
        (
            current,
            SourceEvent::ConfigRebound {
                new_revision,
                active_mode,
            },
        ) => {
            let current_rev = current_revision(&current);
            if current_rev.is_some_and(|r| new_revision < r) {
                return current;
            }
            if !active_mode {
                return SourceLifecycleState::ReadyPlaceholder {
                    revision: new_revision,
                };
            }
            if current_rev == Some(new_revision)
                && !matches!(
                    current,
                    SourceLifecycleState::ReadyPlaceholder { .. }
                        | SourceLifecycleState::Unregistered
                )
            {
                return current;
            }
            SourceLifecycleState::Active {
                revision: new_revision,
                last_ok_at: None,
                next_poll_at: None,
            }
        }
        (
            st @ (SourceLifecycleState::Unregistered
            | SourceLifecycleState::ReadyPlaceholder { .. }),
            _,
        ) => st,
        (current, SourceEvent::IngestSucceeded { at }) => {
            let rev = current_revision(&current).unwrap_or_else(BindingRevision::initial);
            let base_secs = i64::try_from(policy.base_interval.as_secs()).unwrap_or(60);
            SourceLifecycleState::Active {
                revision: rev,
                last_ok_at: Some(at),
                next_poll_at: at.checked_add_secs(base_secs),
            }
        }
        (current, SourceEvent::IngestFailed { at, action }) => {
            let rev = current_revision(&current).unwrap_or_else(BindingRevision::initial);
            let prev_failures = current_failures(&current);
            match action {
                FailureAction::DegradeOptionalEndpoint => current,
                FailureAction::PauseSourceAuth => SourceLifecycleState::AuthPaused {
                    paused_at: at,
                    paused_revision: rev,
                },
                FailureAction::TransientBackoff => {
                    let failures = prev_failures.saturating_add(1);
                    let delay_secs = compute_transient_backoff_secs(failures, policy);
                    let next_retry_at = at.checked_add_secs(delay_secs).unwrap_or(at);
                    SourceLifecycleState::TransientBackoff {
                        revision: rev,
                        consecutive_failures: failures,
                        next_retry_at,
                    }
                }
                FailureAction::RateLimitCooldown { retry_after } => {
                    let failures = prev_failures.saturating_add(1);
                    let delay_secs =
                        compute_rate_limit_cooldown_secs(failures, retry_after, policy);
                    let cooldown_until = at.checked_add_secs(delay_secs).unwrap_or(at);
                    SourceLifecycleState::RateLimitCooldown {
                        revision: rev,
                        consecutive_failures: failures,
                        cooldown_until,
                    }
                }
            }
        }
    }
}

/// Returns `true` if `state` is eligible to execute an outbound poll at instant `now`.
#[must_use]
pub fn is_poll_due(state: &SourceLifecycleState, now: UtcTimestamp) -> bool {
    match state {
        SourceLifecycleState::Unregistered
        | SourceLifecycleState::ReadyPlaceholder { .. }
        | SourceLifecycleState::AuthPaused { .. } => false,
        SourceLifecycleState::Active { next_poll_at, .. } => {
            next_poll_at.is_none_or(|due| now >= due)
        }
        SourceLifecycleState::TransientBackoff { next_retry_at, .. } => now >= *next_retry_at,
        SourceLifecycleState::RateLimitCooldown { cooldown_until, .. } => now >= *cooldown_until,
    }
}

/// Maps the in-memory [`SourceLifecycleState`] to its persisted [`SourceDbStatus`] (`None` if unregistered).
#[must_use]
pub const fn lifecycle_db_status(state: &SourceLifecycleState) -> Option<SourceDbStatus> {
    match state {
        SourceLifecycleState::Unregistered => None,
        SourceLifecycleState::ReadyPlaceholder { .. } => Some(SourceDbStatus::ReadyNotConnected),
        SourceLifecycleState::Active { .. } | SourceLifecycleState::TransientBackoff { .. } => {
            Some(SourceDbStatus::Active)
        }
        SourceLifecycleState::RateLimitCooldown { .. } => Some(SourceDbStatus::RateLimited),
        SourceLifecycleState::AuthPaused { .. } => Some(SourceDbStatus::AuthPaused),
    }
}

const fn current_revision(state: &SourceLifecycleState) -> Option<BindingRevision> {
    match state {
        SourceLifecycleState::Unregistered => None,
        SourceLifecycleState::ReadyPlaceholder { revision }
        | SourceLifecycleState::Active { revision, .. }
        | SourceLifecycleState::TransientBackoff { revision, .. }
        | SourceLifecycleState::RateLimitCooldown { revision, .. } => Some(*revision),
        SourceLifecycleState::AuthPaused {
            paused_revision, ..
        } => Some(*paused_revision),
    }
}

const fn current_failures(state: &SourceLifecycleState) -> u32 {
    match state {
        SourceLifecycleState::TransientBackoff {
            consecutive_failures,
            ..
        }
        | SourceLifecycleState::RateLimitCooldown {
            consecutive_failures,
            ..
        } => *consecutive_failures,
        _ => 0,
    }
}

fn compute_transient_backoff_secs(consecutive_failures: u32, policy: BackoffPolicy) -> i64 {
    let base = policy.base_interval.as_secs().max(1);
    let cap = policy.max_backoff.as_secs().max(base);
    let shift = consecutive_failures.saturating_sub(1).min(20);
    let mult = 1_u64.checked_shl(shift).unwrap_or(u64::MAX);
    let raw = base.saturating_mul(mult).min(cap);
    i64::try_from(raw).unwrap_or(300)
}

fn compute_rate_limit_cooldown_secs(
    consecutive_failures: u32,
    retry_after: Option<Duration>,
    policy: BackoffPolicy,
) -> i64 {
    let min_floor = policy.min_rate_limit_cooldown.as_secs();
    let max_ceil = policy.max_rate_limit_cooldown.as_secs().max(min_floor);
    let base = policy.base_interval.as_secs().max(1);
    let shift = consecutive_failures.min(20);
    let exp = base.saturating_mul(1_u64.checked_shl(shift).unwrap_or(u64::MAX));
    let retry_hdr = retry_after.map_or(0, |d| d.as_secs());
    let chosen = min_floor.max(retry_hdr).max(exp).min(max_ceil);
    i64::try_from(chosen).unwrap_or(900)
}
