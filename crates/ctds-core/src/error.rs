//! Error hierarchy for Tier 2 domain ports, configuration validation, and query projections.

use thiserror::Error;

/// Domain error returned by `ctds-core` configuration validation, storage ports, and query engines.
#[derive(Debug, Error)]
pub enum CoreError {
    /// Underlying Tier 0 type invariant violation.
    #[error(transparent)]
    Types(#[from] ctds_types::TypesError),

    /// Underlying Tier 1 ledger error.
    #[error(transparent)]
    Ledger(#[from] ctds_ledger::LedgerError),

    /// Underlying Tier 1 governance policy error.
    #[error(transparent)]
    Governance(#[from] ctds_governance::GovernanceError),

    /// Runtime configuration JSON violated schema, key allowlist, or numeric range constraints.
    #[error("CONFIG_INVALID: {detail}")]
    ConfigInvalid {
        /// Safe configuration failure explanation (never includes raw secrets).
        detail: String,
    },

    /// Requested room identifier does not match any registered room (`HTTP 404 ROOM_NOT_FOUND`).
    #[error("ROOM_NOT_FOUND: `{0}`")]
    RoomNotFound(String),

    /// Requested metric identifier is unknown or excluded (`HTTP 400 METRIC_NOT_ALLOWED`).
    #[error("METRIC_NOT_ALLOWED: `{0}`")]
    MetricNotAllowed(String),

    /// `hours` query parameter was outside `1..=24` (`HTTP 400 INVALID_HOURS`).
    #[error("INVALID_HOURS: `{0}`")]
    InvalidHours(String),

    /// `range` query parameter was not one of `24h`, `7d`, `30d`, `all` (`HTTP 400 INVALID_RANGE`).
    #[error("INVALID_RANGE: `{0}`")]
    InvalidRange(String),

    /// PTDS `/api/v1/environment/window` start/end parameters were missing, malformed, or `start_at >= end_at` (`HTTP 400 INVALID_PARAMS`).
    #[error("INVALID_PARAMS: {detail}")]
    InvalidWindowParams {
        /// Human-readable parameter rejection reason.
        detail: String,
    },

    /// PTDS `/api/v1/environment/window` span exceeded 2 hours (`HTTP 422 WINDOW_TOO_LARGE`).
    #[error("WINDOW_TOO_LARGE: Query window cannot exceed 2 hours.")]
    WindowTooLarge,

    /// PTDS `/api/v1/environment/window` `end_at` was in the future beyond 5s skew tolerance (`HTTP 422 WINDOW_IN_FUTURE`).
    #[error("WINDOW_IN_FUTURE: end_at cannot be in the future.")]
    WindowInFuture,

    /// Storage adapter failure (`HTTP 500 INTERNAL`).
    #[error("STORAGE_ERROR: {0}")]
    Storage(String),
}
