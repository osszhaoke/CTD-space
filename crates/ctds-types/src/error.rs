//! Error hierarchy for Tier 0 domain primitives (`ctds-types`).

use thiserror::Error;

/// Validation and invariant error returned by Tier 0 domain value constructors and parsers.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TypesError {
    /// Floating-point value was `NaN`, `+Infinity`, or `-Infinity`.
    #[error("floating-point value must be finite (NaN/Infinity rejected)")]
    NonFiniteFloat,

    /// Secret credential string was empty or contained only whitespace.
    #[error("secret value must not be empty or whitespace-only")]
    EmptySecret,

    /// Structured secret token failed length or character constraints.
    ///
    /// Note: The offending raw secret value is intentionally never stored in this variant
    /// so formatting or logging the error can never leak credentials.
    #[error("invalid secret token: {reason}")]
    InvalidSecretToken {
        /// Human-readable structural rejection reason (never contains the secret).
        reason: &'static str,
    },

    /// Opaque identifier failed lexical constraints (`[a-z0-9][a-z0-9-]{2,39}` or ASCII token rules).
    #[error("invalid {kind} identifier `{value}`")]
    InvalidIdentifier {
        /// Identifier category (e.g. `"room_id"`, `"source_id"`).
        kind: &'static str,
        /// Rejected identifier value (truncated/safe for non-secret public identifiers).
        value: String,
    },

    /// Hexadecimal digest or hardware sensor ID failed length or hex-digit constraints.
    #[error("invalid {kind} hex identifier (length {len})")]
    InvalidHexId {
        /// Hex identifier category (e.g. `"event_id"`, `"sensor_hex_id"`).
        kind: &'static str,
        /// Observed byte length.
        len: usize,
    },

    /// Display Chinese label violated length (`1..=20` chars) or XSS/control-character rules.
    #[error("Chinese display label must be 1..=20 safe characters without control or HTML metacharacters")]
    InvalidLabelZh,

    /// Bounded integer parameter fell outside its permitted domain range.
    #[error("{field} must be in [{min}, {max}], got {actual}")]
    InvalidNumericRange {
        /// Field name.
        field: &'static str,
        /// Inclusive lower bound.
        min: i64,
        /// Inclusive upper bound.
        max: i64,
        /// Rejected actual value.
        actual: i64,
    },

    /// Endpoint URL violated scheme, domain, or credential-free rules.
    #[error("disallowed endpoint URL: {reason}")]
    DisallowedUrl {
        /// Static security rejection reason.
        reason: &'static str,
    },

    /// RFC 3339 timestamp string failed strict timezone-aware UTC parsing.
    #[error("invalid RFC3339 UTC timestamp: {reason}")]
    InvalidTimestamp {
        /// Static timestamp rejection reason.
        reason: &'static str,
    },

    /// Spatial hierarchy (`Community -> Building -> Room` or `Source -> Room`) invariant violated.
    #[error("spatial hierarchy violation: {reason}")]
    SpaceHierarchyConflict {
        /// Detailed explanation of the missing parent or conflicting binding.
        reason: String,
    },

    /// Metric wire identifier is either unknown or an excluded personal biometric metric.
    #[error("unknown or excluded metric identifier `{0}`")]
    UnknownMetricId(String),

    /// Persisted SQLite row violated coupled state invariants (e.g. `OBSERVED` with `NULL` value).
    #[error("inconsistent persisted observation state: {reason}")]
    InconsistentObservationState {
        /// Explanation of the broken state invariant.
        reason: &'static str,
    },
}
