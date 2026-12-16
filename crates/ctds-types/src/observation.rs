//! Five-state observation readings, dual-time semantics, provenance, and domain record models.
//!
//! ## Compile-Time Illegal-State Elimination
//! - [`ValueReading`] binds numeric value presence directly to `ValueReading::Observed(FiniteF64)`,
//!   making SQLite's `CHECK ((value_status = 'OBSERVED') = (value IS NOT NULL))` impossible to
//!   violate in memory.
//! - [`ObservationTime`] binds `provider_observed_at` presence directly to
//!   `ObservationTime::ProviderObserved`, eliminating fabricated device clocks on `ReceiptOnly`
//!   flows and guaranteeing unified `effective_at()` timeline evaluation (`[AMBIGUITY-07] = A`).

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::catalog::MetricId;
use crate::error::TypesError;
use crate::ids::{AttemptId, BindingRevision, DisplayOrder, EventId, RoomId, SourceId};
use crate::primitives::{FiniteF64, SafeLabelZh, UtcTimestamp};

/// Diagnostic reason why an incoming provider field failed numeric plausibility normalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InvalidReason {
    /// Field held a boolean, string, array, or object rather than a real JSON number.
    NonNumericOrBool,
    /// Numeric value was `NaN` or `±Infinity`.
    NonFinite,
    /// Numeric value fell outside the metric's physical `[plausible_min, plausible_max]` interval.
    OutOfPlausibleRange,
    /// Hydrated from persisted SQLite `INVALID` row (which stores status without sub-reason).
    PersistedInvalid,
}

/// Persisted SQLite `value_status` discriminator (`ctds.c01.store/0.1.0` compatible).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ValueStatus {
    /// Plausible finite measurement observed (`value IS NOT NULL`).
    Observed,
    /// Provider payload explicitly included the field with JSON `null` (`value IS NULL`).
    ExplicitNull,
    /// Provider payload omitted the field (`value IS NULL`).
    NotProvided,
    /// Provider payload included an invalid or out-of-range value (`value IS NULL`).
    Invalid,
    /// Source probe failed (`NO_CONNECTION`, `MQTT_DISCONNECTED`, etc.; `value IS NULL`).
    NoObservation,
}

impl ValueStatus {
    /// Returns the exact SQLite `CHECK`-compatible status literal.
    #[must_use]
    pub const fn as_sql_str(self) -> &'static str {
        match self {
            Self::Observed => "OBSERVED",
            Self::ExplicitNull => "EXPLICIT_NULL",
            Self::NotProvided => "NOT_PROVIDED",
            Self::Invalid => "INVALID",
            Self::NoObservation => "NO_OBSERVATION",
        }
    }

    /// Parses a persisted SQLite `value_status` string.
    ///
    /// # Errors
    /// Returns [`TypesError::InconsistentObservationState`] if unknown.
    pub fn from_sql_str(raw: &str) -> Result<Self, TypesError> {
        match raw {
            "OBSERVED" => Ok(Self::Observed),
            "EXPLICIT_NULL" => Ok(Self::ExplicitNull),
            "NOT_PROVIDED" => Ok(Self::NotProvided),
            "INVALID" => Ok(Self::Invalid),
            "NO_OBSERVATION" => Ok(Self::NoObservation),
            _ => Err(TypesError::InconsistentObservationState {
                reason: "unknown value_status literal in observation row",
            }),
        }
    }
}

impl fmt::Display for ValueStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_sql_str())
    }
}

/// Strictly-typed five-state reading guaranteeing `(status == OBSERVED) <==> value.is_some()`.
///
/// Zero readings such as `Observed(0.0)` remain genuine observed measurements and never collapse
/// into `ExplicitNull` or `NotProvided`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueReading {
    /// Valid finite reading within the metric's plausible physical range.
    Observed(FiniteF64),
    /// Provider payload explicitly sent `null` for this field.
    ExplicitNull,
    /// Provider payload omitted this field completely.
    NotProvided,
    /// Provider payload sent an invalid type, non-finite float, or out-of-range number.
    Invalid(InvalidReason),
    /// Transport/collection failure prevented obtaining a payload.
    NoObservation,
}

impl ValueReading {
    /// Classifies a raw `f64` measurement against `metric`'s finiteness and plausible range bounds.
    #[must_use]
    pub fn classify_numeric(raw: f64, metric: MetricId) -> Self {
        let Ok(finite) = FiniteF64::try_new(raw) else {
            return Self::Invalid(InvalidReason::NonFinite);
        };
        if metric.spec().is_plausible(finite) {
            Self::Observed(finite)
        } else {
            Self::Invalid(InvalidReason::OutOfPlausibleRange)
        }
    }

    /// Returns the corresponding [`ValueStatus`] discriminator.
    #[must_use]
    pub const fn status(self) -> ValueStatus {
        match self {
            Self::Observed(_) => ValueStatus::Observed,
            Self::ExplicitNull => ValueStatus::ExplicitNull,
            Self::NotProvided => ValueStatus::NotProvided,
            Self::Invalid(_) => ValueStatus::Invalid,
            Self::NoObservation => ValueStatus::NoObservation,
        }
    }

    /// Returns the observed [`FiniteF64`] if and only if in `ValueReading::Observed`.
    #[must_use]
    pub const fn observed_value(self) -> Option<FiniteF64> {
        match self {
            Self::Observed(v) => Some(v),
            Self::ExplicitNull | Self::NotProvided | Self::Invalid(_) | Self::NoObservation => None,
        }
    }

    /// Converts into `(value_status_sql, nullable_real_value)` for SQLite parameter binding.
    #[must_use]
    pub const fn to_sql_parts(self) -> (&'static str, Option<f64>) {
        match self {
            Self::Observed(v) => (ValueStatus::Observed.as_sql_str(), Some(v.get())),
            other => (other.status().as_sql_str(), None),
        }
    }

    /// Reconstructs a `ValueReading` from persisted SQLite `(value_status, value)` columns,
    /// enforcing the coupled non-null/null invariant.
    ///
    /// # Errors
    /// Returns [`TypesError::InconsistentObservationState`] or [`TypesError::NonFiniteFloat`]
    /// if the persisted row violates `(value_status == 'OBSERVED') == value.is_some()` or holds `NaN`/`Inf`.
    pub fn from_sql_parts(status_str: &str, raw_value: Option<f64>) -> Result<Self, TypesError> {
        let status = ValueStatus::from_sql_str(status_str)?;
        match (status, raw_value) {
            (ValueStatus::Observed, Some(v)) => Ok(Self::Observed(FiniteF64::try_new(v)?)),
            (ValueStatus::Observed, None) => Err(TypesError::InconsistentObservationState {
                reason: "value_status is OBSERVED but numeric value is NULL",
            }),
            (_, Some(_)) => Err(TypesError::InconsistentObservationState {
                reason: "value_status is non-OBSERVED but numeric value is NOT NULL",
            }),
            (ValueStatus::ExplicitNull, None) => Ok(Self::ExplicitNull),
            (ValueStatus::NotProvided, None) => Ok(Self::NotProvided),
            (ValueStatus::Invalid, None) => Ok(Self::Invalid(InvalidReason::PersistedInvalid)),
            (ValueStatus::NoObservation, None) => Ok(Self::NoObservation),
        }
    }
}

/// Persisted SQLite `time_basis` discriminator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TimeBasis {
    /// Device payload carried no clock; only CTDS gateway receipt time is known.
    ReceiptOnly,
    /// Provider payload carried an explicit measurement timestamp alongside gateway receipt time.
    ProviderObserved,
}

impl TimeBasis {
    /// Returns the canonical SQLite/API literal (`"RECEIPT_ONLY"` or `"PROVIDER_OBSERVED"`).
    #[must_use]
    pub const fn as_sql_str(self) -> &'static str {
        match self {
            Self::ReceiptOnly => "RECEIPT_ONLY",
            Self::ProviderObserved => "PROVIDER_OBSERVED",
        }
    }

    /// Parses a persisted `time_basis` literal.
    ///
    /// # Errors
    /// Returns [`TypesError::InconsistentObservationState`] if unknown.
    pub fn from_sql_str(raw: &str) -> Result<Self, TypesError> {
        match raw {
            "RECEIPT_ONLY" => Ok(Self::ReceiptOnly),
            "PROVIDER_OBSERVED" => Ok(Self::ProviderObserved),
            _ => Err(TypesError::InconsistentObservationState {
                reason: "unknown time_basis literal in observation row",
            }),
        }
    }
}

impl fmt::Display for TimeBasis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_sql_str())
    }
}

/// Dual-timestamp observation clock eliminating fabricated device timestamps and unifying
/// effective timeline coordinates (`[AMBIGUITY-07] = A`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationTime {
    /// Device emitted no measurement timestamp (local AirGradient HTTP `/measures/current` and local MQTT).
    ReceiptOnly {
        /// UTC timestamp when CTDS received the frame/response.
        gateway_received_at: UtcTimestamp,
    },
    /// Provider emitted an explicit measurement timestamp (AirGradient Cloud backfill, sleep trend series).
    ProviderObserved {
        /// Real UTC timestamp when the measurement was recorded at the source/provider.
        provider_observed_at: UtcTimestamp,
        /// UTC timestamp when CTDS ingested the payload.
        gateway_received_at: UtcTimestamp,
    },
}

impl ObservationTime {
    /// Unified timeline & freshness coordinate: returns `provider_observed_at` whenever known,
    /// falling back to `gateway_received_at` only for `ReceiptOnly` observations.
    #[must_use]
    pub const fn effective_at(self) -> UtcTimestamp {
        match self {
            Self::ReceiptOnly {
                gateway_received_at,
            } => gateway_received_at,
            Self::ProviderObserved {
                provider_observed_at,
                ..
            } => provider_observed_at,
        }
    }

    /// Returns the CTDS gateway receipt timestamp (always present).
    #[must_use]
    pub const fn gateway_received_at(self) -> UtcTimestamp {
        match self {
            Self::ReceiptOnly {
                gateway_received_at,
            }
            | Self::ProviderObserved {
                gateway_received_at,
                ..
            } => gateway_received_at,
        }
    }

    /// Returns the provider measurement timestamp if present.
    #[must_use]
    pub const fn provider_observed_at(self) -> Option<UtcTimestamp> {
        match self {
            Self::ReceiptOnly { .. } => None,
            Self::ProviderObserved {
                provider_observed_at,
                ..
            } => Some(provider_observed_at),
        }
    }

    /// Returns the [`TimeBasis`] discriminator.
    #[must_use]
    pub const fn time_basis(self) -> TimeBasis {
        match self {
            Self::ReceiptOnly { .. } => TimeBasis::ReceiptOnly,
            Self::ProviderObserved { .. } => TimeBasis::ProviderObserved,
        }
    }

    /// Hydrates an `ObservationTime` from persisted SQLite `(provider_observed_at, gateway_received_at, time_basis)` columns.
    ///
    /// # Errors
    /// Returns [`TypesError`] if timestamps fail strict RFC 3339 parsing or `time_basis` contradicts
    /// the nullability of `provider_observed_at`.
    pub fn from_sql_parts(
        provider_observed_raw: Option<&str>,
        gateway_received_raw: &str,
        time_basis_raw: &str,
    ) -> Result<Self, TypesError> {
        let gateway_received_at = UtcTimestamp::parse_rfc3339_strict(gateway_received_raw)?;
        let basis = TimeBasis::from_sql_str(time_basis_raw)?;
        match (basis, provider_observed_raw) {
            (TimeBasis::ReceiptOnly, None) => Ok(Self::ReceiptOnly {
                gateway_received_at,
            }),
            (TimeBasis::ProviderObserved, Some(p_raw)) => {
                let provider_observed_at = UtcTimestamp::parse_rfc3339_strict(p_raw)?;
                Ok(Self::ProviderObserved {
                    provider_observed_at,
                    gateway_received_at,
                })
            }
            (TimeBasis::ReceiptOnly, Some(_)) => Err(TypesError::InconsistentObservationState {
                reason: "time_basis is RECEIPT_ONLY but provider_observed_at is NOT NULL",
            }),
            (TimeBasis::ProviderObserved, None) => Err(TypesError::InconsistentObservationState {
                reason: "time_basis is PROVIDER_OBSERVED but provider_observed_at is NULL",
            }),
        }
    }
}

/// Data provenance classification (`LIVE` cockpit views strictly exclude `Replay` and `Synthetic`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DataProvenance {
    /// Real physical sensor telemetry (local HTTP, local MQTT, or Cloud historical backfill).
    Live,
    /// Replayed historical fixture stream.
    Replay,
    /// Deterministic synthetic signal (never mixed into `LIVE` projections).
    Synthetic,
}

impl DataProvenance {
    /// Returns the SQLite `CHECK`-compatible literal (`'LIVE'`, `'REPLAY'`, `'SYNTHETIC'`).
    #[must_use]
    pub const fn as_sql_str(self) -> &'static str {
        match self {
            Self::Live => "LIVE",
            Self::Replay => "REPLAY",
            Self::Synthetic => "SYNTHETIC",
        }
    }

    /// Parses a persisted SQLite `data_provenance` literal.
    ///
    /// # Errors
    /// Returns [`TypesError::InconsistentObservationState`] if unknown.
    pub fn from_sql_str(raw: &str) -> Result<Self, TypesError> {
        match raw {
            "LIVE" => Ok(Self::Live),
            "REPLAY" => Ok(Self::Replay),
            "SYNTHETIC" => Ok(Self::Synthetic),
            _ => Err(TypesError::InconsistentObservationState {
                reason: "unknown data_provenance literal",
            }),
        }
    }
}

impl fmt::Display for DataProvenance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_sql_str())
    }
}

/// Persisted `source_registration.status` discriminator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SourceDbStatus {
    /// Actively polling or listening for read-only telemetry.
    Active,
    /// Paused due to authentication rejection (`400`/`401`/`403` or MQTT `CONNACK 0x04/0x05`);
    /// awaits operator credential re-bind (`binding_revision` increment).
    AuthPaused,
    /// Registered as ready placeholder without active account connection.
    ReadyNotConnected,
    /// Temporarily cooling down after an upstream `HTTP 429` rate limit.
    RateLimited,
}

impl SourceDbStatus {
    /// Returns the persisted SQLite status literal.
    #[must_use]
    pub const fn as_sql_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::AuthPaused => "AUTH_PAUSED",
            Self::ReadyNotConnected => "READY_NOT_CONNECTED",
            Self::RateLimited => "RATE_LIMITED",
        }
    }

    /// Parses a persisted SQLite `source_registration.status` string.
    ///
    /// # Errors
    /// Returns [`TypesError::InconsistentObservationState`] if unknown.
    pub fn from_sql_str(raw: &str) -> Result<Self, TypesError> {
        match raw {
            "ACTIVE" => Ok(Self::Active),
            "AUTH_PAUSED" => Ok(Self::AuthPaused),
            "READY_NOT_CONNECTED" => Ok(Self::ReadyNotConnected),
            "RATE_LIMITED" => Ok(Self::RateLimited),
            _ => Err(TypesError::InconsistentObservationState {
                reason: "unknown source_registration status literal",
            }),
        }
    }
}

impl fmt::Display for SourceDbStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_sql_str())
    }
}

/// Validated, immutable single-metric observation record ready for append-only ledger persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationRecord {
    /// Deterministic natural-key primary key (64-hex SHA-256 on new writes; 32/64-hex on legacy reads).
    pub event_id: EventId,
    /// Emitting source identifier.
    pub source_id: SourceId,
    /// Bound room identifier.
    pub room_id: RoomId,
    /// Allowlisted non-biometric metric identifier.
    pub metric_id: MetricId,
    /// Five-state reading value (`Observed(FiniteF64)` or typed absence/invalidity).
    pub reading: ValueReading,
    /// Canonical unit string matching `metric_id.spec().unit`.
    pub unit: String,
    /// Dual-timestamp observation clock (`ReceiptOnly` vs `ProviderObserved`).
    pub time: ObservationTime,
    /// Mapping contract version string.
    pub mapping_version: String,
    /// Data provenance (`Live`, `Replay`, or `Synthetic`).
    pub data_provenance: DataProvenance,
    /// Deterministic natural-key audit preimage string (`source_event_identity`).
    pub source_event_identity: Option<String>,
    /// Schema revision counter (`>= 1`, default `1`).
    pub revision: u32,
}

/// Immutable ingestion attempt audit record (`ingestion_attempt` table).
///
/// Note: MQTT outcomes never fabricate an `http_status` (`http_status` stays `None`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestionAttemptRecord {
    /// Unique attempt identifier.
    pub attempt_id: AttemptId,
    /// Polled/listening source identifier.
    pub source_id: SourceId,
    /// Attempt start timestamp in UTC.
    pub request_started_at: UtcTimestamp,
    /// Optional response/frame receipt timestamp in UTC.
    pub response_received_at: Option<UtcTimestamp>,
    /// Canonical outcome code (`"OK"`, `"NO_CONNECTION"`, `"MQTT_OK"`, `"AUTH_REJECTED"`, etc.).
    pub outcome: String,
    /// HTTP status code if and only if an HTTP response was received (`None` for MQTT / connection failure).
    pub http_status: Option<u16>,
    /// Optional 64-hex SHA-256 digest of the sanitized raw payload.
    pub payload_sha256: Option<String>,
    /// Data provenance of the attempt.
    pub data_provenance: DataProvenance,
    /// Count of newly inserted (non-duplicate) observation rows written in this batch.
    pub observations_written: u32,
}

/// Source registration metadata record (`source_registration` table).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRegistration {
    /// Registered source identifier.
    pub source_id: SourceId,
    /// Provider slug (`"airgradient"`, `"eight_sleep"`, etc.).
    pub provider: String,
    /// Device class label (`"ONE-9PSL"`, `"ONE-8PSL"`, `"Pod 6"`, etc.).
    pub device_class: String,
    /// Bound room identifier.
    pub room_id: RoomId,
    /// Current binding revision (`>= 1`).
    pub binding_revision: BindingRevision,
    /// Configuration schema version string.
    pub configuration_version: String,
    /// Operational registration status.
    pub status: SourceDbStatus,
    /// Capability catalog version string.
    pub capability_version: String,
    /// Last status/registration update UTC timestamp.
    pub updated_at: UtcTimestamp,
}

/// Validated per-metric cockpit display setting (`display_settings` table & `/api/v1/admin/display-fields`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisplayFieldSetting {
    /// Allowlisted AirGradient metric identifier.
    pub metric_id: MetricId,
    /// Whether visible on the primary cockpit display.
    pub enabled: bool,
    /// Sort order (`1..=99`).
    pub display_order: DisplayOrder,
    /// XSS-safe Chinese display label (`1..=20` chars).
    pub label_zh: SafeLabelZh,
}
