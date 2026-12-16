//! Strongly-typed, lexically validated domain identifiers for CTDS.
//!
//! Separate newtypes prevent accidental parameter transposition between `CommunityId`,
//! `BuildingId`, `RoomId`, `SourceId`, `EventId`, `AttemptId`, `SensorHexId`, and `CloudLocationId`.

use std::fmt;
use std::num::NonZeroU32;
use std::str::FromStr;

use serde::{de, Deserialize, Deserializer, Serialize};

use crate::error::TypesError;

/// Validates the canonical CTDS opaque slug rule: `[a-z0-9][a-z0-9-]{2,39}` (3..=40 ASCII bytes).
fn validate_opaque_slug(kind: &'static str, raw: &str) -> Result<(), TypesError> {
    let bytes = raw.as_bytes();
    if !(3..=40).contains(&bytes.len()) {
        return Err(TypesError::InvalidIdentifier {
            kind,
            value: truncate_for_error(raw),
        });
    }
    let Some((&first, rest)) = bytes.split_first() else {
        return Err(TypesError::InvalidIdentifier {
            kind,
            value: String::new(),
        });
    };
    let valid_first = first.is_ascii_lowercase() || first.is_ascii_digit();
    let valid_rest = rest
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-');
    if !valid_first || !valid_rest {
        return Err(TypesError::InvalidIdentifier {
            kind,
            value: truncate_for_error(raw),
        });
    }
    Ok(())
}

fn truncate_for_error(raw: &str) -> String {
    raw.chars().take(48).collect()
}

macro_rules! define_opaque_slug_id {
    ($(#[$meta:meta])* $name:ident, $kind_lit:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// Validates and constructs a new identifier matching `[a-z0-9][a-z0-9-]{2,39}`.
            ///
            /// # Errors
            /// Returns [`TypesError::InvalidIdentifier`] if `raw` is not 3..=40 characters of
            /// lowercase ASCII alphanumeric/hyphen starting with an alphanumeric character.
            pub fn try_new(raw: impl Into<String>) -> Result<Self, TypesError> {
                let s = raw.into();
                validate_opaque_slug($kind_lit, &s)?;
                Ok(Self(s))
            }

            /// Returns the validated identifier slice.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = TypesError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::try_new(s)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let s = String::deserialize(deserializer)?;
                Self::try_new(s).map_err(de::Error::custom)
            }
        }
    };
}

define_opaque_slug_id!(
    /// Top-level community space identifier (`[a-z0-9][a-z0-9-]{2,39}`).
    CommunityId,
    "community_id"
);

define_opaque_slug_id!(
    /// Building space identifier within a community (`[a-z0-9][a-z0-9-]{2,39}`).
    BuildingId,
    "building_id"
);

define_opaque_slug_id!(
    /// Monitored room identifier (`[a-z0-9][a-z0-9-]{2,39}`, e.g. `"demo-room-01"`).
    RoomId,
    "room_id"
);

define_opaque_slug_id!(
    /// Registered environmental data source identifier (`[a-z0-9][a-z0-9-]{2,39}`, e.g. `"ag-room-01"`).
    SourceId,
    "source_id"
);

/// Observation primary-key hex identifier (`event_id`).
///
/// ## Backward-Compatibility & Determinism Invariant (`[AMBIGUITY-02] = A`)
/// - **New writes** must construct via [`EventId::from_sha256_hex`], which strictly enforces
///   a **64-character lowercase SHA-256 hex digest** derived from a deterministic natural key.
/// - **Legacy read hydration** via [`EventId::from_stored_hex`] accepts both legacy C01
///   32-character truncated hex digests and new 64-character full SHA-256 hex digests so
///   existing `ctds.c01.store/0.1.0` SQLite databases read seamlessly in place.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct EventId(String);

impl EventId {
    /// Infallibly constructs a 64-character lowercase SHA-256 hex `EventId` directly from a 32-byte digest.
    #[must_use]
    pub fn from_sha256_bytes(digest: &[u8; 32]) -> Self {
        let mut s = String::with_capacity(64);
        for &b in digest {
            s.push(char::from(hex_nibble_lower(b >> 4)));
            s.push(char::from(hex_nibble_lower(b & 0x0F)));
        }
        Self(s)
    }

    /// Constructs an `EventId` for new writes, requiring an exact 64-char lowercase ASCII hex string.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidHexId`] if `hex_str` is not 64 lowercase hexadecimal characters.
    pub fn from_sha256_hex(hex_str: impl Into<String>) -> Result<Self, TypesError> {
        let s = hex_str.into();
        if s.len() != 64 || !is_lowercase_hex(&s) {
            return Err(TypesError::InvalidHexId {
                kind: "event_id_sha256",
                len: s.len(),
            });
        }
        Ok(Self(s))
    }

    /// Hydrates an `EventId` from persisted SQLite storage, accepting either 32-char (legacy C01)
    /// or 64-char (v0.2 natural-key SHA-256) lowercase hex strings.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidHexId`] if `hex_str` is neither 32 nor 64 lowercase hex chars.
    pub fn from_stored_hex(hex_str: impl Into<String>) -> Result<Self, TypesError> {
        let s = hex_str.into();
        if (s.len() != 32 && s.len() != 64) || !is_lowercase_hex(&s) {
            return Err(TypesError::InvalidHexId {
                kind: "event_id_stored",
                len: s.len(),
            });
        }
        Ok(Self(s))
    }

    /// Returns `true` when this `EventId` is a 32-character legacy C01 digest rather than full 64-hex.
    #[must_use]
    pub fn is_legacy_short_digest(&self) -> bool {
        self.0.len() == 32
    }

    /// Returns the hex string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for EventId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Self::from_stored_hex(s).map_err(de::Error::custom)
    }
}

/// Ingestion attempt identifier (`1..=64` ASCII `[0-9a-zA-Z_-]` characters).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct AttemptId(String);

impl AttemptId {
    /// Validates and constructs an `AttemptId`.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidIdentifier`] if empty, longer than 64 bytes, or containing
    /// characters outside `[0-9a-zA-Z_-]`.
    pub fn try_new(raw: impl Into<String>) -> Result<Self, TypesError> {
        let s = raw.into();
        let valid = (1..=64).contains(&s.len())
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        if !valid {
            return Err(TypesError::InvalidIdentifier {
                kind: "attempt_id",
                value: truncate_for_error(&s),
            });
        }
        Ok(Self(s))
    }

    /// Returns the validated attempt identifier slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AttemptId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for AttemptId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Self::try_new(s).map_err(de::Error::custom)
    }
}

/// Hardware MQTT sensor hexadecimal identifier (`6..=16` hex digits, normalized to lowercase).
///
/// ## Privacy Redaction Invariant
/// Hardware MAC-derived sensor IDs are sensitive network identifiers. `Debug` and `Display`
/// intentionally render `"<REDACTED_SENSOR_ID>"` so logging a `SensorHexId` never leaks hardware MACs;
/// explicit protocol matching uses [`SensorHexId::expose_canonical_hex`].
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SensorHexId(String);

impl SensorHexId {
    /// Parses a `6..=16` hex-character sensor ID and normalizes it to lowercase ASCII hex.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidHexId`] if `raw` is not `6..=16` ASCII hexadecimal digits.
    pub fn parse(raw: &str) -> Result<Self, TypesError> {
        if !(6..=16).contains(&raw.len()) || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TypesError::InvalidHexId {
                kind: "sensor_hex_id",
                len: raw.len(),
            });
        }
        Ok(Self(raw.to_ascii_lowercase()))
    }

    /// Exposes the canonical lowercase hex sensor identifier for MQTT topic matching or private config storage.
    #[must_use]
    pub fn expose_canonical_hex(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SensorHexId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"<REDACTED_SENSOR_ID>\"")
    }
}

impl fmt::Display for SensorHexId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<REDACTED_SENSOR_ID>")
    }
}

/// AirGradient Cloud numeric location identifier (`1..=999_999_999`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct CloudLocationId(NonZeroU32);

impl CloudLocationId {
    /// Maximum inclusive AirGradient Cloud numeric location ID (`config.py` contract).
    pub const MAX_VALUE: u32 = 999_999_999;

    /// Constructs a validated `CloudLocationId` in `1..=999_999_999`.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidNumericRange`] if `id == 0` or `id > 999_999_999`.
    pub fn try_new(id: u32) -> Result<Self, TypesError> {
        if id == 0 || id > Self::MAX_VALUE {
            return Err(TypesError::InvalidNumericRange {
                field: "cloud_location_id",
                min: 1,
                max: i64::from(Self::MAX_VALUE),
                actual: i64::from(id),
            });
        }
        let Some(nz) = NonZeroU32::new(id) else {
            return Err(TypesError::InvalidNumericRange {
                field: "cloud_location_id",
                min: 1,
                max: i64::from(Self::MAX_VALUE),
                actual: 0,
            });
        };
        Ok(Self(nz))
    }

    /// Parses a decimal location ID string (trimming surrounding whitespace).
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidIdentifier`] if non-numeric or [`TypesError::InvalidNumericRange`]
    /// if outside `1..=999_999_999`.
    pub fn parse_decimal(raw: &str) -> Result<Self, TypesError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
            return Err(TypesError::InvalidIdentifier {
                kind: "cloud_location_id",
                value: truncate_for_error(trimmed),
            });
        }
        let parsed = trimmed
            .parse::<u32>()
            .map_err(|_| TypesError::InvalidNumericRange {
                field: "cloud_location_id",
                min: 1,
                max: i64::from(Self::MAX_VALUE),
                actual: i64::from(Self::MAX_VALUE) + 1,
            })?;
        Self::try_new(parsed)
    }

    /// Returns the underlying positive integer value.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl fmt::Display for CloudLocationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.get())
    }
}

/// Monotonically non-decreasing source binding revision (`>= 1`).
///
/// Incrementing `BindingRevision` signals `AuthPaused` recovery after an operator re-binds
/// credentials or endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct BindingRevision(NonZeroU32);

impl BindingRevision {
    /// Returns the initial binding revision (`1`).
    #[must_use]
    pub const fn initial() -> Self {
        Self(NonZeroU32::MIN)
    }

    /// Validates that `rev >= 1`.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidNumericRange`] if `rev == 0`.
    pub fn try_new(rev: u32) -> Result<Self, TypesError> {
        NonZeroU32::new(rev)
            .map(Self)
            .ok_or(TypesError::InvalidNumericRange {
                field: "binding_revision",
                min: 1,
                max: i64::from(u32::MAX),
                actual: 0,
            })
    }

    /// Returns the next revision (`self + 1`) using checked arithmetic.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidNumericRange`] on `u32::MAX` overflow.
    pub fn checked_next(self) -> Result<Self, TypesError> {
        let next = self
            .0
            .get()
            .checked_add(1)
            .ok_or(TypesError::InvalidNumericRange {
                field: "binding_revision",
                min: 1,
                max: i64::from(u32::MAX),
                actual: i64::from(u32::MAX) + 1,
            })?;
        Self::try_new(next)
    }

    /// Returns the underlying `u32` value.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl Default for BindingRevision {
    fn default() -> Self {
        Self::initial()
    }
}

impl<'de> Deserialize<'de> for BindingRevision {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = u32::deserialize(deserializer)?;
        Self::try_new(raw).map_err(de::Error::custom)
    }
}

/// Validated cockpit card display order (`1..=99`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct DisplayOrder(u8);

impl DisplayOrder {
    /// Validates that `order` is in `1..=99`.
    ///
    /// # Errors
    /// Returns [`TypesError::InvalidNumericRange`] if `order == 0` or `order > 99`.
    pub fn try_new(order: u8) -> Result<Self, TypesError> {
        if !(1..=99).contains(&order) {
            return Err(TypesError::InvalidNumericRange {
                field: "display_order",
                min: 1,
                max: 99,
                actual: i64::from(order),
            });
        }
        Ok(Self(order))
    }

    /// Returns the numeric order in `1..=99`.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }
}

impl<'de> Deserialize<'de> for DisplayOrder {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = u8::deserialize(deserializer)?;
        Self::try_new(raw).map_err(de::Error::custom)
    }
}

fn is_lowercase_hex(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

const fn hex_nibble_lower(nibble: u8) -> u8 {
    match nibble & 0x0F {
        0..=9 => b'0' + (nibble & 0x0F),
        n => b'a' + (n - 10),
    }
}
