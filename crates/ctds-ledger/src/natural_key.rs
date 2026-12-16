//! SHA-256 digest wrapper and deterministic natural-key `EventId` derivation.
//!
//! Eliminates the legacy defect where random UUID `attempt_id` values were mixed into
//! `event_id` preimages, guaranteeing 100% `INSERT OR IGNORE` idempotency across repeated
//! cloud backfills and sleep-session polls.

use std::fmt;

use ctds_types::{EventId, MetricId, SourceId, UtcTimestamp};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::error::LedgerError;

/// 32-byte SHA-256 cryptographic digest formatted canonically as 64 lowercase ASCII hex characters.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Sha256Digest([u8; 32]);

impl Sha256Digest {
    /// All-zero 32-byte genesis anchor used as `prev_entry_hash` for `evidence_chain` sequence 1.
    pub const GENESIS: Self = Self([0u8; 32]);

    /// Wraps raw 32-byte SHA-256 output.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Computes `SHA-256(data)`.
    #[must_use]
    pub fn hash_bytes(data: &[u8]) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(data);
        let out: [u8; 32] = hasher.finalize().into();
        Self(out)
    }

    /// Parses a 64-character lowercase hexadecimal SHA-256 digest string.
    ///
    /// # Errors
    /// Returns [`LedgerError::InvalidDigest`] if `hex_str` is not 64 lowercase hex characters.
    pub fn from_hex(hex_str: &str) -> Result<Self, LedgerError> {
        if hex_str.len() != 64
            || !hex_str
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(LedgerError::InvalidDigest {
                reason: "SHA-256 hex digest must be 64 lowercase hexadecimal characters",
            });
        }
        let mut buf = [0u8; 32];
        hex::decode_to_slice(hex_str, &mut buf).map_err(|_| LedgerError::InvalidDigest {
            reason: "failed to decode hexadecimal SHA-256 digest",
        })?;
        Ok(Self(buf))
    }

    /// Encodes the digest as a 64-character lowercase hex string.
    #[must_use]
    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }

    /// Returns the raw 32-byte digest array reference.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sha256Digest({})", self.to_hex())
    }
}

impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl Serialize for Sha256Digest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for Sha256Digest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::from_hex(&raw).map_err(de::Error::custom)
    }
}

/// Validated 12-character lowercase hex scope fingerprint (e.g. `SHA256("ag-cloud:12345")[..12]`),
/// avoiding raw cloud account/user identifiers inside persisted `source_event_identity` strings.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ScopeHash12(String);

impl ScopeHash12 {
    /// Derives a 12-hex scope fingerprint from a domain tag and opaque scope identifier
    /// (e.g. `ScopeHash12::derive("ag-cloud-loc", "123456")`).
    #[must_use]
    pub fn derive(domain_tag: &str, raw_scope_id: &str) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(domain_tag.as_bytes());
        hasher.update(b":");
        hasher.update(raw_scope_id.as_bytes());
        let full_hex = hex::encode(hasher.finalize());
        // `full_hex` is always 64 ASCII chars, so `..12` is guaranteed valid.
        let prefix = full_hex.get(..12).unwrap_or("000000000000");
        Self(prefix.to_owned())
    }

    /// Validates an existing 12-character lowercase hex string.
    ///
    /// # Errors
    /// Returns [`LedgerError::InvalidDigest`] if not 12 lowercase hexadecimal characters.
    pub fn from_hex12(raw: impl Into<String>) -> Result<Self, LedgerError> {
        let s = raw.into();
        if s.len() != 12
            || !s
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(LedgerError::InvalidDigest {
                reason: "ScopeHash12 must be 12 lowercase hexadecimal characters",
            });
        }
        Ok(Self(s))
    }

    /// Returns the 12-character lowercase hex slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ScopeHash12 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Deterministic business natural key for observation deduplication.
///
/// Random per-poll UUIDs are strictly excluded from all variants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NaturalEventKey {
    /// Local device stream lacking a provider clock (AirGradient local HTTP / local MQTT):
    /// keyed by protocol tag (`"http-local"`, `"mqtt-local"`, `"synthetic"`) and gateway receipt epoch milliseconds.
    LocalReceipt {
        /// Short static protocol tag (`"http-local"`, `"mqtt-local"`, `"bed-device"`, `"synthetic"`).
        protocol_tag: &'static str,
        /// Gateway receipt Unix epoch milliseconds (or deduplicated window anchor).
        receipt_ms: i64,
    },
    /// Provider-timestamped telemetry point (AirGradient Cloud `/raw` or `/past`, `tempRoomC` trend point):
    /// repeated fetches of the same timestamped point always map to the identical `EventId`.
    ProviderTimestamped {
        /// 12-hex scope hash (e.g. hashed cloud location ID or hashed device/user side).
        scope: ScopeHash12,
        /// Exact UTC measurement timestamp reported by the provider.
        observed_at: UtcTimestamp,
    },
    /// Bounded session summary (e.g. sleep session mean measured `tempBedC`):
    /// keyed by session window end timestamp so 60-second polling does not duplicate nightly summaries.
    SessionWindow {
        /// 12-hex scope hash.
        scope: ScopeHash12,
        /// Session attribution end timestamp in UTC.
        window_end: UtcTimestamp,
    },
}

impl NaturalEventKey {
    /// Formats the canonical natural-key string persisted in `observation.source_event_identity`.
    #[must_use]
    pub fn canonical_identity(&self) -> String {
        match self {
            Self::LocalReceipt {
                protocol_tag,
                receipt_ms,
            } => format!("local:{protocol_tag}:{receipt_ms}"),
            Self::ProviderTimestamped { scope, observed_at } => {
                format!("provider:{scope}:{}", observed_at.to_rfc3339_millis_z())
            }
            Self::SessionWindow { scope, window_end } => {
                format!("session:{scope}:{}", window_end.to_rfc3339_millis_z())
            }
        }
    }
}

/// Deterministically derives a 64-character lowercase SHA-256 [`EventId`] and its canonical
/// `source_event_identity` string from `(source_id, natural_key, metric)`.
///
/// Formula: `SHA256("{source_id}|{natural_key.canonical_identity()}|{metric.wire_id()}")`.
#[must_use]
pub fn derive_event_id(
    source_id: &SourceId,
    key: &NaturalEventKey,
    metric: MetricId,
) -> (EventId, String) {
    let identity = key.canonical_identity();
    let preimage = format!("{source_id}|{identity}|{}", metric.wire_id());
    let digest = Sha256Digest::hash_bytes(preimage.as_bytes());
    (EventId::from_sha256_bytes(digest.as_bytes()), identity)
}
