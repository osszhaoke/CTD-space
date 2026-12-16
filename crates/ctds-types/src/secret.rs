//! Memory-zeroizing, log-redacted secret wrappers (`SecretString`, `CloudApiToken`).
//!
//! ## Zero-Leakage Invariant
//! - Underlying heap buffers are overwritten with zeros on drop via `zeroize`.
//! - `Debug` and `Display` unconditionally output `"[REDACTED]"` so secrets never leak
//!   through `tracing` fields, error messages, or formatting macros.
//! - `Serialize` is intentionally **not** implemented so secret types cannot be placed inside
//!   public API response DTOs and accidentally serialized to clients.

use std::fmt;

use serde::{de, Deserialize, Deserializer};
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::error::TypesError;

/// Non-empty secret credential string that zeroizes memory on drop and never formats its raw value.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretString(String);

impl SecretString {
    /// Wraps a secret string after verifying it is not empty or whitespace-only.
    ///
    /// # Errors
    /// Returns [`TypesError::EmptySecret`] if `raw.trim().is_empty()`.
    pub fn new(raw: impl Into<String>) -> Result<Self, TypesError> {
        let s = raw.into();
        if s.trim().is_empty() {
            return Err(TypesError::EmptySecret);
        }
        Ok(Self(s))
    }

    /// Explicitly exposes the raw secret slice for outbound protocol authentication headers
    /// or encrypted/`0600` local configuration persistence.
    ///
    /// **Security Warning**: Must never be passed to logs, public HTTP responses, or error messages.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl<'de> Deserialize<'de> for SecretString {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(de::Error::custom)
    }
}

/// Validated AirGradient Cloud API token (`8..=128` non-whitespace characters, memory-zeroized on drop).
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct CloudApiToken(SecretString);

impl CloudApiToken {
    /// Validates and constructs an AirGradient Cloud API token (`8..=128` non-whitespace chars).
    ///
    /// # Errors
    /// Returns [`TypesError::EmptySecret`] if empty, or [`TypesError::InvalidSecretToken`] if
    /// length is outside `8..=128` characters or contains any whitespace.
    pub fn try_new(raw: impl Into<String>) -> Result<Self, TypesError> {
        let mut s = raw.into();
        if s.trim().is_empty() {
            s.zeroize();
            return Err(TypesError::EmptySecret);
        }
        let char_count = s.chars().count();
        let has_ws = s.chars().any(char::is_whitespace);
        if !(8..=128).contains(&char_count) || has_ws {
            s.zeroize();
            return Err(TypesError::InvalidSecretToken {
                reason: "cloud_api_token must be 8..=128 non-whitespace characters",
            });
        }
        let secret = SecretString::new(s)?;
        Ok(Self(secret))
    }

    /// Explicitly exposes the raw token string for outbound AirGradient Cloud request construction
    /// or `0600` private config writing.
    #[must_use]
    pub fn expose_token(&self) -> &str {
        self.0.expose_secret()
    }
}

impl fmt::Debug for CloudApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

impl fmt::Display for CloudApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl<'de> Deserialize<'de> for CloudApiToken {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_new(raw).map_err(de::Error::custom)
    }
}
