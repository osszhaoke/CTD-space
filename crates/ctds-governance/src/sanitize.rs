//! Ingress payload sanitization and recursive forbidden/biometric field stripping.
//!
//! Ensures the 32 `FORBIDDEN_PROVIDER_FIELDS` (`serialno`, `wifi`, `mac`, `ip`, `ssid`,
//! `latitude`, `longitude`, etc.) and excluded personal biometric fields (`heartRate`, `hrv`,
//! `respiratoryRate`, `pod_heart_rate`, `pod_hrv`, `pod_respiratory_rate`) are scrubbed before
//! persistence or diagnostic export.

use ctds_types::{is_excluded_biometric_metric_id, is_forbidden_provider_field};
use serde_json::{Map, Value};

use crate::error::GovernanceError;

const PROVIDER_BIOMETRIC_KEYS: [&str; 3] = ["heartRate", "hrv", "respiratoryRate"];

/// Summary counts returned after scrubbing a provider JSON tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SanitizationReport {
    /// Count of stripped device/network/location internal keys (`FORBIDDEN_PROVIDER_FIELDS`).
    pub stripped_forbidden_count: usize,
    /// Count of stripped personal biometric keys (`heartRate`, `hrv`, `respiratoryRate`, etc.).
    pub stripped_biometric_count: usize,
}

impl SanitizationReport {
    fn merge(&mut self, other: Self) {
        self.stripped_forbidden_count = self
            .stripped_forbidden_count
            .saturating_add(other.stripped_forbidden_count);
        self.stripped_biometric_count = self
            .stripped_biometric_count
            .saturating_add(other.stripped_biometric_count);
    }
}

/// Returns `true` if `key` is a provider biometric field prohibited from CTDS ingestion.
#[must_use]
pub fn is_biometric_provider_key(key: &str) -> bool {
    PROVIDER_BIOMETRIC_KEYS.contains(&key) || is_excluded_biometric_metric_id(key)
}

/// Recursively strips all forbidden device/location/network keys and personal biometric keys
/// in-place from a JSON [`Map`].
pub fn sanitize_provider_object(map: &mut Map<String, Value>) -> SanitizationReport {
    let mut report = SanitizationReport::default();
    let keys_to_remove: Vec<(String, bool)> = map
        .keys()
        .filter_map(|k| {
            if is_forbidden_provider_field(k) {
                Some((k.clone(), false))
            } else if is_biometric_provider_key(k) {
                Some((k.clone(), true))
            } else {
                None
            }
        })
        .collect();

    for (key, is_bio) in keys_to_remove {
        map.remove(&key);
        if is_bio {
            report.stripped_biometric_count = report.stripped_biometric_count.saturating_add(1);
        } else {
            report.stripped_forbidden_count = report.stripped_forbidden_count.saturating_add(1);
        }
    }

    for child in map.values_mut() {
        let sub = sanitize_provider_value(child);
        report.merge(sub);
    }
    report
}

/// Recursively sanitizes any JSON [`Value`] tree in-place.
pub fn sanitize_provider_value(value: &mut Value) -> SanitizationReport {
    match value {
        Value::Object(map) => sanitize_provider_object(map),
        Value::Array(items) => {
            let mut report = SanitizationReport::default();
            for item in items {
                report.merge(sanitize_provider_value(item));
            }
            report
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            SanitizationReport::default()
        }
    }
}

/// Defense-in-depth recursive assertion verifying no forbidden or biometric keys exist anywhere in `value`.
///
/// # Errors
/// Returns [`GovernanceError::ForbiddenFieldPresent`] on the first forbidden or biometric key encountered.
pub fn assert_no_forbidden_fields(value: &Value) -> Result<(), GovernanceError> {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                if is_forbidden_provider_field(k) || is_biometric_provider_key(k) {
                    return Err(GovernanceError::ForbiddenFieldPresent { field: k.clone() });
                }
                assert_no_forbidden_fields(v)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                assert_no_forbidden_fields(item)?;
            }
            Ok(())
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(()),
    }
}
