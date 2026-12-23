//! Strict ingress JSON parser rejecting duplicate object keys, non-finite numbers, oversized
//! payloads, excessive recursion depth, and trailing bytes.

use std::fmt;

use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

use crate::error::LedgerError;

/// Default maximum JSON nesting depth permitted for ingress payloads.
pub const DEFAULT_MAX_JSON_DEPTH: usize = 64;

const DUPLICATE_KEY_PREFIX: &str = "CTDS_DUP_KEY:";
const DEPTH_EXCEEDED_MARKER: &str = "CTDS_MAX_DEPTH_EXCEEDED";

/// Parses UTF-8 JSON bytes into a [`serde_json::Value`] while strictly rejecting:
/// 1. Payloads larger than `max_bytes`;
/// 2. Duplicate object keys at any nesting depth (unlike `serde_json::from_slice`);
/// 3. Non-finite floats (`NaN`, `Infinity`, `-Infinity`);
/// 4. Nesting deeper than [`DEFAULT_MAX_JSON_DEPTH`];
/// 5. Trailing non-whitespace bytes after the root JSON value.
///
/// # Errors
/// Returns [`LedgerError::PayloadTooLarge`], [`LedgerError::DuplicateJsonKey`],
/// [`LedgerError::NestingTooDeep`], [`LedgerError::NonFiniteNumber`], or [`LedgerError::InvalidJson`].
pub fn parse_strict_json(raw_json: &[u8], max_bytes: usize) -> Result<Value, LedgerError> {
    parse_strict_json_with_depth(raw_json, max_bytes, DEFAULT_MAX_JSON_DEPTH)
}

/// Parses UTF-8 JSON bytes with an explicit recursion ceiling `max_depth`.
///
/// # Errors
/// See [`parse_strict_json`].
pub fn parse_strict_json_with_depth(
    raw_json: &[u8],
    max_bytes: usize,
    max_depth: usize,
) -> Result<Value, LedgerError> {
    if raw_json.len() > max_bytes {
        return Err(LedgerError::PayloadTooLarge {
            actual: raw_json.len(),
            limit: max_bytes,
        });
    }
    let text = std::str::from_utf8(raw_json)
        .map_err(|_| LedgerError::InvalidJson("payload is not valid UTF-8".to_owned()))?;

    let mut de = serde_json::Deserializer::from_str(text);
    // Disable serde_json's built-in 128 limit only so our explicit `max_depth` reports deterministic error.
    let seed = StrictValueSeed {
        depth: 0,
        max_depth,
    };
    let val = seed
        .deserialize(&mut de)
        .map_err(|e| classify_serde_error(e, max_depth))?;
    de.end().map_err(|e| classify_serde_error(e, max_depth))?;
    ensure_all_numbers_finite(&val)?;
    Ok(val)
}

fn classify_serde_error(err: serde_json::Error, max_depth: usize) -> LedgerError {
    let msg = err.to_string();
    if let Some(pos) = msg.find(DUPLICATE_KEY_PREFIX) {
        let after = msg.get(pos + DUPLICATE_KEY_PREFIX.len()..).unwrap_or("");
        let key = after.split(" at line ").next().unwrap_or(after).to_owned();
        return LedgerError::DuplicateJsonKey { key };
    }
    if msg.contains(DEPTH_EXCEEDED_MARKER) {
        return LedgerError::NestingTooDeep { max_depth };
    }
    LedgerError::InvalidJson(msg)
}

fn ensure_all_numbers_finite(val: &Value) -> Result<(), LedgerError> {
    match val {
        Value::Null | Value::Bool(_) | Value::String(_) => Ok(()),
        Value::Number(n) => {
            let Some(f) = n.as_f64() else {
                return Err(LedgerError::NonFiniteNumber);
            };
            if f.is_finite() {
                Ok(())
            } else {
                Err(LedgerError::NonFiniteNumber)
            }
        }
        Value::Array(items) => {
            for item in items {
                ensure_all_numbers_finite(item)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for v in map.values() {
                ensure_all_numbers_finite(v)?;
            }
            Ok(())
        }
    }
}

struct StrictValueSeed {
    depth: usize,
    max_depth: usize,
}

impl<'de> DeserializeSeed<'de> for StrictValueSeed {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        if self.depth > self.max_depth {
            return Err(de::Error::custom(DEPTH_EXCEEDED_MARKER));
        }
        deserializer.deserialize_any(StrictValueVisitor {
            depth: self.depth,
            max_depth: self.max_depth,
        })
    }
}

struct StrictValueVisitor {
    depth: usize,
    max_depth: usize,
}

impl<'de> Visitor<'de> for StrictValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("any valid strict JSON value")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Value::Number(Number::from(v)))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(Value::Number(Number::from(v)))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite JSON floating-point number"))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(Value::String(v))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Value::Null)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        if self.depth + 1 > self.max_depth {
            return Err(de::Error::custom(DEPTH_EXCEEDED_MARKER));
        }
        let mut out = Vec::new();
        while let Some(elem) = seq.next_element_seed(StrictValueSeed {
            depth: self.depth + 1,
            max_depth: self.max_depth,
        })? {
            out.push(elem);
        }
        Ok(Value::Array(out))
    }

    fn visit_map<A>(self, mut access: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        if self.depth + 1 > self.max_depth {
            return Err(de::Error::custom(DEPTH_EXCEEDED_MARKER));
        }
        let mut map = Map::new();
        while let Some(key) = access.next_key::<String>()? {
            if map.contains_key(&key) {
                return Err(de::Error::custom(format!("{DUPLICATE_KEY_PREFIX}{key}")));
            }
            let value = access.next_value_seed(StrictValueSeed {
                depth: self.depth + 1,
                max_depth: self.max_depth,
            })?;
            map.insert(key, value);
        }
        Ok(Value::Object(map))
    }
}
