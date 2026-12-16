//! RFC 8785 JSON Canonicalization Scheme (JCS) deterministic serializer and SHA-256 hasher.
//!
//! ## Determinism Guarantees (RFC 8785)
//! 1. **No Whitespace**: Tokens are emitted with zero insignificant whitespace.
//! 2. **UTF-16 Code-Unit Key Sorting (§3.2.3)**: Object properties are sorted lexicographically
//!    by UTF-16 code units (`str::encode_utf16`), never depending on `HashMap` or insertion order.
//! 3. **String Escaping (§3.2.2.2)**: Control characters `U+0000..=U+001F` use `\b`, `\t`, `\n`,
//!    `\f`, `\r`, or lowercase `\u00xx`; `"` and `\` are escaped; all other Unicode scalar values
//!    are emitted as raw UTF-8.
//! 4. **ECMAScript Number Formatting (§3.2.2.3 / ECMA-262 `Number::toString`)**: IEEE-754 doubles
//!    are formatted using shortest round-trip decimal digits (`ryu`), normalizing `-0.0` to `"0"`,
//!    using fixed-point for `1e-6 <= |x| < 1e21`, and lowercase exponential (`e+` / `e-`) outside.

use serde::Serialize;
use serde_json::Value;

use crate::error::LedgerError;
use crate::natural_key::Sha256Digest;
use crate::strict_json::parse_strict_json;

/// Serializes a [`serde_json::Value`] into deterministic RFC 8785 (JCS) UTF-8 bytes.
///
/// # Errors
/// Returns [`LedgerError::NonFiniteNumber`] if any JSON number cannot be represented as a finite
/// IEEE-754 double.
pub fn canonicalize_jcs_value(value: &Value) -> Result<Vec<u8>, LedgerError> {
    let mut out = Vec::with_capacity(128);
    write_jcs_value(value, &mut out)?;
    Ok(out)
}

/// Serializes any `serde::Serialize` type to [`serde_json::Value`] and returns its RFC 8785 JCS bytes.
///
/// # Errors
/// Returns [`LedgerError::InvalidJson`] or [`LedgerError::NonFiniteNumber`] if serialization fails.
pub fn canonicalize_jcs<T: Serialize>(item: &T) -> Result<Vec<u8>, LedgerError> {
    let val = serde_json::to_value(item).map_err(|e| LedgerError::InvalidJson(e.to_string()))?;
    canonicalize_jcs_value(&val)
}

/// Computes the SHA-256 digest over the RFC 8785 JCS canonical encoding of `value`.
///
/// # Errors
/// Returns [`LedgerError::NonFiniteNumber`] if `value` contains a non-finite number.
pub fn hash_jcs_value(value: &Value) -> Result<Sha256Digest, LedgerError> {
    let bytes = canonicalize_jcs_value(value)?;
    Ok(Sha256Digest::hash_bytes(&bytes))
}

/// Strict ingress pipeline: parses `raw_json` (rejecting duplicate keys and non-finite floats),
/// canonicalizes it via RFC 8785 JCS, and returns `(parsed_value, jcs_bytes, jcs_sha256)`.
///
/// # Errors
/// Returns [`LedgerError`] if `raw_json` exceeds `max_bytes`, contains duplicate keys, is malformed,
/// or holds a non-finite IEEE-754 number.
pub fn parse_strict_and_canonicalize_jcs(
    raw_json: &[u8],
    max_bytes: usize,
) -> Result<(Value, Vec<u8>, Sha256Digest), LedgerError> {
    let parsed = parse_strict_json(raw_json, max_bytes)?;
    let jcs_bytes = canonicalize_jcs_value(&parsed)?;
    let digest = Sha256Digest::hash_bytes(&jcs_bytes);
    Ok((parsed, jcs_bytes, digest))
}

fn write_jcs_value(value: &Value, out: &mut Vec<u8>) -> Result<(), LedgerError> {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(num) => {
            let Some(f) = num.as_f64() else {
                return Err(LedgerError::NonFiniteNumber);
            };
            write_jcs_number(f, out)?;
        }
        Value::String(s) => write_jcs_string(s, out),
        Value::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_jcs_value(item, out)?;
            }
            out.push(b']');
        }
        Value::Object(map) => {
            let mut entries: Vec<(&str, &Value)> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            // RFC 8785 §3.2.3: lexicographical sort by UTF-16 code units.
            entries.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            out.push(b'{');
            for (idx, (key, val)) in entries.into_iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_jcs_string(key, out);
                out.push(b':');
                write_jcs_value(val, out)?;
            }
            out.push(b'}');
        }
    }
    Ok(())
}

fn write_jcs_string(s: &str, out: &mut Vec<u8>) {
    out.push(b'"');
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\u{0008}' => out.extend_from_slice(b"\\b"),
            '\u{0009}' => out.extend_from_slice(b"\\t"),
            '\u{000A}' => out.extend_from_slice(b"\\n"),
            '\u{000C}' => out.extend_from_slice(b"\\f"),
            '\u{000D}' => out.extend_from_slice(b"\\r"),
            c if (c as u32) <= 0x1F => {
                let code = c as u8;
                let hi = lowercase_hex_nibble(code >> 4);
                let lo = lowercase_hex_nibble(code & 0x0F);
                out.extend_from_slice(&[b'\\', b'u', b'0', b'0', hi, lo]);
            }
            c => {
                let mut buf = [0u8; 4];
                let encoded = c.encode_utf8(&mut buf);
                out.extend_from_slice(encoded.as_bytes());
            }
        }
    }
    out.push(b'"');
}

const fn lowercase_hex_nibble(nibble: u8) -> u8 {
    match nibble & 0x0F {
        0..=9 => b'0' + (nibble & 0x0F),
        n => b'a' + (n - 10),
    }
}

/// Formats an IEEE-754 double according to ECMA-262 `Number::toString` / RFC 8785 §3.2.2.3.
fn write_jcs_number(val: f64, out: &mut Vec<u8>) -> Result<(), LedgerError> {
    if !val.is_finite() {
        return Err(LedgerError::NonFiniteNumber);
    }
    // RFC 8785 §3.2.2.3: Both +0.0 and -0.0 serialize as "0".
    if val.to_bits() == 0.0_f64.to_bits() || val.to_bits() == (-0.0_f64).to_bits() {
        out.push(b'0');
        return Ok(());
    }

    if val.is_sign_negative() {
        out.push(b'-');
    }
    let abs_val = val.abs();

    let mut buffer = ryu::Buffer::new();
    let raw = buffer.format_finite(abs_val);
    let (digits, n) = extract_significand_and_exponent(raw)?;
    let k = i32::try_from(digits.len()).map_err(|_| LedgerError::NonFiniteNumber)?;

    if k <= n && n <= 21 {
        // Case 1: integer with trailing zeros up to 1e20
        out.extend_from_slice(digits.as_bytes());
        let zeros = usize::try_from(n - k).unwrap_or(0);
        for _ in 0..zeros {
            out.push(b'0');
        }
    } else if 0 < n && n <= 21 {
        // Case 2: fixed-point decimal with integer and fractional parts
        let split = usize::try_from(n).unwrap_or(0);
        if let (Some(int_part), Some(frac_part)) = (digits.get(..split), digits.get(split..)) {
            out.extend_from_slice(int_part.as_bytes());
            out.push(b'.');
            out.extend_from_slice(frac_part.as_bytes());
        }
    } else if -6 < n && n <= 0 {
        // Case 3: small fixed-point fraction down to 1e-6 ("0.000001")
        out.extend_from_slice(b"0.");
        let leading_zeros = usize::try_from(-n).unwrap_or(0);
        for _ in 0..leading_zeros {
            out.push(b'0');
        }
        out.extend_from_slice(digits.as_bytes());
    } else {
        // Case 4: scientific notation (`n <= -6` or `n > 21`)
        if k == 1 {
            out.extend_from_slice(digits.as_bytes());
        } else if let (Some(first), Some(rest)) = (digits.get(..1), digits.get(1..)) {
            out.extend_from_slice(first.as_bytes());
            out.push(b'.');
            out.extend_from_slice(rest.as_bytes());
        }
        out.push(b'e');
        let exp = n - 1;
        if exp >= 0 {
            out.push(b'+');
            out.extend_from_slice(exp.to_string().as_bytes());
        } else {
            out.extend_from_slice(exp.to_string().as_bytes());
        }
    }
    Ok(())
}

/// Parses `ryu`'s shortest positive decimal output (e.g. `"123.45"`, `"0.002"`, `"1e30"`, `"1.5e-7"`)
/// into `(significant_digits_without_trailing_zeros, n)` such that `value = 0.<digits> * 10^n`.
fn extract_significand_and_exponent(ryu_str: &str) -> Result<(String, i32), LedgerError> {
    let (mantissa, exp_part) = match ryu_str.split_once(['e', 'E']) {
        Some((m, e)) => {
            let parsed_e = e.parse::<i32>().map_err(|_| LedgerError::NonFiniteNumber)?;
            (m, parsed_e)
        }
        None => (ryu_str, 0),
    };

    let mut digits = String::with_capacity(mantissa.len());
    let mut frac_len: i32 = 0;
    let mut seen_dot = false;
    for b in mantissa.bytes() {
        if b == b'.' {
            seen_dot = true;
        } else if b.is_ascii_digit() {
            digits.push(char::from(b));
            if seen_dot {
                frac_len += 1;
            }
        } else {
            return Err(LedgerError::NonFiniteNumber);
        }
    }

    // Strip leading zeros (e.g. from "0.002" -> digits="0002", frac_len=3 -> trimmed="2", n = 4 - 3 - 3 = -2 -> 0.2 * 10^-2 = 0.002)
    let total_digits = i32::try_from(digits.len()).map_err(|_| LedgerError::NonFiniteNumber)?;
    let trimmed_start = digits.trim_start_matches('0');
    let leading_zeros = total_digits
        - i32::try_from(trimmed_start.len()).map_err(|_| LedgerError::NonFiniteNumber)?;
    let n = (total_digits - frac_len) - leading_zeros + exp_part;

    // Strip trailing zeros (e.g. ryu emits "1.0" for 1.0 -> trimmed="1")
    let clean_digits = trimmed_start.trim_end_matches('0').to_owned();
    if clean_digits.is_empty() {
        return Ok(("0".to_owned(), 1));
    }
    Ok((clean_digits, n))
}
