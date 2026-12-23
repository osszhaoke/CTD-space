//! Linear-time, zero-regex-backtracking log & diagnostic redaction helpers.
//!
//! Scrubs Bearer tokens, URL `token=` parameters, `/locations/<digits>`, JSON credential fields,
//! email addresses, 36-char UUIDs, and MQTT hardware sensor topics before diagnostic output.

const JSON_SECRET_KEYS: [&str; 7] = [
    "password",
    "cloud_api_token",
    "mqtt_password",
    "bearer_token",
    "refresh_token",
    "client_secret",
    "access_token",
];

/// Redacts an MQTT topic containing a hardware hex sensor ID (`airgradient/readings/84fce6...`
/// -> `airgradient/readings/<REDACTED>`).
#[must_use]
pub fn redact_mqtt_topic(topic: &str) -> String {
    const PREFIX: &str = "airgradient/readings/";
    let Some(rest) = topic.strip_prefix(PREFIX) else {
        return topic.to_owned();
    };
    let hex_len = rest.bytes().take_while(u8::is_ascii_hexdigit).count();
    if (6..=16).contains(&hex_len) {
        let suffix = rest.get(hex_len..).unwrap_or("");
        format!("{PREFIX}<REDACTED>{suffix}")
    } else {
        topic.to_owned()
    }
}

/// Masks an email address preserving only the first character of the local part and the domain
/// (`"alice@example.com"` -> `"a***@example.com"`).
#[must_use]
pub fn mask_email(email: &str) -> String {
    let Some((local, domain)) = email.split_once('@') else {
        return "—".to_owned();
    };
    if local.is_empty() || domain.is_empty() {
        return "—".to_owned();
    }
    let mut chars = local.chars();
    let Some(first) = chars.next() else {
        return "—".to_owned();
    };
    if chars.next().is_some() {
        format!("{first}***@{domain}")
    } else {
        format!("*@{domain}")
    }
}

/// Masks an opaque identifier keeping at most `keep_start` and `keep_end` Unicode scalar values.
#[must_use]
pub fn mask_identifier(raw: &str, keep_start: usize, keep_end: usize) -> String {
    if raw.is_empty() {
        return "—".to_owned();
    }
    let chars: Vec<char> = raw.chars().collect();
    if chars.len() <= keep_start.saturating_add(keep_end) {
        return "***".to_owned();
    }
    let start: String = chars.get(..keep_start).unwrap_or(&[]).iter().collect();
    let end: String = chars
        .get(chars.len().saturating_sub(keep_end)..)
        .unwrap_or(&[])
        .iter()
        .collect();
    format!("{start}***{end}")
}

/// Scrubs sensitive credentials, tokens, location IDs, emails, UUIDs, and MQTT sensor IDs
/// from a single diagnostic or log line in linear `O(n)` time.
#[must_use]
pub fn redact_diagnostic_line(line: &str) -> String {
    let step1 = redact_bearer_tokens(line);
    let step2 = redact_query_tokens(&step1);
    let step3 = redact_location_paths(&step2);
    let step4 = redact_json_secret_fields(&step3);
    let step5 = redact_inline_mqtt_topics(&step4);
    let step6 = redact_uuids(&step5);
    redact_emails(&step6)
}

fn redact_bearer_tokens(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = find_ascii_case_insensitive(rest, "bearer ") {
        out.push_str(rest.get(..idx).unwrap_or(""));
        out.push_str("Bearer ");
        let after = rest.get(idx + "bearer ".len()..).unwrap_or("");
        let trimmed = after.trim_start_matches(' ');
        if trimmed.starts_with("[MASKED_TOKEN]") {
            out.push_str("[MASKED_TOKEN]");
            rest = trimmed.get("[MASKED_TOKEN]".len()..).unwrap_or("");
            continue;
        }
        // Include standard Base64 `/` as well as URL-safe/JWT/opaque token bytes (`~`, `:`, `+`, `=`)
        let tok_len = trimmed
            .bytes()
            .take_while(|b| {
                b.is_ascii_alphanumeric()
                    || matches!(*b, b'_' | b'-' | b'.' | b'=' | b'+' | b'/' | b'~' | b':')
            })
            .count();
        if tok_len >= 4 {
            out.push_str("[MASKED_TOKEN]");
            rest = trimmed.get(tok_len..).unwrap_or("");
        } else {
            out.push_str(trimmed.get(..tok_len).unwrap_or(""));
            rest = trimmed.get(tok_len..).unwrap_or("");
        }
    }
    out.push_str(rest);
    out
}

fn redact_query_tokens(input: &str) -> String {
    const QUERY_SECRET_KEYS: [&str; 5] = [
        "token=",
        "password=",
        "client_secret=",
        "api_key=",
        "secret=",
    ];
    let mut current = input.to_owned();
    for needle in QUERY_SECRET_KEYS {
        let mut out = String::with_capacity(current.len());
        let mut rest = current.as_str();
        while let Some(idx) = find_ascii_case_insensitive(rest, needle) {
            let prefix = rest.get(..idx + needle.len()).unwrap_or("");
            out.push_str(prefix);
            let after = rest.get(idx + needle.len()..).unwrap_or("");
            if after.starts_with("[MASKED]") {
                out.push_str("[MASKED]");
                rest = after.get("[MASKED]".len()..).unwrap_or("");
                continue;
            }
            let val_len = after
                .bytes()
                .take_while(|b| !b.is_ascii_whitespace() && *b != b'&' && *b != b'"' && *b != b'\'')
                .count();
            out.push_str("[MASKED]");
            rest = after.get(val_len..).unwrap_or("");
        }
        out.push_str(rest);
        current = out;
    }
    current
}

fn redact_location_paths(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = find_ascii_case_insensitive(rest, "/locations/") {
        out.push_str(rest.get(..idx + "/locations/".len()).unwrap_or(""));
        let after = rest.get(idx + "/locations/".len()..).unwrap_or("");
        let digits_len = after.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len > 0 {
            out.push_str("[MASKED_LOC]");
            rest = after.get(digits_len..).unwrap_or("");
        } else {
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn redact_json_secret_fields(input: &str) -> String {
    let mut current = input.to_owned();
    for key in JSON_SECRET_KEYS {
        let needle = format!("\"{key}\"");
        let mut out = String::with_capacity(current.len());
        let mut rest = current.as_str();
        while let Some(idx) = find_ascii_case_insensitive(rest, &needle) {
            out.push_str(rest.get(..idx + needle.len()).unwrap_or(""));
            let after_key = rest.get(idx + needle.len()..).unwrap_or("");
            let ws1 = after_key
                .bytes()
                .take_while(u8::is_ascii_whitespace)
                .count();
            let after_ws1 = after_key.get(ws1..).unwrap_or("");
            if let Some(after_colon) = after_ws1.strip_prefix(':') {
                let ws2 = after_colon
                    .bytes()
                    .take_while(u8::is_ascii_whitespace)
                    .count();
                let after_ws2 = after_colon.get(ws2..).unwrap_or("");
                if let Some(in_quote) = after_ws2.strip_prefix('"') {
                    out.push_str(after_key.get(..ws1).unwrap_or(""));
                    out.push(':');
                    out.push_str(after_colon.get(..ws2).unwrap_or(""));
                    out.push_str("\"[MASKED]\"");
                    rest = skip_quoted_json_string(in_quote);
                    continue;
                }
            }
            rest = after_key;
        }
        out.push_str(rest);
        current = out;
    }
    current
}

fn skip_quoted_json_string(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b == b'\\' {
            i = i.saturating_add(2);
            continue;
        }
        if b == b'"' {
            return s.get(i + 1..).unwrap_or("");
        }
        i = i.saturating_add(1);
    }
    ""
}

fn redact_inline_mqtt_topics(input: &str) -> String {
    const PREFIX: &str = "airgradient/readings/";
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find(PREFIX) {
        out.push_str(rest.get(..idx + PREFIX.len()).unwrap_or(""));
        let after = rest.get(idx + PREFIX.len()..).unwrap_or("");
        let hex_len = after.bytes().take_while(u8::is_ascii_hexdigit).count();
        if (6..=16).contains(&hex_len) {
            out.push_str("<REDACTED>");
            rest = after.get(hex_len..).unwrap_or("");
        } else {
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn redact_uuids(input: &str) -> String {
    let bytes = input.as_bytes();
    if bytes.len() < 36 {
        return input.to_owned();
    }
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if i + 36 <= bytes.len() {
            if let Some(candidate) = input.get(i..i + 36) {
                if is_uuid_36(candidate) {
                    let prefix8 = candidate.get(..8).unwrap_or("00000000");
                    out.push_str(prefix8);
                    out.push_str("-****-****-****-************");
                    i += 36;
                    continue;
                }
            }
        }
        let ch = input
            .get(i..)
            .and_then(|s| s.chars().next())
            .unwrap_or('\u{FFFD}');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_uuid_36(s: &str) -> bool {
    if s.len() != 36 {
        return false;
    }
    for (idx, b) in s.bytes().enumerate() {
        let ok = match idx {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        };
        if !ok {
            return false;
        }
    }
    true
}

fn redact_emails(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes.get(i) == Some(&b'@') {
            let mut start = i;
            while start > cursor
                && bytes
                    .get(start - 1)
                    .is_some_and(|b| is_email_local_byte(*b))
            {
                start -= 1;
            }
            let mut end = i + 1;
            while end < bytes.len() && bytes.get(end).is_some_and(|b| is_email_domain_byte(*b)) {
                end += 1;
            }
            // Trim trailing dot punctuation (e.g. end of sentence)
            while end > i + 1 && bytes.get(end - 1) == Some(&b'.') {
                end -= 1;
            }
            let domain = input.get(i + 1..end).unwrap_or("");
            if start < i && domain.contains('.') && !domain.starts_with('.') {
                out.push_str(input.get(cursor..start).unwrap_or(""));
                let full_email = input.get(start..end).unwrap_or("");
                out.push_str(&mask_email(full_email));
                cursor = end;
                i = end;
                continue;
            }
        }
        i += 1;
    }
    out.push_str(input.get(cursor..).unwrap_or(""));
    out
}

const fn is_email_local_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'+' | b'-')
}

const fn is_email_domain_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.')
}

fn find_ascii_case_insensitive(haystack: &str, needle_lower: &str) -> Option<usize> {
    let h = haystack.as_bytes();
    let n = needle_lower.as_bytes();
    if n.is_empty() || h.len() < n.len() {
        return None;
    }
    h.windows(n.len())
        .position(|window| window.eq_ignore_ascii_case(n))
}
