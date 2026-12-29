//! Best-effort redaction for structured log fields and free-form values.

const SENSITIVE_FIELD_NAMES: &[&str] = &[
    "authorization",
    "proxy_authorization",
    "api_key",
    "apikey",
    "token",
    "access_token",
    "refresh_token",
    "id_token",
    "password",
    "passwd",
    "secret",
    "client_secret",
    "cookie",
    "credential",
    "credentials",
    "private_key",
    "auth",
    "authentication",
];

const SENSITIVE_KEY_PATTERNS: &[&str] = &[
    "authorization",
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "id_token",
    "client_secret",
    "private_key",
    "password",
    "passwd",
    "secret",
    "cookie",
    "credential",
    "credentials",
    "token",
];

/// Returns whether a structured field name carries a credential.
pub(crate) fn is_sensitive_field(name: &str) -> bool {
    let normalized = name.trim().to_ascii_lowercase().replace('-', "_");
    if SENSITIVE_FIELD_NAMES.contains(&normalized.as_str()) {
        return true;
    }
    [
        "_token",
        "_secret",
        "_password",
        "_passwd",
        "_credential",
        "_credentials",
        "_api_key",
        "_apikey",
        "_authorization",
        "_cookie",
        "_private_key",
        "_client_secret",
    ]
    .iter()
    .any(|suffix| normalized.ends_with(suffix))
}

/// Redacts common credential shapes from a free-form string.
///
/// This is intentionally conservative: it does not attempt to detect arbitrary
/// high-entropy tokens without context, but it removes bearer credentials,
/// sensitive key/value pairs, and URL userinfo.
pub(crate) fn redact_text(input: &str) -> String {
    let with_bearer = redact_bearer_tokens(input);
    let with_assignments = redact_sensitive_assignments(&with_bearer);
    redact_url_userinfo(&with_assignments)
}

fn redact_bearer_tokens(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let mut cursor = 0;
    while cursor < bytes.len() {
        if let Some(offset) = find_ignore_ascii_case(&bytes[cursor..], b"bearer ") {
            let keyword_start = cursor + offset;
            let value_start = keyword_start + b"bearer ".len();
            output.push_str(&input[cursor..value_start]);
            let value_end = bytes[value_start..]
                .iter()
                .position(|byte| is_value_delimiter(*byte))
                .map_or(bytes.len(), |position| value_start + position);
            if value_end > value_start {
                output.push_str("[REDACTED]");
            }
            cursor = value_end;
        } else {
            output.push_str(&input[cursor..]);
            break;
        }
    }
    output
}

fn redact_sensitive_assignments(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let mut cursor = 0;
    while cursor < bytes.len() {
        let mut matched = None;
        for key in SENSITIVE_KEY_PATTERNS {
            let key_bytes = key.as_bytes();
            if cursor + key_bytes.len() > bytes.len() {
                continue;
            }
            if !bytes[cursor..cursor + key_bytes.len()].eq_ignore_ascii_case(key_bytes) {
                continue;
            }
            if cursor > 0 && is_key_char(bytes[cursor - 1]) {
                continue;
            }
            let mut after_key = cursor + key_bytes.len();
            if after_key < bytes.len() && is_key_char(bytes[after_key]) {
                continue;
            }
            if after_key < bytes.len() && matches!(bytes[after_key], b'"' | b'\'') {
                after_key += 1;
            }
            let mut separator = after_key;
            while separator < bytes.len() && bytes[separator].is_ascii_whitespace() {
                separator += 1;
            }
            if separator >= bytes.len() || !matches!(bytes[separator], b'=' | b':') {
                continue;
            }
            let mut value_start = separator + 1;
            while value_start < bytes.len() && bytes[value_start].is_ascii_whitespace() {
                value_start += 1;
            }
            if value_start >= bytes.len() {
                matched = Some((value_start, value_start, None));
                break;
            }
            let quote = matches!(bytes[value_start], b'"' | b'\'').then_some(bytes[value_start]);
            if let Some(quote) = quote {
                value_start += 1;
                let close = bytes[value_start..]
                    .iter()
                    .position(|byte| *byte == quote)
                    .map(|offset| value_start + offset);
                matched = Some((value_start, close.unwrap_or(bytes.len()), Some(quote)));
            } else {
                let value_end = bytes[value_start..]
                    .iter()
                    .position(|byte| is_value_delimiter(*byte))
                    .map_or(bytes.len(), |offset| value_start + offset);
                matched = Some((value_start, value_end, None));
            }
            break;
        }
        if let Some((value_start, value_end, quote)) = matched {
            output.push_str(&input[cursor..value_start]);
            output.push_str("[REDACTED]");
            if let Some(quote) = quote {
                if value_end < bytes.len() {
                    output.push(quote as char);
                }
                cursor = value_end.min(bytes.len());
                if value_end < bytes.len() {
                    cursor += 1;
                }
            } else {
                cursor = value_end;
            }
        } else {
            let character = input[cursor..].chars().next().expect("cursor is in bounds");
            output.push(character);
            cursor += character.len_utf8();
        }
    }
    output
}

fn redact_url_userinfo(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = String::with_capacity(input.len());
    let mut cursor = 0;
    while let Some(offset) = input[cursor..].find("://") {
        let scheme_end = cursor + offset + 3;
        output.push_str(&input[cursor..scheme_end]);
        let authority_end = bytes[scheme_end..]
            .iter()
            .position(|byte| {
                byte.is_ascii_whitespace() || matches!(byte, b'/' | b'?' | b'#' | b'"' | b'\'')
            })
            .map_or(bytes.len(), |position| scheme_end + position);
        if let Some(at_offset) = bytes[scheme_end..authority_end]
            .iter()
            .position(|byte| *byte == b'@')
        {
            let at = scheme_end + at_offset;
            output.push_str("[REDACTED]@");
            cursor = at + 1;
        } else {
            output.push_str(&input[scheme_end..authority_end]);
            cursor = authority_end;
        }
    }
    output.push_str(&input[cursor..]);
    output
}

fn find_ignore_ascii_case(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    (0..=haystack.len() - needle.len())
        .find(|index| haystack[*index..*index + needle.len()].eq_ignore_ascii_case(needle))
}

fn is_key_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn is_value_delimiter(byte: u8) -> bool {
    byte.is_ascii_whitespace()
        || matches!(byte, b',' | b';' | b'&' | b')' | b']' | b'}' | b'"' | b'\'')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sensitive_field_names_are_detected_without_hiding_metrics() {
        for name in [
            "authorization",
            "api_key",
            "Access-Token",
            "password",
            "client_secret",
            "cookie",
            "credential",
        ] {
            assert!(is_sensitive_field(name), "{name} must be redacted");
        }
        for name in [
            "session_id",
            "turn_id",
            "token_usage",
            "max_tokens",
            "duration_ms",
        ] {
            assert!(!is_sensitive_field(name), "{name} must stay visible");
        }
    }

    #[test]
    fn bearer_credentials_are_removed() {
        let redacted = redact_text("request failed: Authorization: Bearer sk-secret-123");
        assert!(!redacted.contains("sk-secret-123"));
        assert!(redacted.contains("[REDACTED]"));
    }

    #[test]
    fn sensitive_assignments_and_json_fields_are_redacted() {
        let redacted = redact_text("api_key=abc123 password=\"hunter2\" ok=true");
        assert!(!redacted.contains("abc123"));
        assert!(!redacted.contains("hunter2"));
        assert!(redacted.contains("ok=true"));

        let json = redact_text(r#"{"api_key":"sk-123","mode":"safe"}"#);
        assert!(!json.contains("sk-123"));
        assert!(json.contains("mode"));
        let parsed: serde_json::Value =
            serde_json::from_str(&json).expect("redacted JSON stays valid");
        assert_eq!(parsed["api_key"], "[REDACTED]");
        assert_eq!(parsed["mode"], "safe");
    }

    #[test]
    fn url_userinfo_is_redacted_but_host_and_path_survive() {
        let redacted = redact_text("see https://user:pass@example.com/path?token=abc");
        assert!(!redacted.contains("user:pass"));
        assert!(!redacted.contains("token=abc"));
        assert!(redacted.contains("[REDACTED]@example.com/path"));
    }
}
