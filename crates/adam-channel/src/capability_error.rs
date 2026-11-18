//! Diagnostic-only formatting for known continuation capabilities at runtime transport seams.

use std::error::Error;
use std::fmt::Write;

const MAX_CAUSES: usize = 16;
const MAX_DIAGNOSTIC_BYTES: usize = 16 * 1024;

/// Correlatable error text with the supplied capability values removed.
#[derive(Debug)]
pub struct CapabilityDiagnostics {
    pub error_id: String,
    pub message: String,
    pub detail: String,
}

/// Formats a diagnostic copy; the original error and transport payload remain untouched.
pub fn format_capability_error(
    error: &(dyn Error + 'static),
    capabilities: &[&str],
) -> CapabilityDiagnostics {
    let mut secrets = Vec::new();
    for capability in capabilities.iter().filter(|value| !value.is_empty()) {
        secrets.push((*capability).to_string());
        let encoded = encode_component(capability);
        secrets.push(encoded.clone());
        secrets.push(lowercase_escapes(&encoded));
        // Debug/JSON cause dumps can escape a raw token's quotes or backslashes.
        let quoted = serde_json::to_string(capability).expect("string serialization");
        secrets.push(quoted[1..quoted.len() - 1].to_string());
        let debug = format!("{capability:?}");
        secrets.push(debug[1..debug.len() - 1].to_string());
    }
    secrets
        .sort_unstable_by(|left, right| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
    secrets.dedup();
    let redact = |mut text: String| {
        for secret in &secrets {
            text = text.replace(secret, "[redacted]");
        }
        if text.len() > MAX_DIAGNOSTIC_BYTES {
            let mut end = MAX_DIAGNOSTIC_BYTES;
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text.truncate(end);
        }
        text
    };
    let mut detail = format!("{error:?}");
    let mut source = error.source();
    for _ in 0..MAX_CAUSES {
        let Some(cause) = source else { break };
        let _ = write!(detail, "\n[cause]: {cause:?}");
        source = cause.source();
    }
    CapabilityDiagnostics {
        error_id: redact(uuid::Uuid::new_v4().to_string()),
        message: redact(error.to_string()),
        detail: redact(detail),
    }
}

fn encode_component(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn lowercase_escapes(value: &str) -> String {
    let mut bytes = value.as_bytes().to_vec();
    let mut offset = 0;
    while offset + 2 < bytes.len() {
        if bytes[offset] == b'%' {
            bytes[offset + 1].make_ascii_lowercase();
            bytes[offset + 2].make_ascii_lowercase();
            offset += 3;
        } else {
            offset += 1;
        }
    }
    String::from_utf8(bytes).expect("only ASCII percent escapes are changed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("backing store unavailable: {message}")]
    struct Failure {
        message: String,
        #[source]
        cause: std::io::Error,
    }

    #[test]
    fn scrubs_known_raw_encoded_overlapping_and_unicode_capabilities_from_causes() {
        let parent = "parent:秘密 /+?";
        let child = "parent:秘密 /+?child";
        let encoded = encode_component(child);
        let failure = Failure {
            message: format!("{parent} and {child}"),
            cause: std::io::Error::other(format!(
                "request /callback/{encoded} {} failed",
                lowercase_escapes(&encoded)
            )),
        };
        let diagnostic = format_capability_error(&failure, &[parent, child, ""]);
        let text = format!("{diagnostic:?}");
        for token in [
            parent.to_string(),
            child.to_string(),
            encode_component(parent),
            lowercase_escapes(&encode_component(parent)),
            lowercase_escapes(&encoded),
            encoded,
        ] {
            assert!(
                !text.contains(&token),
                "diagnostics retained a known capability"
            );
        }
        assert!(diagnostic.message.contains("backing store unavailable"));
        assert!(diagnostic.detail.contains("[cause]"));
        assert!(diagnostic.detail.contains("request /callback/"));
        assert!(!diagnostic.error_id.is_empty());
        assert!(
            failure.to_string().contains(parent),
            "original error remains unchanged"
        );
    }

    #[test]
    fn empty_values_do_not_change_diagnostics_and_scrubbing_precedes_output_bound() {
        let token = "private:capability";
        let failure =
            std::io::Error::other(format!("{}{}", "a".repeat(MAX_DIAGNOSTIC_BYTES - 2), token));
        let diagnostic = format_capability_error(&failure, &["", token]);
        assert!(diagnostic.message.len() <= MAX_DIAGNOSTIC_BYTES);
        assert!(!diagnostic.message.contains("private"));
        let ordinary = format_capability_error(&std::io::Error::other("nonsecret outage"), &[""]);
        assert_eq!(ordinary.message, "nonsecret outage");
    }
    #[test]
    fn caps_source_walk_even_when_an_error_reports_itself_as_a_cause() {
        #[derive(Debug)]
        struct Cycle;
        impl std::fmt::Display for Cycle {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("diagnostic cycle")
            }
        }
        impl Error for Cycle {
            fn source(&self) -> Option<&(dyn Error + 'static)> {
                Some(self)
            }
        }
        let diagnostic = format_capability_error(&Cycle, &[]);
        assert_eq!(diagnostic.detail.matches("[cause]").count(), MAX_CAUSES);
    }
    #[test]
    fn scrubs_capabilities_escaped_by_debug_and_json_cause_rendering() {
        let token = "parent:\"secret\\value\u{0000}";
        let error = std::io::Error::other(token.to_string());
        let diagnostic = format_capability_error(&error, &[token]);
        assert_eq!(diagnostic.message, "[redacted]");
        assert!(!diagnostic.detail.contains("secret"));
        assert!(!diagnostic.detail.contains("value"));
    }
}
