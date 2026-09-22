//! The eve-assigned conversation id, carried in context and baggage (`tracing/conversation-context.ts`).

use adam_context::container::current_context;
use adam_context::key::ContextReaderExt;
use adam_context::keys::CONVERSATION_ID_KEY;
use adam_protocol::baggage::{BaggageRead, read_baggage_member, replace_baggage_member};

const BAGGAGE_KEY: &str = "eve.conversation.id";
const MAX_ID_BYTES: usize = 1024;

fn has_forbidden_control_char(value: &str) -> bool {
    value.chars().any(|c| {
        let code = c as u32;
        (0x00..=0x1f).contains(&code)
            || (0x7f..=0x9f).contains(&code)
            || code == 0x2028
            || code == 0x2029
    })
}

/// Validates an untrusted candidate conversation id.
pub fn read_conversation_id(value: Option<&str>) -> Option<String> {
    let value = value?;
    if value.is_empty() || value.len() > MAX_ID_BYTES || has_forbidden_control_char(value) {
        return None;
    }
    Some(value.to_string())
}

/// Reads the active context's conversation id, falling back when absent or invalid.
pub fn resolve_conversation_id(fallback: &str) -> String {
    let stored = current_context().and_then(|ctx| ctx.lock().get(&CONVERSATION_ID_KEY).cloned());
    read_conversation_id(stored.as_deref()).unwrap_or_else(|| fallback.to_string())
}

pub fn read_conversation_baggage(value: Option<&str>) -> Option<String> {
    match read_baggage_member(value, BAGGAGE_KEY) {
        BaggageRead::Value(member) => read_conversation_id(Some(&member.value)),
        _ => None,
    }
}

pub fn write_conversation_baggage(
    value: Option<&str>,
    conversation_id: Option<&str>,
) -> Result<Option<String>, adam_protocol::baggage::BaggageOverflow> {
    let Some(id) = read_conversation_id(conversation_id) else {
        return Ok(value.map(str::to_string));
    };
    let encoded = adam_protocol::routes::encode_uri_component(&id);
    replace_baggage_member(value, BAGGAGE_KEY, Some(&encoded))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_empty_and_oversized_ids() {
        assert_eq!(read_conversation_id(None), None);
        assert_eq!(read_conversation_id(Some("")), None);
        let oversized = "x".repeat(MAX_ID_BYTES + 1);
        assert_eq!(read_conversation_id(Some(&oversized)), None);
    }

    #[test]
    fn rejects_control_characters() {
        assert_eq!(read_conversation_id(Some("conv\u{0001}id")), None);
        assert_eq!(read_conversation_id(Some("conv\u{2028}id")), None);
    }

    #[test]
    fn accepts_a_plain_id() {
        assert_eq!(
            read_conversation_id(Some("conv-1")),
            Some("conv-1".to_string())
        );
    }

    #[test]
    fn baggage_round_trips_a_conversation_id() {
        let written = write_conversation_baggage(None, Some("conv-1")).unwrap();
        let read = read_conversation_baggage(written.as_deref());
        assert_eq!(read, Some("conv-1".to_string()));
    }

    #[test]
    fn writing_an_invalid_id_keeps_the_original_baggage() {
        let written = write_conversation_baggage(Some("existing=1"), Some("")).unwrap();
        assert_eq!(written.as_deref(), Some("existing=1"));
    }
}

/// Ports of eve `tracing/conversation-context.test.ts` ("conversation correlation").
#[cfg(test)]
mod eve_ports {
    use super::*;
    use adam_context::container::{ContextContainer, share, with_context};

    #[test]
    fn round_trips_correlation_independently_of_policy_baggage() {
        let baggage = write_conversation_baggage(
            Some("eve.audience=private;ceiling=i0o0"),
            Some("root/session"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            read_conversation_baggage(Some(&baggage)).as_deref(),
            Some("root/session")
        );
        assert!(baggage.contains("eve.audience=private;ceiling=i0o0"));
    }

    #[test]
    fn rejects_malformed_duplicate_oversized_and_unsafe_identifiers() {
        assert_eq!(read_conversation_baggage(Some("eve.conversation.id")), None);
        assert_eq!(
            read_conversation_baggage(Some("eve.conversation.id=%ZZ")),
            None
        );
        assert_eq!(
            read_conversation_baggage(Some("eve.conversation.id=a,eve.conversation.id=b")),
            None
        );
        assert_eq!(read_conversation_id(Some(&"a".repeat(1025))), None);
        assert_eq!(read_conversation_id(Some("a\nb")), None);
        // eve's lone-surrogate case ("\ud800") is unrepresentable in a Rust `&str`; its
        // percent-encoded form decodes lossily and is covered by the baggage reader.
    }

    #[test]
    fn rejects_control_or_line_separator_even_when_percent_encoded() {
        for character in [
            '\u{0000}', '\u{001f}', '\u{007f}', '\u{0080}', '\u{009f}', '\u{2028}', '\u{2029}',
        ] {
            assert_eq!(
                read_conversation_id(Some(&format!("before{character}after"))),
                None,
                "{character:?}"
            );
            let encoded = adam_protocol::routes::encode_uri_component(&character.to_string());
            assert_eq!(
                read_conversation_baggage(Some(&format!("eve.conversation.id={encoded}"))),
                None,
                "{character:?}"
            );
        }
    }

    #[test]
    fn leaves_configured_baggage_unchanged_when_no_valid_replacement_is_available() {
        let baggage = "vendor=value, eve.conversation.id=operator";
        assert_eq!(
            write_conversation_baggage(Some(baggage), None)
                .unwrap()
                .as_deref(),
            Some(baggage)
        );
        assert_eq!(
            write_conversation_baggage(Some(baggage), Some("\n"))
                .unwrap()
                .as_deref(),
            Some(baggage)
        );
        assert_eq!(
            write_conversation_baggage(Some(baggage), Some("session"))
                .unwrap()
                .as_deref(),
            Some("vendor=value,eve.conversation.id=session")
        );
    }

    #[test]
    fn does_not_derive_an_established_conversation_from_privileged_lineage() {
        let mut container = ContextContainer::new();
        container.set(&CONVERSATION_ID_KEY, "original-conversation".to_string());
        let ctx = share(container);
        with_context(&ctx, || {
            assert_eq!(
                resolve_conversation_id("independent-remote-root"),
                "original-conversation"
            );
        });
    }
}
