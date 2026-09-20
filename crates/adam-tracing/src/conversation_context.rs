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
