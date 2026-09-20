//! Every hook a session answers to (`execution/session/hook-tokens.ts`).

use adam_context::key_names::*;
use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{JsonObject, JsonValue};

use crate::durable_session_store::DurableSessionState;

/// Serialized-context slot recording the continuation aliases a channel handler selected.
pub const CONTINUATION_HOOK_TOKENS_KEY_NAME: &str = "eve.continuationHookTokens";

/// Derives the full hook set from committed state: the stable command inbox plus each
/// continuation alias. This is the one source of truth for claims at boot and at every state
/// transition.
pub fn session_hook_tokens(
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
) -> Vec<String> {
    let mut tokens = vec![session_command_hook_token(&session_state.session_id)];
    if let Some(JsonValue::Array(recorded)) =
        serialized_context.get(CONTINUATION_HOOK_TOKENS_KEY_NAME)
    {
        for value in recorded {
            if let Some(token) = value.as_str()
                && !token.is_empty()
                && !tokens.iter().any(|existing| existing == token)
            {
                tokens.push(token.to_string());
            }
        }
    }
    let continuation = &session_state.continuation_token;
    if !continuation.is_empty() && !tokens.iter().any(|existing| existing == continuation) {
        tokens.push(continuation.clone());
    }
    tokens
}

/// `eve.channel` is the only serialized slot the session tier reads by name outside the keys
/// crate; re-exported so callers do not duplicate the literal.
pub const CHANNEL_SLOT_NAME: &str = CHANNEL_CONTEXT_KEY_NAME;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durable_session_store::create_durable_session_state;
    use adam_harness::types::HarnessSession;
    use serde_json::json;

    #[test]
    fn derives_the_stable_inbox_and_every_alias() {
        let state = create_durable_session_state(&HarnessSession {
            session_id: "sess_1".into(),
            continuation_token: "slack:thread-2".into(),
            ..Default::default()
        });
        let mut ctx = JsonObject::new();
        ctx.insert(
            CONTINUATION_HOOK_TOKENS_KEY_NAME.into(),
            json!(["slack:thread-1", "slack:thread-2", ""]),
        );
        assert_eq!(
            session_hook_tokens(&ctx, &state),
            vec![
                "eve:session:sess_1:inbox".to_string(),
                "slack:thread-1".into(),
                "slack:thread-2".into(),
            ]
        );
    }

    #[test]
    fn an_empty_continuation_token_claims_only_the_stable_inbox() {
        let state = create_durable_session_state(&HarnessSession {
            session_id: "sess_1".into(),
            ..Default::default()
        });
        assert_eq!(
            session_hook_tokens(&JsonObject::new(), &state),
            vec!["eve:session:sess_1:inbox".to_string()]
        );
    }
}
