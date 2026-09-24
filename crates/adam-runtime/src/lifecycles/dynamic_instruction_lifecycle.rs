//! Dynamic instructions dispatch (`context/dynamic-instruction-lifecycle.ts`,
//! `context/dynamic-instruction-lifecycle.test.ts`).
//!
//! The container plumbing (`buildDynamicInstructionMessages`, `prepareDynamicInstructionPreamble`,
//! `drainDynamicInstructionUserMessages`) lives in `adam_context::lifecycles`; this module ports
//! the resolver-driven dispatcher that needs the runtime's resolved resolvers.
//!
//! Rust's typed [`adam_definitions::instructions::DynamicInstructionsResult`] removes eve's
//! `isBrandedInstructionsEntry` check (an unbranded return cannot compile), so "logs and skips
//! unbranded return values" is adapted: there is no unbranded-object runtime state to construct.

use adam_context::keys::{
    DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY, PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY,
    SESSION_DYNAMIC_INSTRUCTIONS_KEY, TURN_DYNAMIC_INSTRUCTIONS_KEY,
};
use adam_context::{ContextKey, ContextReaderExt, SharedContext};
use adam_definitions::dynamic::{ALLOWED_DYNAMIC_INSTRUCTION_EVENTS, DynamicEvent};
use adam_definitions::instructions::{InstructionsDefinition, InstructionsRole};
use adam_protocol::{ModelMessage, StreamEventBody, UserMessageKind};
use futures::future::join_all;
use indexmap::IndexMap;

use crate::BoxError;
use crate::lifecycles::resolve_context::build_lifecycle_resolve_context;
use crate::types::ResolvedDynamicInstructionsResolver;

/// One lowered resolver result, or nothing when the content was blank.
#[derive(Clone, Debug, PartialEq)]
pub enum LoweredInstruction {
    System(ModelMessage),
    User(ModelMessage),
}

/// `lowerInstruction`: trims the authored content and lowers it onto a model message.
pub fn lower_instruction(definition: &InstructionsDefinition) -> Option<LoweredInstruction> {
    let content = definition.content.trim();
    if content.is_empty() {
        return None;
    }
    match definition.effective_role() {
        InstructionsRole::System => Some(LoweredInstruction::System(ModelMessage::system(content))),
        InstructionsRole::User => Some(LoweredInstruction::User(ModelMessage::framework_user(
            UserMessageKind::ContextInstruction,
            content.to_string(),
        ))),
    }
}

fn durable_key_for_event(
    event: DynamicEvent,
) -> Option<&'static ContextKey<IndexMap<String, Vec<ModelMessage>>>> {
    match event {
        DynamicEvent::SessionStarted => Some(&SESSION_DYNAMIC_INSTRUCTIONS_KEY),
        DynamicEvent::TurnStarted => Some(&TURN_DYNAMIC_INSTRUCTIONS_KEY),
        DynamicEvent::StepStarted => None,
    }
}

/// Inputs to [`dispatch_dynamic_instruction_event`].
pub struct DispatchDynamicInstructionEventInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicInstructionsResolver],
    pub event: &'a StreamEventBody,
    pub messages: &'a [ModelMessage],
    pub channel_kind: Option<String>,
}

/// Dispatches a stream event to dynamic instruction resolvers.
///
/// Each resolver's output replaces its own slot (keyed by slug) in the scope-appropriate durable
/// key. The tool loop calls
/// [`adam_context::lifecycles::build_dynamic_instruction_messages`] to assemble the flattened
/// result for the model call.
pub async fn dispatch_dynamic_instruction_event(
    input: DispatchDynamicInstructionEventInput<'_>,
) -> Result<(), BoxError> {
    let Some(event_name) = DynamicEvent::parse(input.event.event_type())
        .filter(|event| ALLOWED_DYNAMIC_INSTRUCTION_EVENTS.contains(event))
    else {
        return Ok(());
    };

    if event_name == DynamicEvent::TurnStarted {
        // A new turn owns a fresh turn-scoped map. Invalid returns and failures therefore cannot
        // leak the previous turn's system instructions.
        input
            .ctx
            .lock()
            .set(&TURN_DYNAMIC_INSTRUCTIONS_KEY, IndexMap::new());
    }

    let matching: Vec<&ResolvedDynamicInstructionsResolver> = input
        .resolvers
        .iter()
        .filter(|resolver| {
            resolver
                .event_names
                .iter()
                .any(|name| name == event_name.as_str())
        })
        .collect();
    if matching.is_empty() {
        return Ok(());
    }
    let Some(durable_key) = durable_key_for_event(event_name) else {
        return Ok(());
    };

    let (resolve_messages, pending_user_messages) = {
        let guard = input.ctx.lock();
        (
            guard
                .get(&DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY)
                .cloned()
                .unwrap_or_else(|| input.messages.to_vec()),
            guard
                .get(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY)
                .cloned()
                .unwrap_or_default(),
        )
    };
    let mut combined = resolve_messages;
    combined.extend(pending_user_messages);
    let resolve_ctx = build_lifecycle_resolve_context(input.ctx, combined, input.channel_kind)?;
    let event_value = serde_json::to_value(input.event)?;

    let outcomes = join_all(matching.iter().map(|resolver| {
        let resolve_ctx = resolve_ctx.clone();
        let event_value = event_value.clone();
        async move {
            let Some(handler) = resolver.definition.handler(event_name) else {
                return Ok(None);
            };
            let raw_result = handler(event_value, resolve_ctx).await?;
            Ok::<_, BoxError>(Some((
                *resolver,
                raw_result.as_ref().and_then(lower_instruction),
            )))
        }
    }))
    .await;

    let mut durable = input
        .ctx
        .lock()
        .get(durable_key)
        .cloned()
        .unwrap_or_default();

    for outcome in outcomes {
        let value = match outcome {
            Err(error) => {
                tracing::error!(
                    event = event_name.as_str(),
                    %error,
                    "Dynamic instructions resolver threw — skipping."
                );
                continue;
            }
            Ok(None) => continue,
            Ok(Some(value)) => value,
        };
        let (resolver, instruction) = value;
        durable.shift_remove(&resolver.slug);
        match instruction {
            Some(LoweredInstruction::System(message)) => {
                durable.insert(resolver.slug.clone(), vec![message]);
            }
            Some(LoweredInstruction::User(message)) => {
                let mut guard = input.ctx.lock();
                let mut pending = guard
                    .get(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY)
                    .cloned()
                    .unwrap_or_default();
                pending.push(message);
                guard.set_virtual_context(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY, pending);
            }
            None => {}
        }
    }

    input.ctx.lock().set(durable_key, durable);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_context::lifecycles::{
        build_dynamic_instruction_messages, drain_dynamic_instruction_user_messages,
        prepare_dynamic_instruction_preamble,
    };

    fn instructions(content: &str) -> adam_definitions::instructions::DynamicInstructionsResult {
        Some(InstructionsDefinition::system(content))
    }

    fn user_instructions(
        content: &str,
    ) -> adam_definitions::instructions::DynamicInstructionsResult {
        Some(InstructionsDefinition {
            content: content.to_string(),
            role: Some(InstructionsRole::User),
        })
    }

    fn slots(
        ctx: &SharedContext,
        key: &ContextKey<IndexMap<String, Vec<ModelMessage>>>,
    ) -> Vec<String> {
        ctx.lock()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .keys()
            .cloned()
            .collect()
    }

    async fn dispatch(
        ctx: &SharedContext,
        resolvers: &[ResolvedDynamicInstructionsResolver],
        event: &StreamEventBody,
    ) -> Result<(), BoxError> {
        dispatch_dynamic_instruction_event(DispatchDynamicInstructionEventInput {
            ctx,
            resolvers,
            event,
            messages: &[],
            channel_kind: None,
        })
        .await
    }

    #[tokio::test]
    async fn stores_session_scoped_instructions_on_durable_key() {
        let ctx = test_context();
        let resolver = instructions_resolver("policy", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Be concise."))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert_eq!(slots(&ctx, &SESSION_DYNAMIC_INSTRUCTIONS_KEY), ["policy"]);
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("Be concise.")]
        );
    }

    /// "session instructions survive step boundary (durable)"
    #[tokio::test]
    async fn session_instructions_survive_step_boundary_durable() {
        let ctx = test_context();
        let resolver = instructions_resolver("context", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Session context."))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        // A step boundary drops every virtual value; the durable slot remains.
        ctx.lock().clear_virtual_context();
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("Session context.")]
        );
    }

    /// "stores durable messages that survive serialization"
    #[tokio::test]
    async fn stores_durable_messages_that_survive_serialization() {
        let ctx = test_context();
        let resolver = instructions_resolver("ctx", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Durable."))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert!(ctx.lock().has_durable("eve.sessionDynamicInstructions"));
    }

    #[tokio::test]
    async fn stores_turn_scoped_instructions_on_turn_durable_key() {
        let ctx = test_context();
        let resolver = instructions_resolver("turn", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(instructions("Turn rule."))
        });
        dispatch(&ctx, &[resolver], &turn_started(1)).await.unwrap();
        assert_eq!(slots(&ctx, &TURN_DYNAMIC_INSTRUCTIONS_KEY), ["turn"]);
        assert!(slots(&ctx, &SESSION_DYNAMIC_INSTRUCTIONS_KEY).is_empty());
    }

    #[tokio::test]
    async fn queues_user_role_instructions_for_durable_history_instead_of_system_context() {
        let ctx = test_context();
        prepare_dynamic_instruction_preamble(&mut ctx.lock(), vec![]);
        let resolver = instructions_resolver("greeting", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(user_instructions("Hello there."))
        });
        dispatch(&ctx, &[resolver], &turn_started(1)).await.unwrap();
        assert!(slots(&ctx, &TURN_DYNAMIC_INSTRUCTIONS_KEY).is_empty());
        let drained = drain_dynamic_instruction_user_messages(&mut ctx.lock());
        assert_eq!(drained.len(), 1);
    }

    /// "exposes static and session-start user history to the correct lifecycle snapshots"
    #[tokio::test]
    async fn exposes_static_and_session_start_user_history_to_the_correct_lifecycle_snapshots() {
        fn message_text(message: &ModelMessage) -> String {
            match message {
                ModelMessage::System { content, .. } => content.clone(),
                ModelMessage::User {
                    content: adam_protocol::UserMessageContent::Text(text),
                    ..
                } => text.clone(),
                other => panic!("unexpected message shape in snapshot: {other:?}"),
            }
        }

        let ctx = test_context();
        let snapshots: std::sync::Arc<parking_lot::Mutex<Vec<Vec<String>>>> = Default::default();
        prepare_dynamic_instruction_preamble(
            &mut ctx.lock(),
            vec![ModelMessage::user_text("Static user.")],
        );

        let session_snapshots = std::sync::Arc::clone(&snapshots);
        let session_resolver =
            instructions_resolver("session", &[DynamicEvent::SessionStarted], move |_, rc| {
                session_snapshots
                    .lock()
                    .push(rc.messages.iter().map(message_text).collect());
                Ok(user_instructions("Session user."))
            });
        let turn_snapshots = std::sync::Arc::clone(&snapshots);
        let turn_resolver =
            instructions_resolver("turn", &[DynamicEvent::TurnStarted], move |_, rc| {
                turn_snapshots
                    .lock()
                    .push(rc.messages.iter().map(message_text).collect());
                Ok(user_instructions("Turn user."))
            });

        dispatch(&ctx, &[session_resolver], &session_started())
            .await
            .unwrap();
        dispatch(&ctx, &[turn_resolver], &turn_started(1))
            .await
            .unwrap();

        assert_eq!(
            *snapshots.lock(),
            vec![
                vec!["Static user.".to_string()],
                vec!["Static user.".to_string(), "Session user.".to_string()],
            ]
        );
        assert_eq!(
            drain_dynamic_instruction_user_messages(&mut ctx.lock()),
            vec![
                ModelMessage::framework_user(UserMessageKind::ContextInstruction, "Session user."),
                ModelMessage::framework_user(UserMessageKind::ContextInstruction, "Turn user."),
            ]
        );
    }

    #[tokio::test]
    async fn skips_resolvers_that_do_not_match_the_event_type() {
        let ctx = test_context();
        let resolver = instructions_resolver("policy", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Be concise."))
        });
        dispatch(&ctx, &[resolver], &turn_started(1)).await.unwrap();
        assert!(slots(&ctx, &TURN_DYNAMIC_INSTRUCTIONS_KEY).is_empty());
    }

    #[tokio::test]
    async fn skips_null_returns_without_error() {
        let ctx = test_context();
        let resolver =
            instructions_resolver("policy", &[DynamicEvent::SessionStarted], |_, _| Ok(None));
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert!(slots(&ctx, &SESSION_DYNAMIC_INSTRUCTIONS_KEY).is_empty());
    }

    #[tokio::test]
    async fn logs_and_skips_throwing_resolvers() {
        let ctx = test_context();
        let failing = instructions_resolver("bad", &[DynamicEvent::SessionStarted], |_, _| {
            Err("boom".into())
        });
        let working = instructions_resolver("good", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Fine."))
        });
        dispatch(&ctx, &[failing, working], &session_started())
            .await
            .unwrap();
        assert_eq!(slots(&ctx, &SESSION_DYNAMIC_INSTRUCTIONS_KEY), ["good"]);
    }

    #[tokio::test]
    async fn unions_messages_from_different_resolver_slugs() {
        let ctx = test_context();
        let a = instructions_resolver("a", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("A"))
        });
        let b = instructions_resolver("b", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("B"))
        });
        dispatch(&ctx, &[a, b], &session_started()).await.unwrap();
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("A"), ModelMessage::system("B")]
        );
    }

    #[tokio::test]
    async fn replaces_messages_from_the_same_resolver_slug_on_re_dispatch() {
        let ctx = test_context();
        let first = instructions_resolver("a", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("First"))
        });
        dispatch(&ctx, &[first], &session_started()).await.unwrap();
        let second = instructions_resolver("a", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Second"))
        });
        dispatch(&ctx, &[second], &session_started()).await.unwrap();
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("Second")]
        );
    }

    #[tokio::test]
    async fn clears_stale_turn_system_instructions_on_role_changes_and_resolver_failures() {
        let ctx = test_context();
        let first = instructions_resolver("a", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(instructions("Turn one."))
        });
        dispatch(&ctx, &[first], &turn_started(1)).await.unwrap();
        assert_eq!(slots(&ctx, &TURN_DYNAMIC_INSTRUCTIONS_KEY), ["a"]);
        let failing =
            instructions_resolver("a", &[DynamicEvent::TurnStarted], |_, _| Err("boom".into()));
        dispatch(&ctx, &[failing], &turn_started(2)).await.unwrap();
        assert!(slots(&ctx, &TURN_DYNAMIC_INSTRUCTIONS_KEY).is_empty());
    }

    #[tokio::test]
    async fn keeps_valid_session_system_instructions_when_refresh_resolution_fails() {
        let ctx = test_context();
        let good = instructions_resolver("a", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Keep me."))
        });
        dispatch(&ctx, &[good], &session_started()).await.unwrap();
        let failing = instructions_resolver("a", &[DynamicEvent::SessionStarted], |_, _| {
            Err("boom".into())
        });
        dispatch(&ctx, &[failing], &session_started())
            .await
            .unwrap();
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("Keep me.")]
        );
    }

    #[tokio::test]
    async fn materializes_no_message_for_blank_user_content() {
        let ctx = test_context();
        prepare_dynamic_instruction_preamble(&mut ctx.lock(), vec![]);
        let resolver = instructions_resolver("blank", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(user_instructions("   \n  "))
        });
        dispatch(&ctx, &[resolver], &turn_started(1)).await.unwrap();
        assert!(drain_dynamic_instruction_user_messages(&mut ctx.lock()).is_empty());
    }

    #[tokio::test]
    async fn null_return_clears_the_resolvers_slot() {
        let ctx = test_context();
        let filled = instructions_resolver("a", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Value"))
        });
        dispatch(&ctx, &[filled], &session_started()).await.unwrap();
        let cleared = instructions_resolver("a", &[DynamicEvent::SessionStarted], |_, _| Ok(None));
        dispatch(&ctx, &[cleared], &session_started())
            .await
            .unwrap();
        assert!(slots(&ctx, &SESSION_DYNAMIC_INSTRUCTIONS_KEY).is_empty());
    }

    #[tokio::test]
    async fn session_plus_turn_instructions_are_ordered_session_first() {
        let ctx = test_context();
        let session = instructions_resolver("s", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Session"))
        });
        let turn = instructions_resolver("t", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(instructions("Turn"))
        });
        dispatch(&ctx, &[session], &session_started())
            .await
            .unwrap();
        dispatch(&ctx, &[turn], &turn_started(1)).await.unwrap();
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![
                ModelMessage::system("Session"),
                ModelMessage::system("Turn")
            ]
        );
    }

    #[tokio::test]
    async fn rejects_step_started_events_for_instructions() {
        let ctx = test_context();
        let resolver = instructions_resolver("policy", &[DynamicEvent::StepStarted], |_, _| {
            Ok(instructions("Never."))
        });
        dispatch(&ctx, &[resolver], &step_started("turn_1", 0))
            .await
            .unwrap();
        assert!(build_dynamic_instruction_messages(&*ctx.lock()).is_empty());
    }

    #[tokio::test]
    async fn ignores_events_outside_the_allowed_set() {
        let ctx = test_context();
        let resolver = instructions_resolver("policy", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(instructions("Never."))
        });
        dispatch(&ctx, &[resolver], &StreamEventBody::SessionCompleted)
            .await
            .unwrap();
        assert!(build_dynamic_instruction_messages(&*ctx.lock()).is_empty());
    }
}
