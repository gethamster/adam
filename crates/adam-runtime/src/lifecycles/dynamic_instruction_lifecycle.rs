//! Dynamic instruction contributions rebuilt before every model call.

use adam_context::keys::{SESSION_DYNAMIC_INSTRUCTIONS_KEY, TURN_DYNAMIC_INSTRUCTIONS_KEY};
use adam_context::{ContextReaderExt, SharedContext, context_key};
use adam_definitions::instructions::{InstructionsDefinition, InstructionsRole};
use adam_harness::announcements::{Announcement, set_pending_announcement};
use adam_protocol::{ModelMessage, UserMessageKind};
use futures::future::join_all;
use indexmap::IndexMap;

use crate::BoxError;
use crate::lifecycles::resolve_context::{check_dynamic_evaluation_abort, evaluate_dynamic};
use crate::types::ResolvedDynamicInstructionsResolver;

context_key!(static DYNAMIC_INSTRUCTION_KEYS: Vec<String> = "eve.internal.dynamicInstructionKeys");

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

/// Inputs to ordinary instruction evaluation.
pub struct EvaluateDynamicInstructionsInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicInstructionsResolver],
    pub messages: &'a [ModelMessage],
    pub channel_kind: Option<String>,
}

/// Replaces system contributions and announces changed user-role instructions by stable key.
pub async fn evaluate_dynamic_instructions(
    input: EvaluateDynamicInstructionsInput<'_>,
) -> Result<(), BoxError> {
    let outcomes = join_all(input.resolvers.iter().map(|resolver| {
        let input = &input;
        async move {
            let scope = format!("instructions:{}", resolver.slug);
            let evaluation = evaluate_dynamic(
                input.ctx,
                &resolver.source,
                &scope,
                &resolver.definition,
                input.messages.to_vec(),
                input.channel_kind.clone(),
            )
            .await?;
            let (result, commit) = evaluation.into_parts();
            let lowered = result.as_ref().and_then(lower_instruction);
            Ok::<_, BoxError>((resolver, lowered, commit))
        }
    }))
    .await;
    check_dynamic_evaluation_abort(input.ctx)?;
    // Record withdrawals as empty values so reappearing user instructions are announced again.
    let mut prior_keys = input
        .ctx
        .lock()
        .get(&DYNAMIC_INSTRUCTION_KEYS)
        .cloned()
        .unwrap_or_default();
    prior_keys.extend(input.resolvers.iter().map(|resolver| resolver.slug.clone()));
    let mut announcements: IndexMap<String, Announcement> = prior_keys
        .into_iter()
        .map(|slug| {
            (
                format!("instructions:{slug}"),
                Announcement::new("", |_| None),
            )
        })
        .collect();

    let mut durable = IndexMap::new();
    for outcome in outcomes {
        let (resolver, instruction, commit) = match outcome {
            Ok(value) => value,
            Err(error) => {
                tracing::error!(%error, "Dynamic instructions evaluation failed.");
                continue;
            }
        };
        check_dynamic_evaluation_abort(input.ctx)?;
        commit.commit()?;
        match instruction {
            Some(LoweredInstruction::System(message)) => {
                durable.insert(resolver.slug.clone(), vec![message]);
            }
            Some(LoweredInstruction::User(ModelMessage::User {
                content: adam_protocol::UserMessageContent::Text(content),
                ..
            })) => {
                announcements.insert(
                    format!("instructions:{}", resolver.slug),
                    Announcement::new(content.clone(), move |_| Some(content.clone())),
                );
            }
            _ => {}
        }
    }
    check_dynamic_evaluation_abort(input.ctx)?;
    let mut guard = input.ctx.lock();
    for (key, announcement) in announcements {
        set_pending_announcement(&mut guard, &key, Some(announcement));
    }
    guard.set(
        &DYNAMIC_INSTRUCTION_KEYS,
        input
            .resolvers
            .iter()
            .map(|resolver| resolver.slug.clone())
            .collect(),
    );
    guard.set(&SESSION_DYNAMIC_INSTRUCTIONS_KEY, IndexMap::new());
    guard.set(&TURN_DYNAMIC_INSTRUCTIONS_KEY, durable);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_context::lifecycles::build_dynamic_instruction_messages;
    use adam_harness::announcements::get_pending_announcements;

    async fn evaluate(ctx: &SharedContext, resolvers: &[ResolvedDynamicInstructionsResolver]) {
        evaluate_dynamic_instructions(EvaluateDynamicInstructionsInput {
            ctx,
            resolvers,
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn replaces_the_complete_system_contribution_before_each_call() {
        let ctx = test_context();
        let first =
            instructions_resolver("a", |_| Ok(Some(InstructionsDefinition::system(" First "))));
        let second =
            instructions_resolver("b", |_| Ok(Some(InstructionsDefinition::system("Second"))));
        evaluate(&ctx, &[first, second]).await;
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![
                ModelMessage::system("First"),
                ModelMessage::system("Second"),
            ]
        );
        let replacement =
            instructions_resolver("a", |_| Ok(Some(InstructionsDefinition::system("Updated"))));
        evaluate(&ctx, &[replacement]).await;
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("Updated")]
        );
        evaluate(&ctx, &[]).await;
        assert!(build_dynamic_instruction_messages(&*ctx.lock()).is_empty());
    }

    #[tokio::test]
    async fn reevaluates_the_same_definition_on_every_call_and_withdraws_null() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = instructions_resolver("policy", move |_| {
            Ok((counter.fetch_add(1, Ordering::SeqCst) == 0)
                .then(|| InstructionsDefinition::system("Once")))
        });
        let ctx = test_context();
        evaluate(&ctx, std::slice::from_ref(&resolver)).await;
        assert_eq!(build_dynamic_instruction_messages(&*ctx.lock()).len(), 1);
        evaluate(&ctx, &[resolver]).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(build_dynamic_instruction_messages(&*ctx.lock()).is_empty());
    }

    #[tokio::test]
    async fn publishes_user_instructions_under_a_stable_announcement_key() {
        let ctx = test_context();
        let resolver = instructions_resolver("policy", |_| {
            Ok(Some(InstructionsDefinition {
                content: " Be concise. ".into(),
                role: Some(InstructionsRole::User),
            }))
        });
        evaluate(&ctx, std::slice::from_ref(&resolver)).await;
        evaluate(&ctx, &[resolver]).await;
        assert!(build_dynamic_instruction_messages(&*ctx.lock()).is_empty());
        let announcements = get_pending_announcements(&ctx.lock());
        assert_eq!(announcements.len(), 1);
        assert_eq!(announcements["instructions:policy"].value, "Be concise.");
        assert_eq!(
            (announcements["instructions:policy"].render)(None),
            Some("Be concise.".into())
        );
        let withdrawn = instructions_resolver("policy", |_| Ok(None));
        evaluate(&ctx, &[withdrawn]).await;
        assert_eq!(
            get_pending_announcements(&ctx.lock())["instructions:policy"].value,
            ""
        );
    }

    #[tokio::test]
    async fn skips_a_failed_resolver_without_retaining_its_old_system_contribution() {
        let ctx = test_context();
        evaluate(
            &ctx,
            &[instructions_resolver("a", |_| {
                Ok(Some(InstructionsDefinition::system("Old")))
            })],
        )
        .await;
        let bad = instructions_resolver("a", |_| Err("boom".into()));
        let good = instructions_resolver("b", |_| Ok(Some(InstructionsDefinition::system("Good"))));
        evaluate(&ctx, &[bad, good]).await;
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("Good")]
        );
    }

    #[test]
    fn trims_and_omits_blank_content() {
        assert_eq!(
            lower_instruction(&InstructionsDefinition::system(" \n ")),
            None
        );
        assert_eq!(
            lower_instruction(&InstructionsDefinition::system(" x ")),
            Some(LoweredInstruction::System(ModelMessage::system("x")))
        );
    }
    #[tokio::test]
    async fn cancellation_does_not_withdraw_the_prior_instruction_contribution() {
        let ctx = test_context();
        evaluate(
            &ctx,
            &[instructions_resolver("policy", |_| {
                Ok(Some(InstructionsDefinition::system("Old")))
            })],
        )
        .await;
        let abort = adam_definitions::CancelToken::new();
        crate::lifecycles::resolve_context::prepare_dynamic_revision(
            &ctx,
            "revision",
            Some(abort.clone()),
        );
        let cancelled = instructions_resolver("policy", move |_| {
            abort.cancel();
            Ok(None)
        });
        assert!(
            evaluate_dynamic_instructions(EvaluateDynamicInstructionsInput {
                ctx: &ctx,
                resolvers: &[cancelled],
                messages: &[],
                channel_kind: None
            })
            .await
            .is_err()
        );
        assert_eq!(
            build_dynamic_instruction_messages(&*ctx.lock()),
            vec![ModelMessage::system("Old")]
        );
    }
}
