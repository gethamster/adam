//! Per-step holding pen for the full interrupt signal a tool returns from `execute`
//! (`harness/tool-interrupts.ts`). Virtual context: never serialized, wiped each step.
//!
//! eve `harness/tool-interrupts.test.ts`: "applies execute serialization checks to every yielded
//! result" is eve-only. That case yields a circular-reference plain object from a generator and
//! expects `ToolOutputSerializationError` before the value reaches the model. Every per-item
//! result adam's `wrap_tool_execute` normalizes is already a [`adam_protocol::JsonValue`]
//! (see [`crate::tool_model_output::normalize_tool_json_output`]), a tree with no possible
//! reference cycles or other non-serializable JS shapes, so the runtime check this case
//! exercises is structurally guaranteed away by the type system rather than a case to test.

use adam_context::{ContextContainer, ContextReaderExt};
use indexmap::IndexMap;

use crate::authorization::AuthorizationSignal;

adam_context::context_key!(
    transient
    pub static PENDING_TOOL_INTERRUPTS_KEY: IndexMap<String, AuthorizationSignal> = "eve.pendingToolInterrupts"
);

/// Stashes a tool's full interrupt signal under its `tool_call_id` for the current step.
pub fn stash_tool_interrupt(
    ctx: &mut ContextContainer,
    tool_call_id: &str,
    signal: AuthorizationSignal,
) {
    let mut existing = ctx
        .get(&PENDING_TOOL_INTERRUPTS_KEY)
        .cloned()
        .unwrap_or_default();
    existing.insert(tool_call_id.to_string(), signal);
    ctx.set_virtual_context(&PENDING_TOOL_INTERRUPTS_KEY, existing);
}

/// Reads the full interrupt signal stashed for `tool_call_id`, if any.
pub fn read_tool_interrupt(
    ctx: &ContextContainer,
    tool_call_id: &str,
) -> Option<AuthorizationSignal> {
    ctx.get(&PENDING_TOOL_INTERRUPTS_KEY)?
        .get(tool_call_id)
        .cloned()
}

/// Reads the stashed signal from the ambient context, when one is active.
pub fn read_ambient_tool_interrupt(tool_call_id: &str) -> Option<AuthorizationSignal> {
    let ctx = adam_context::current_context()?;
    let guard = ctx.lock();
    read_tool_interrupt(&guard, tool_call_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::serialize::serialize_context;
    use adam_context::{scoped, share};
    use adam_definitions::authorization::AuthorizationChallenge;
    use adam_definitions::context::CancelToken;
    use adam_definitions::tool::ToolOutcome;
    use adam_protocol::{ConnectionAuthorizationChallenge, JsonValue};
    use futures::StreamExt;
    use serde_json::json;

    use crate::action_result_helpers::create_runtime_tool_result_from_value;
    use crate::authorization::{
        authorization_pending_as_json_object, is_authorization_pending_model_output,
        is_authorization_signal, model_facing_authorization_output, redact_signal_resume,
        request_authorization,
    };
    use crate::background_tools::create_background_tool_call_batch;
    use crate::execute_tool::{HarnessToolDefinition, ToolExecuteOptions};
    use crate::model_call::NormalizedToolOutcome;
    use crate::tools::wrap_tool_execute;

    fn signal_with_verifier() -> AuthorizationSignal {
        request_authorization(vec![AuthorizationChallenge {
            principal_identity: None,
            attempt_id: Some("attempt-linear".into()),
            candidate_id: None,
            instance_id: Some("connection:linear-account".into()),
            name: "linear".into(),
            challenge: ConnectionAuthorizationChallenge {
                url: Some("https://idp.example/auth".into()),
                ..Default::default()
            },
            hook_url: "https://app.example/cb".into(),
            principal: Some(adam_definitions::connection::ConnectionPrincipal::User {
                id: "user-1".into(),
                issuer: None,
                attributes: None,
            }),
            resume: Some(json!({"verifier": "pkce-secret"})),
        }])
    }

    fn base_def() -> HarnessToolDefinition {
        HarnessToolDefinition::new("t", "", Default::default())
    }

    fn options(tool_call_id: &str) -> ToolExecuteOptions {
        ToolExecuteOptions {
            tool_call_id: tool_call_id.to_string(),
            abort: CancelToken::default(),
            messages: Vec::new(),
        }
    }

    // --- authorizationPendingAsJsonObject ---

    #[test]
    fn projects_connection_names_to_a_plain_json_object_without_oauth_fields() {
        assert_eq!(
            authorization_pending_as_json_object(&["linear".into(), "github".into()]),
            json!({"__eveAuthorizationPending": true, "connections": ["linear", "github"]})
        );
    }

    #[test]
    fn feeds_action_result_coercion_without_double_casts() {
        let signal = signal_with_verifier();
        let result = create_runtime_tool_result_from_value(
            "call_1",
            "linear_submit_issue",
            &model_facing_authorization_output(&signal),
            false,
        );

        assert_eq!(
            result.output,
            json!({"__eveAuthorizationPending": true, "connections": ["linear"]})
        );
    }

    // --- redactSignalResume ---

    #[test]
    fn strips_runtime_only_state_but_keeps_the_model_safe_challenge_fields() {
        let redacted = redact_signal_resume(&signal_with_verifier());
        assert!(is_authorization_signal(
            &crate::authorization::authorization_signal_to_json(&redacted)
        ));
        assert_eq!(
            serde_json::to_value(&redacted.challenges[0]).expect("serializes"),
            json!({
                "attemptId": "attempt-linear",
                "name": "linear",
                "challenge": {"url": "https://idp.example/auth"},
                "hookUrl": "https://app.example/cb",
            })
        );
        assert_eq!(redacted.challenges[0].instance_id, None);
        assert_eq!(redacted.challenges[0].resume, None);
        assert_eq!(redacted.challenges[0].principal, None);
    }

    // --- tool-interrupt stash ---

    #[test]
    fn stores_per_tool_call_id_and_is_never_serialized() {
        let mut ctx = ContextContainer::new();
        let signal = signal_with_verifier();
        stash_tool_interrupt(&mut ctx, "call_1", signal.clone());

        assert_eq!(read_tool_interrupt(&ctx, "call_1"), Some(signal));
        assert_eq!(read_tool_interrupt(&ctx, "other"), None);
        assert_eq!(
            serialize_context(&ctx)
                .expect("serialized")
                .get("eve.pendingToolInterrupts"),
            None
        );

        ctx.clear_virtual_context();
        assert_eq!(read_tool_interrupt(&ctx, "call_1"), None);
    }

    // --- wrapToolExecute ---

    async fn run_wrapped(
        definition: &HarnessToolDefinition,
        tool_call_id: &str,
    ) -> (NormalizedToolOutcome, adam_context::SharedContext) {
        let wrapped =
            wrap_tool_execute(definition, &create_background_tool_call_batch()).expect("wrapped");
        let ctx = share(ContextContainer::new());
        let outcome = scoped(ctx.clone(), wrapped(json!({}), options(tool_call_id)))
            .await
            .expect("executed");
        (outcome, ctx)
    }

    fn value_of(outcome: NormalizedToolOutcome) -> JsonValue {
        match outcome {
            NormalizedToolOutcome::Value(value) => value,
            NormalizedToolOutcome::Stream(_) => panic!("expected a value outcome"),
        }
    }

    #[tokio::test]
    async fn returns_opaque_model_output_and_stashes_the_full_signal_direct() {
        let signal = signal_with_verifier();
        let returned = signal.clone();
        let definition = base_def().with_execute(HarnessToolDefinition::execute_fn(
            move |_input, _options| {
                let returned = returned.clone();
                async move { Ok(ToolOutcome::Authorization(returned)) }
            },
        ));

        let (outcome, ctx) = run_wrapped(&definition, "call_1").await;
        let output = value_of(outcome);

        assert!(is_authorization_pending_model_output(&output));
        assert_eq!(output, model_facing_authorization_output(&signal));
        assert!(output.get("challenges").is_none());
        // The full signal (with resume) stays available to the park detector.
        assert_eq!(read_tool_interrupt(&ctx.lock(), "call_1"), Some(signal));
    }

    #[tokio::test]
    async fn passes_non_interrupt_outputs_through_unchanged() {
        let definition = base_def().with_execute(HarnessToolDefinition::execute_fn(
            |_input, _options| async move { Ok(ToolOutcome::Value(json!({"ok": true}))) },
        ));

        let (outcome, ctx) = run_wrapped(&definition, "call_3").await;

        assert_eq!(value_of(outcome), json!({"ok": true}));
        assert_eq!(read_tool_interrupt(&ctx.lock(), "call_3"), None);
    }

    #[tokio::test]
    async fn preserves_streams_and_normalizes_every_yielded_result() {
        let definition = base_def().with_execute(HarnessToolDefinition::execute_fn(
            |_input, _options| async move {
                Ok(ToolOutcome::Stream(
                    futures::stream::iter(vec![
                        Ok(json!({"phase": "starting"})),
                        Ok(json!({"phase": "complete"})),
                    ])
                    .boxed(),
                ))
            },
        ));

        let (outcome, _ctx) = run_wrapped(&definition, "call_4").await;
        let NormalizedToolOutcome::Stream(stream) = outcome else {
            panic!("expected a stream outcome");
        };
        let values: Vec<JsonValue> = stream.map(|item| item.expect("item")).collect().await;

        assert_eq!(
            values,
            vec![json!({"phase": "starting"}), json!({"phase": "complete"})]
        );
    }

    #[tokio::test]
    async fn stashes_authorization_signals_yielded_from_a_stream() {
        let signal = signal_with_verifier();
        let yielded = crate::authorization::authorization_signal_to_json(&signal);
        let definition = base_def().with_execute(HarnessToolDefinition::execute_fn(
            move |_input, _options| {
                let yielded = yielded.clone();
                async move {
                    Ok(ToolOutcome::Stream(
                        futures::stream::iter(vec![Ok(yielded)]).boxed(),
                    ))
                }
            },
        ));

        let wrapped =
            wrap_tool_execute(&definition, &create_background_tool_call_batch()).expect("wrapped");
        let ctx = share(ContextContainer::new());
        let values = scoped(ctx.clone(), async move {
            let outcome = wrapped(json!({}), options("call_5"))
                .await
                .expect("executed");
            let NormalizedToolOutcome::Stream(stream) = outcome else {
                panic!("expected a stream outcome");
            };
            stream
                .map(|item| item.expect("item"))
                .collect::<Vec<JsonValue>>()
                .await
        })
        .await;

        assert_eq!(values, vec![model_facing_authorization_output(&signal)]);
        assert_eq!(read_tool_interrupt(&ctx.lock(), "call_5"), Some(signal));
    }

    #[test]
    fn returns_none_for_client_side_tools_without_execute() {
        assert!(wrap_tool_execute(&base_def(), &create_background_tool_call_batch()).is_none());
    }
}
