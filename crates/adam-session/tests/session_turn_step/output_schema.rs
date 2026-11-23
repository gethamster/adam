//! Structured output belongs to the accepted turn input, independently of session mode.
use super::*;

async fn configured_bundle(schema: JsonObject) -> CompiledBundle {
    let base = bundle().await;
    let root = &base.node;
    let turn_agent = adam_runtime::bootstrap::RuntimeTurnAgent {
        output_schema: Some(schema),
        ..root.turn_agent()
    };
    let node = Arc::new(adam_runtime::graph::ResolvedRuntimeAgentNode {
        approval: None,
        session_usage_limit: root.session_usage_limit.clone(),
        agent: root.agent.clone(),
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(turn_agent),
    });
    let mut graph = base.graph.clone();
    graph.root = node.clone();
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph,
            module_map: base.module_map.clone(),
            node_id: base.node_id.clone(),
            node,
        },
    )
}

fn schema(title: &str) -> JsonObject {
    json!({"type":"object","title":title})
        .as_object()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn structured_output_is_requested_per_turn_in_both_native_modes() {
    for mode in [RunMode::Task, RunMode::Conversation] {
        for requested in [None, Some(schema("requested"))] {
            let observed = Arc::new(Mutex::new(None));
            let seen = observed.clone();
            let mut step = Step::new(
                serialized_context(mode).await,
                durable_state(&stub_session()),
                script(move |session, _| {
                    *seen.lock() = Some(session.output_schema.clone());
                    Ok(StepResult::new(
                        StepNext::Done(StepDone::output("answer")),
                        session,
                    ))
                }),
            );
            step.bundle_override = Some(configured_bundle(schema("agent-default")).await);
            step.input = Some(deliver(
                json!({"payloads":[{"message":"answer", "outputSchema":requested}]}),
            ));
            turn_step(step).await.expect("native turn step");
            assert_eq!(
                observed.lock().clone().unwrap(),
                requested,
                "{mode:?} must use only the explicit turn request"
            );
        }
    }
}

#[tokio::test]
async fn a_native_continuation_keeps_the_already_requested_turn_schema() {
    let requested = schema("requested");
    for mode in [RunMode::Task, RunMode::Conversation] {
        let bundle = configured_bundle(schema("agent-default")).await;
        let mut first = Step::new(
            serialized_context(mode).await,
            durable_state(&stub_session()),
            script(|session, _| Ok(StepResult::new(StepNext::Continue, session))),
        );
        first.bundle_override = Some(bundle.clone());
        first.input = Some(deliver(
            json!({"payloads":[{"message":"answer", "outputSchema":requested}]}),
        ));
        let first = turn_step(first).await.expect("first native step");
        let observed = Arc::new(Mutex::new(None));
        let seen = observed.clone();
        let mut next = Step::new(
            first.fields.serialized_context,
            first.fields.session_state,
            script(move |session, input| {
                *seen.lock() = Some((input.is_none(), session.output_schema.clone()));
                Ok(StepResult::new(
                    StepNext::Done(StepDone::output("answer")),
                    session,
                ))
            }),
        );
        next.bundle_override = Some(bundle);
        turn_step(next).await.expect("native continuation");
        assert_eq!(
            observed.lock().clone(),
            Some((true, Some(requested.clone())))
        );
    }
}
