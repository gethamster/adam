//! Port of `agent/testing.ts`'s `fixtureModel`/`routing`, shared by the root agent
//! (`agent/agent.rs`) and the `worker` subagent (`agent/subagents/worker/agent.rs`).
//!
//! This lives under `src/` rather than `agent/lib/` because adam's discovery only walks
//! recognized subdirectories of `agent/` (`tools/`, `channels/`, `schedules/`, `subagents/`, ...)
//! into the generated module tree; a plain helper module shared by two slot files has to be an
//! ordinary crate module declared from `src/main.rs` instead (see the `mod routing;` there).
//!
//! adam has no raw-model `AgentModel` variant — only `AgentModel::Static(StaticModel)` and
//! `AgentModel::Dynamic(resolver -> StaticModel selection)` (`crates/adam-definitions/src/agent.rs`).
//! A dynamic resolver can therefore only ever choose WHICH named entry in the file-scripted mock
//! catalog (`adam::models::mock(name)` / `ADAM_MOCK_SCRIPT`) runs next turn; it cannot hand the
//! runtime a live, request-aware `LanguageModel` closure the way eve's `mockModel(respond)`
//! (a full JS closure with mutable-state access) can. That is a real, confirmed gap: it is why
//! this port cannot reproduce eve's chat replies that embed the *live* routing state
//! (`JSON.stringify(routing.get())`, with a request counter that increments per turn) — those
//! replies would have to be baked into the static mock.json ahead of time, which cannot express a
//! live counter. See the fixture's final report for exactly which evals that limits
//! (`routing.eval.rs`, `parallel-children.eval.rs`, `judge.eval.rs` are `t.skip`-ped over this).
//!
//! What IS fully portable, and is wired for real here, is the routing *decision* itself: a
//! scripted evaluation-model (`adam_model::evaluate::evaluate_with` against a deterministic
//! `adam_model::mock::MockModel` closure standing in for eve's `evaluationModel.doEvaluate`)
//! chooses between the two mock chat models on every turn, including surfacing the same
//! "Evaluation service unavailable." failure eve's fixture throws (`failure.eval.rs`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::agent::{
    AgentModel, DynamicModelResult, ModelInstance, Reasoning, StaticModel,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolveContext};
use adam_model::auto::routing_state;
use adam_model::evaluate::{EvaluateInput, EvaluationModel, EvaluationQuestion, evaluate_with};
use adam_model::mock::{MockModel, MockModelResponse, MockModelUsage};
use indexmap::IndexMap;

/// The routing evaluator: chooses `openai/large` for a "difficult" investigation and
/// `openai/small` otherwise, and fails the same way eve's fixture does when the state text
/// mentions "service unavailable" (port of `agent/testing.ts`'s `evaluationModel`).
fn routing_evaluation_model() -> MockModel {
    MockModel::respond(|request| {
        let state = request.last_user_message.unwrap_or_default();
        if state.contains("service unavailable") {
            return MockModelResponse::from("Evaluation service unavailable.");
        }
        let choice = if state.contains("difficult") {
            "openai/large"
        } else {
            "openai/small"
        };
        MockModelResponse {
            text: Some(format!(r#"{{"route": {{"choice": "{choice}"}}}}"#)),
            tool_calls: Vec::new(),
            usage: Some(MockModelUsage {
                input_tokens: Some(42),
                output_tokens: Some(3),
            }),
        }
    })
}

/// Builds the dynamic, evaluation-model-routed chat model both agents use.
pub fn dynamic_model() -> AgentModel {
    let mut events: BTreeMap<
        DynamicEvent,
        adam_definitions::dynamic::DynamicResolver<DynamicModelResult>,
    > = BTreeMap::new();
    events.insert(DynamicEvent::StepStarted, resolver());
    AgentModel::Dynamic(Arc::new(DynamicDefinition::new(events)))
}

fn resolver() -> adam_definitions::dynamic::DynamicResolver<DynamicModelResult> {
    Arc::new(move |_event, ctx: DynamicResolveContext| {
        Box::pin(async move {
            let state = routing_state(&ctx)?;
            let mut questions = IndexMap::new();
            questions.insert(
                "route".to_string(),
                EvaluationQuestion::Choice {
                    instructions:
                        "Select the model best suited to the user's task using the option descriptions."
                            .to_string(),
                    criteria: IndexMap::from([
                        ("openai/large".to_string(), "Difficult investigations".to_string()),
                        ("openai/small".to_string(), "Routine requests".to_string()),
                    ]),
                },
            );
            let model = routing_evaluation_model();
            let result = evaluate_with(
                &model,
                &EvaluateInput {
                    model: EvaluationModel::Default,
                    state,
                    questions,
                    abort: ctx.abort.clone(),
                },
            )
            .await?;
            let choice = result.answers["route"]
                .choice()
                .ok_or("auto routing produced no choice.")?
                .to_string();
            let (mock_name, reasoning) = if choice == "openai/large" {
                ("openai-large", Reasoning::High)
            } else {
                ("openai-small", Reasoning::Low)
            };
            Ok(DynamicModelResult {
                model: StaticModel::Instance(ModelInstance {
                    provider: "eve-mock".to_string(),
                    model_id: mock_name.to_string(),
                    base_url: None,
                    api_key_env: None,
                    api: None,
                    provider_options: None,
                }),
                reasoning: Some(reasoning),
                model_context_window_tokens: Some(1_000_000),
                model_options: None,
            })
        }) as adam_definitions::BoxFuture<'static, Result<DynamicModelResult, BoxError>>
    })
}
