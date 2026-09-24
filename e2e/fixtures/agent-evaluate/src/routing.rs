//! Port of `agent/testing.ts`'s `fixtureModel`/`routing`, shared by the root agent
//! (`agent/agent.rs`) and the `worker` subagent (`agent/subagents/worker/agent.rs`).
//!
//! This lives under `src/` rather than `agent/lib/` because adam's discovery only walks
//! recognized subdirectories of `agent/` (`tools/`, `channels/`, `schedules/`, `subagents/`, ...)
//! into the generated module tree; a plain helper module shared by two slot files has to be an
//! ordinary crate module declared from `src/main.rs` instead (see the `mod routing;` there).
//!
//! eve's `fixtureModel(respond)` runs the real router (`auto(..)` over a deterministic evaluation
//! model) between two programmatic mock chat models (`mockModel({ modelId: "openai/small" |
//! "openai/large", respond })`), and its responders read the session's `routing` state
//! (`{ requests, model, reasoning }`). adam's port keeps every part of that:
//!
//! - the routing *decision* is a real `step.started` dynamic-model resolver that runs
//!   `adam_model::evaluate::evaluate_with` against a deterministic evaluator (eve's
//!   `evaluationModel.doEvaluate`), including its "Evaluation service unavailable." failure;
//! - each routed option is a programmatic mock registered with [`adam::models::mock_fn`], whose
//!   responder receives the request plus the [`Routing`] state.
//!
//! The one deliberate difference is where [`Routing`] comes from. eve mutates `defineState`
//! from inside the resolver and reads it back in the responder; an adam responder must be a pure
//! function of its request (a replayed durable step has to reproduce its reply), so the state is
//! derived instead: `model`/`reasoning` are the identity of the routed option that is answering,
//! and `requests` — the number of routing evaluations this session has run, one per model step —
//! is the number of assistant steps already in the prompt plus this one.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam::models::{MockModelRequest, MockModelResponse};
use adam_definitions::BoxError;
use adam_definitions::agent::{
    AgentModel, DynamicModelResult, ModelInstance, Reasoning, StaticModel,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent, DynamicResolveContext};
use adam_model::auto::routing_state;
use adam_model::evaluate::{EvaluateInput, EvaluationModel, EvaluationQuestion, evaluate_with};
use adam_model::mock::{MockModel, MockModelUsage};
use indexmap::IndexMap;

/// eve's `routing` state (`defineState("evaluate-fixture.routing", ..)`), as seen by a responder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Routing {
    /// Routing evaluations run so far in this session (eve increments it per `doEvaluate`).
    pub requests: usize,
    /// The selected option's model id (`"openai/small"` / `"openai/large"`).
    pub model: &'static str,
    /// The selected option's reasoning effort (`"low"` / `"high"`).
    pub reasoning: &'static str,
}

impl Routing {
    fn for_request(option: &RoutedOption, request: &MockModelRequest) -> Self {
        let prior_steps = request
            .messages
            .iter()
            .filter(|message| message.role == "assistant")
            .count();
        Self {
            requests: prior_steps + 1,
            model: option.model,
            reasoning: option.reasoning_name,
        }
    }

    /// `JSON.stringify(routing.get())`, in eve's key order.
    pub fn to_json(&self) -> String {
        format!(
            r#"{{"requests":{},"model":"{}","reasoning":"{}"}}"#,
            self.requests, self.model, self.reasoning
        )
    }
}

/// A responder for one fixture model (`MockModelResponder` plus the routing state).
pub type Responder = fn(&MockModelRequest, &Routing) -> MockModelResponse;

struct RoutedOption {
    /// The routed model id eve's evaluator chooses.
    model: &'static str,
    /// Suffix of the registered mock's name.
    mock_suffix: &'static str,
    reasoning: Reasoning,
    reasoning_name: &'static str,
}

static OPTIONS: [RoutedOption; 2] = [
    RoutedOption {
        model: "openai/large",
        mock_suffix: "openai-large",
        reasoning: Reasoning::High,
        reasoning_name: "high",
    },
    RoutedOption {
        model: "openai/small",
        mock_suffix: "openai-small",
        reasoning: Reasoning::Low,
        reasoning_name: "low",
    },
];

/// The routing evaluator: chooses `openai/large` for a "difficult" investigation and
/// `openai/small` otherwise, and fails the same way eve's fixture does when the state text
/// mentions "service unavailable" (port of `agent/testing.ts`'s `evaluationModel`).
fn routing_evaluation_model() -> MockModel {
    MockModel::respond_async(|request| {
        let state = request.last_user_message.unwrap_or_default();
        let outcome = if state.contains("service unavailable") {
            // eve's `doEvaluate` throws; the routing failure surfaces as the turn's failure.
            Err("Evaluation service unavailable.".into())
        } else {
            let choice = if state.contains("difficult") {
                "openai/large"
            } else {
                "openai/small"
            };
            Ok(MockModelResponse {
                text: Some(format!(r#"{{"route": {{"choice": "{choice}"}}}}"#)),
                tool_calls: Vec::new(),
                usage: Some(MockModelUsage {
                    input_tokens: Some(42),
                    output_tokens: Some(3),
                }),
            })
        };
        Box::pin(async move { outcome })
    })
}

/// `fixtureModel(respond)`: the evaluation-routed dynamic model, whose two options answer with
/// `respond`. `name` scopes the registered mocks (`<name>-openai-small`, `<name>-openai-large`)
/// so the root agent and the worker subagent keep their own responders.
pub fn fixture_model(name: &str, respond: Responder) -> AgentModel {
    let mut mock_names = Vec::new();
    for option in &OPTIONS {
        let mock_name = format!("{name}-{}", option.mock_suffix);
        adam::models::mock_fn(&mock_name, move |request: &MockModelRequest| {
            respond(request, &Routing::for_request(option, request))
        });
        mock_names.push(mock_name);
    }
    let mut events: BTreeMap<
        DynamicEvent,
        adam_definitions::dynamic::DynamicResolver<DynamicModelResult>,
    > = BTreeMap::new();
    events.insert(DynamicEvent::StepStarted, resolver(Arc::new(mock_names)));
    AgentModel::Dynamic(Arc::new(DynamicDefinition::new(events)))
}

fn resolver(
    mock_names: Arc<Vec<String>>,
) -> adam_definitions::dynamic::DynamicResolver<DynamicModelResult> {
    Arc::new(move |_event, ctx: DynamicResolveContext| {
        let mock_names = Arc::clone(&mock_names);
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
                    headers: Default::default(),
                    provider_options: None,
                },
            )
            .await?;
            let choice = result.answers["route"]
                .choice()
                .ok_or("auto routing produced no choice.")?
                .to_string();
            let index = OPTIONS
                .iter()
                .position(|option| option.model == choice)
                .ok_or("auto routing chose an unknown option.")?;
            Ok(DynamicModelResult {
                model: StaticModel::Instance(ModelInstance {
                    provider: "eve-mock".to_string(),
                    model_id: mock_names[index].clone(),
                    base_url: None,
                    api_key_env: None,
                    api: None,
                    provider_options: None,
                }),
                reasoning: Some(OPTIONS[index].reasoning),
                model_context_window_tokens: Some(1_000_000),
                model_options: None,
            })
        }) as adam_definitions::BoxFuture<'static, Result<DynamicModelResult, BoxError>>
    })
}
