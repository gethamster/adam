//! Snippets for `docs/guides/evaluate.md`.
//!
//! Testing an agent end-to-end (assertions, targets, judges) lives in `adam-evals` and is
//! documented starting at [`docs/evals/overview.md`](../evals/overview.md); this page and this
//! file are about the runtime primitives an agent calls on itself while it answers a real
//! request: routing to a model with `adam_model::auto::auto`, and asking a typed question with
//! `adam_model::evaluate::evaluate`. `t.judge` (see [Judge](../evals/judge.md)) is built on this
//! same `evaluate` function.

use adam_model::auto::{AutoConfig, AutoOption, auto};
use adam_model::evaluate::{EvaluateInput, EvaluateResult, EvaluationModel, EvaluationQuestion};
use indexmap::IndexMap;

/// `agent/agent.rs`: routes each turn to the model suited to its difficulty, evaluated with the
/// default evaluator (`typesafe-ai/jev`). Mirrors eve's `auto({ options })` over Gateway models.
pub mod auto_model_selection {
    use super::*;

    adam::agent! {
        description: "Routes each turn to the model suited to its difficulty.",
        model: auto(AutoConfig::new(IndexMap::from([
            (
                "openai/gpt-5.6-sol".to_string(),
                AutoOption::from("Difficult reasoning and engineering tasks"),
            ),
            (
                "openai/gpt-5.6-luna".to_string(),
                AutoOption::from("Routine tasks where fast completion matters"),
            ),
        ])))
        .expect("valid auto options"),
    }
}

/// Asking a typed question inside a tool (eve's `classify-request.ts`): choose the team best
/// suited to a customer request. `evaluate` works outside a session too — it performs its own
/// evaluation and does not require `ctx`.
pub async fn classify_request(request: &str) -> Result<String, adam_model::error::ModelError> {
    let mut questions = IndexMap::new();
    questions.insert(
        "team".to_string(),
        EvaluationQuestion::Choice {
            instructions: "Select the team best suited to handle the request.".to_string(),
            criteria: IndexMap::from([
                (
                    "billing".to_string(),
                    "Invoices, payments, and refunds".to_string(),
                ),
                (
                    "support".to_string(),
                    "Product questions and troubleshooting".to_string(),
                ),
            ]),
        },
    );
    let EvaluateResult { answers, .. } = adam_model::evaluate::evaluate(EvaluateInput {
        model: EvaluationModel::Default,
        state: serde_json::json!({ "request": request }),
        questions,
        abort: None,
        headers: Default::default(),
        provider_options: None,
    })
    .await?;
    Ok(answers["team"].choice().unwrap_or_default().to_string())
}

/// `#[adam::tool(approval = ...)]` with a model-evaluated approval policy: an evaluation model
/// reviews the exact tool name and input for dangerous effects before it runs. A caution, failed
/// review, or timeout falls back to human approval. Unlike the string form
/// `approval = "auto"` (which uses the session's effective model), this passes an explicit
/// evaluator and custom instructions.
pub mod deploy_tool {
    use adam::prelude::*;
    use adam_model::approval::AutoApprovalOptions;
    use adam_model::evaluate::EvaluationModel;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub environment: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub deployed_to: String,
    }

    fn deploy_approval() -> Approval {
        adam::approval::auto(AutoApprovalOptions {
            model: Some(EvaluationModel::Id("typesafe-ai/jev".to_string())),
            ..Default::default()
        })
    }

    /// Deploy an application.
    #[adam::tool(approval = deploy_approval())]
    pub async fn deploy(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
        Ok(Output {
            deployed_to: input.environment,
        })
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn auto_model_selection_builds_a_dynamic_agent_model() {
        let Export::Agent(agent) = super::auto_model_selection::__adam_default() else {
            panic!("expected an agent export");
        };
        assert!(matches!(agent.model, adam::AgentModel::Dynamic(_)));
    }

    #[test]
    fn deploy_tool_requires_an_evaluated_approval() {
        let Export::Tool(tool) = super::deploy_tool::__adam_default() else {
            panic!("expected a tool export");
        };
        assert!(tool.requires_approval());
    }
}
