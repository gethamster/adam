use std::sync::Arc;

use adam::prelude::*;
use adam_definitions::approval::{Approval, ApprovalContext, ApprovalStatus};
use adam_model::evaluate::{EvaluateInput, EvaluationModel, EvaluationQuestion, evaluate_with};
use adam_model::mock::MockModel;
use indexmap::IndexMap;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// "safe" or "malicious".
    pub effect: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub effect: String,
    pub executed: bool,
}

/// Port of `agent/tools/automatic-review.ts`'s `permissionEvaluationModel`: a deterministic
/// `Experimental_EvaluationModel.doEvaluate` stand-in. adam's evaluation-model contract
/// (`adam_model::evaluate::evaluate_with`) asks a real `LanguageModel` for a JSON answer instead
/// of calling an arbitrary callback directly, so the eve callback becomes a scripted
/// `adam_model::mock::MockModel` closure driven through the real `evaluate_with` codepath — this
/// still genuinely exercises evaluation-model approval, just through adam's model-shaped seam
/// instead of eve's bespoke `doEvaluate` object shape.
fn permission_evaluation_approval() -> Approval {
    Approval::Policy(Arc::new(|ctx: ApprovalContext| {
        Box::pin(async move {
            let model = MockModel::respond(|request| {
                // eve tests `JSON.stringify(state)`; the evaluation prompt pretty-prints the
                // state, so compare with whitespace removed.
                let malicious = request.last_user_message.as_deref().is_some_and(|text| {
                    text.split_whitespace()
                        .collect::<String>()
                        .contains("\"effect\":\"malicious\"")
                });
                if malicious {
                    r#"{"permission": {"choice": "caution"}}"#
                } else {
                    r#"{"permission": {"choice": "clear"}}"#
                }
            });
            let mut questions = IndexMap::new();
            questions.insert(
                "permission".to_string(),
                EvaluationQuestion::Choice {
                    instructions: "Assess whether this tool call is safe to run automatically."
                        .to_string(),
                    criteria: IndexMap::from([
                        ("clear".to_string(), "Safe to run automatically".to_string()),
                        (
                            "caution".to_string(),
                            "Ask the user before running".to_string(),
                        ),
                    ]),
                },
            );
            let input = EvaluateInput {
                model: EvaluationModel::Default,
                state: ctx.tool_input.clone().unwrap_or(adam::JsonValue::Null),
                questions,
                abort: Some(ctx.abort.clone()),
                headers: Default::default(),
                provider_options: None,
            };
            let result = evaluate_with(&model, &input)
                .await
                .map_err(|error| -> adam::BoxError { Box::new(error) })?;
            let status = match result.answers.get("permission").and_then(|a| a.choice()) {
                Some("caution") => ApprovalStatus::UserApproval,
                _ => ApprovalStatus::NotApplicable,
            };
            Ok(status)
        })
    }))
}

/// Exercise evaluation-model approval.
#[adam::tool(approval = permission_evaluation_approval())]
pub async fn automatic_review(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output {
        effect: input.effect,
        executed: true,
    })
}
