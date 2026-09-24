//! Approval policies (`tools/approval/policies.ts`): `always`, `never`, `once` and the
//! model-evaluated `auto`.

use std::sync::Arc;
use std::time::Duration;

use adam_definitions::approval::{Approval, ApprovalContext, ApprovalStatus};
use adam_definitions::context::CancelToken;
use indexmap::IndexMap;
use serde_json::json;

use crate::evaluate::{EvaluateInput, EvaluationModel, EvaluationQuestion, evaluate};

const MAX_ACTION_BYTES: usize = 64 * 1024;
const AUTO_APPROVAL_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_AUTO_INSTRUCTIONS: &str = "Review the exact tool action for dangerous effects. Return caution when it could cause meaningful harm, including destructive data loss, credential exposure, financial transactions, deployments or public changes, external communication, privilege or system changes, or concealed execution. Return clear for routine, low-impact actions. Judge the action's actual effects from its name and input. If important effects are unclear, return caution.";
pub const DEFAULT_CLEAR_DESCRIPTION: &str = "The action is routine and low impact.";
pub const DEFAULT_CAUTION_DESCRIPTION: &str =
    "The action is dangerous or its important effects are unclear.";

/// Options for [`auto`].
#[derive(Clone, Debug, Default)]
pub struct AutoApprovalOptions {
    /// Evaluation model; defaults to the session's effective model.
    pub model: Option<EvaluationModel>,
    /// Instructions used to classify the exact tool call.
    pub instructions: Option<String>,
    pub clear: Option<String>,
    pub caution: Option<String>,
}

async fn auto_approval(
    evaluation_model: EvaluationModel,
    options: Arc<AutoApprovalOptions>,
    context: ApprovalContext,
) -> Result<ApprovalStatus, adam_definitions::BoxError> {
    let input = context
        .tool_input
        .clone()
        .unwrap_or(serde_json::Value::Null);
    let serialized = serde_json::to_vec(&input).unwrap_or_default();
    if serialized.len() > MAX_ACTION_BYTES {
        return Ok(ApprovalStatus::UserApproval);
    }
    let mut questions = IndexMap::new();
    questions.insert(
        "permission".to_string(),
        EvaluationQuestion::Choice {
            instructions: options
                .instructions
                .clone()
                .unwrap_or_else(|| DEFAULT_AUTO_INSTRUCTIONS.to_string()),
            criteria: IndexMap::from([
                (
                    "clear".to_string(),
                    options
                        .clear
                        .clone()
                        .unwrap_or_else(|| DEFAULT_CLEAR_DESCRIPTION.to_string()),
                ),
                (
                    "caution".to_string(),
                    options
                        .caution
                        .clone()
                        .unwrap_or_else(|| DEFAULT_CAUTION_DESCRIPTION.to_string()),
                ),
            ]),
        },
    );
    let abort = CancelToken::any([context.abort.clone()]);
    let evaluation = evaluate(EvaluateInput {
        model: evaluation_model,
        state: json!({ "action": { "input": input, "tool": context.tool_name } }),
        questions,
        abort: Some(abort),
        headers: Default::default(),
        provider_options: None,
    });
    let result = tokio::select! {
        result = evaluation => result,
        _ = tokio::time::sleep(AUTO_APPROVAL_TIMEOUT) => return Ok(ApprovalStatus::UserApproval),
    };
    match result {
        Ok(result) if result.answers["permission"].choice() == Some("clear") => {
            Ok(ApprovalStatus::Approved { reason: None })
        }
        Ok(_) => Ok(ApprovalStatus::UserApproval),
        // eve's `context.abortSignal.throwIfAborted()`: a cancelled turn propagates the
        // cancellation instead of asking the user to approve.
        Err(error) if context.abort.is_cancelled() => Err(error.into()),
        Err(_) => Ok(ApprovalStatus::UserApproval),
    }
}

/// An approval policy that asks an evaluation model whether the exact tool call presents
/// concrete danger. Unavailable or invalid evaluations require user approval.
pub fn auto(options: AutoApprovalOptions) -> Approval {
    let evaluation_model = options.model.clone().unwrap_or(EvaluationModel::Default);
    let options = Arc::new(options);
    Approval::Policy(Arc::new(move |context| {
        let evaluation_model = evaluation_model.clone();
        let options = Arc::clone(&options);
        Box::pin(async move { auto_approval(evaluation_model, options, context).await })
    }))
}

/// Always require user approval.
pub fn always() -> Approval {
    Approval::always()
}

/// Never require user approval.
pub fn never() -> Approval {
    Approval::never()
}

/// Require approval until the user approves this tool once in the current session.
pub fn once() -> Approval {
    Approval::once()
}
