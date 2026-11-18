//! Port of eve's `tools/approval/policies.test.ts` ("dynamic tool approval helpers").
//!
//! eve mocks `#ai/evaluate.js`; here the evaluation runs against a [`MockModel`] passed as the
//! explicit evaluation model, and the assertions read the request the mock recorded.
//!
//! eve-only: "requires approval without evaluating lossy input %#". eve's `autoApproval` catches
//! `parseJsonValue` throwing on a `Date`/`Map`/`Set`/`NaN` `toolInput` and returns
//! `"user-approval"` without evaluating it; adam's `ApprovalContext::tool_input` is a
//! `serde_json::Value`, whose `Number` variant rejects non-finite floats and which has no
//! `Date`/`Map`/`Set` variant at all, so that input can never be constructed here.
//!
//! Also note: eve's `readDurableDynamicCallback` replay descriptor has no adam equivalent (adam
//! policies are plain closures), so the replay cases below assert only the replayed decision.

use std::collections::HashSet;
use std::sync::Arc;

use adam_definitions::approval::{Approval, ApprovalContext, ApprovalStatus};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture};
use adam_model::approval::{
    AutoApprovalOptions, DEFAULT_AUTO_INSTRUCTIONS, always, auto, never, once,
};
use adam_model::evaluate::EvaluationModel;
use adam_model::mock::MockModel;
use adam_protocol::{SessionAuth, SessionTurn};
use serde_json::{Value, json};

struct TestSession(SessionInfo);

impl SessionContext for TestSession {
    fn session(&self) -> &SessionInfo {
        &self.0
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err("no sandbox".into()) })
    }
    fn get_skill(&self, _identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err("no skills".into())
    }
}

fn approval_context(tool_input: Value) -> ApprovalContext {
    ApprovalContext {
        evaluation: None,
        session: Arc::new(TestSession(SessionInfo {
            id: "session-1".into(),
            auth: SessionAuth::default(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
            parent: None,
        })),
        abort: CancelToken::new(),
        approved_tools: HashSet::new(),
        call_id: "call-1".into(),
        tool_input: Some(tool_input),
        tool_name: "deploy".into(),
    }
}

fn default_context() -> ApprovalContext {
    approval_context(json!({ "environment": "production" }))
}

fn choice_model(choice: &str) -> MockModel {
    MockModel::text(format!(r#"{{"permission": {{"choice": "{choice}"}}}}"#))
}

async fn run(approval: &Approval, context: ApprovalContext) -> Result<ApprovalStatus, BoxError> {
    (approval.request_policy())(context).await
}

fn with_model(model: &MockModel) -> AutoApprovalOptions {
    AutoApprovalOptions {
        model: Some(EvaluationModel::Model(Arc::new(model.clone()))),
        ..Default::default()
    }
}

#[tokio::test]
async fn gives_always_a_stable_replay_descriptor() {
    assert_eq!(
        run(&always(), default_context()).await.unwrap(),
        ApprovalStatus::UserApproval
    );
}

#[tokio::test]
async fn gives_never_a_stable_replay_descriptor() {
    assert_eq!(
        run(&never(), default_context()).await.unwrap(),
        ApprovalStatus::NotApplicable
    );
}

async fn maps_choice(choice: &str, expected: ApprovalStatus) {
    let model = choice_model(choice);
    let status = run(&auto(with_model(&model)), default_context())
        .await
        .unwrap();
    assert_eq!(status, expected);
    let calls = model.calls();
    assert_eq!(calls.len(), 1, "one evaluation, no retries (maxRetries: 0)");
    let prompt = calls[0].last_user_message.clone().unwrap();
    assert!(prompt.contains(r#""tool": "deploy""#), "{prompt}");
    assert!(
        prompt.contains(r#""environment": "production""#),
        "{prompt}"
    );
    assert!(prompt.contains(DEFAULT_AUTO_INSTRUCTIONS), "{prompt}");
}

#[tokio::test]
async fn maps_the_automatic_reviews_clear_decision_to_approved() {
    maps_choice("clear", ApprovalStatus::Approved { reason: None }).await;
}

#[tokio::test]
async fn maps_the_automatic_reviews_caution_decision_to_user_approval() {
    maps_choice("caution", ApprovalStatus::UserApproval).await;
}

#[tokio::test]
async fn allows_classifier_instructions_and_outcome_descriptions_to_be_overridden() {
    let model = choice_model("clear");
    let approval = auto(AutoApprovalOptions {
        instructions: Some("Classify this action for my application.".into()),
        clear: Some("The action is within policy.".into()),
        caution: Some("The action needs review.".into()),
        ..with_model(&model)
    });
    run(&approval, default_context()).await.unwrap();
    let prompt = model.calls()[0].last_user_message.clone().unwrap();
    assert!(prompt.contains("- permission (choice): Classify this action for my application."));
    assert!(prompt.contains("  - clear: The action is within policy."));
    assert!(prompt.contains("  - caution: The action needs review."));
    assert!(!prompt.contains(DEFAULT_AUTO_INSTRUCTIONS));
}

#[tokio::test]
async fn accepts_another_evaluation_model() {
    let model = choice_model("clear").with_model_id("custom");
    let status = run(&auto(with_model(&model)), default_context())
        .await
        .unwrap();
    assert_eq!(status, ApprovalStatus::Approved { reason: None });
    assert_eq!(model.calls().len(), 1);
}

#[tokio::test]
async fn requires_approval_without_evaluating_oversized_input() {
    let model = choice_model("clear");
    let context = approval_context(json!({ "value": "x".repeat(64 * 1024) }));
    let status = run(&auto(with_model(&model)), context).await.unwrap();
    assert_eq!(status, ApprovalStatus::UserApproval);
    assert!(model.calls().is_empty());
}

#[tokio::test]
async fn fails_closed_when_the_automatic_review_is_unavailable() {
    let model = MockModel::respond_async(|_| Box::pin(async { Err("unavailable".into()) }));
    let status = run(&auto(with_model(&model)), default_context())
        .await
        .unwrap();
    assert_eq!(status, ApprovalStatus::UserApproval);
}

#[tokio::test]
async fn propagates_cancellation_instead_of_requesting_approval() {
    let model = MockModel::respond_async(|_| Box::pin(async { Err("cancelled".into()) }));
    let context = default_context();
    context.abort.cancel();
    let result = run(&auto(with_model(&model)), context).await;
    assert!(result.is_err(), "{result:?}");
}

#[tokio::test]
async fn once_requires_runtime_evaluation_even_with_a_legacy_name_grant() {
    let approval = once();
    let mut context = default_context();
    context.tool_name = "guarded".into();
    assert_eq!(
        run(&approval, context).await.unwrap(),
        ApprovalStatus::UserApproval
    );
    let mut context = default_context();
    context.tool_name = "guarded".into();
    context.approved_tools = HashSet::from(["guarded".to_string()]);
    assert_eq!(
        run(&approval, context).await.unwrap(),
        ApprovalStatus::UserApproval
    );
}
