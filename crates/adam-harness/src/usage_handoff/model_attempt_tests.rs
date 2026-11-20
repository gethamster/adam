//! Native capture units; actual Workflow/Session producers are qualified separately.
use super::*;
use crate::attempt_usage::{AttemptUsageOwner, AttemptUsagePurpose};
use adam_model::{LanguageModel, ModelRequest, ModelStream, ModelUsage};
use std::sync::atomic::{AtomicUsize, Ordering};

fn owner(step_index: u64) -> AttemptUsageOwner {
    AttemptUsageOwner {
        session_id: "session".into(),
        turn_id: "turn".into(),
        step_index,
        attempt_index: 0,
        purpose: AttemptUsagePurpose::Model,
    }
}

fn paid(observation: &AttemptUsage) {
    observation.observe(
        &ModelUsage {
            input_tokens: 10,
            output_tokens: 2,
            ..Default::default()
        },
        Some(
            serde_json::json!({"gateway":{"cost":0.125}})
                .as_object()
                .unwrap(),
        ),
    );
}

#[tokio::test]
async fn a_paid_finish_does_not_accept_a_model_lifecycle_completion() {
    let capture = UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![]).unwrap();
    capture
        .scope(async {
            let observation = AttemptUsage::reserve(owner(0)).unwrap();
            observation.mark_public_start();
            observation.mark_provider_admitted();
            paid(&observation);
            assert!(observation.take_for_call().is_some());
            let snapshot = capture.snapshot();
            assert_eq!(snapshot.observations[0].delta.input_tokens, Some(10));
            assert_eq!(snapshot.observations[0].delta.cost_usd, Some(0.125));
            assert_eq!(snapshot.models[0].outcome, ModelAttemptOutcome::Abandoned);
            observation.mark_model_terminal(ModelAttemptOutcome::Completed);
            assert_eq!(
                capture.snapshot().models,
                snapshot.models,
                "a late callback cannot change the sealed fact"
            );
        })
        .await;
}

#[tokio::test]
async fn accepted_earlier_models_remain_completed_when_a_later_model_is_cut() {
    let capture = UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![]).unwrap();
    capture
        .scope(async {
            let completed = AttemptUsage::reserve(owner(0)).unwrap();
            completed.mark_public_start();
            completed.mark_provider_admitted();
            completed.mark_model_terminal(ModelAttemptOutcome::Completed);
            let cut = AttemptUsage::reserve(owner(1)).unwrap();
            cut.mark_public_start();
            cut.mark_provider_admitted();
            paid(&cut);
            let only_prepared = AttemptUsage::reserve(owner(2)).unwrap();
            only_prepared.mark_public_start();
            let no_public_start = AttemptUsage::reserve(owner(3)).unwrap();
            no_public_start.mark_provider_admitted();
            let snapshot = capture.snapshot();
            assert_eq!(snapshot.reserved, 4);
            assert_eq!(snapshot.models.len(), 2);
            assert_eq!(snapshot.models[0].outcome, ModelAttemptOutcome::Completed);
            assert_eq!(snapshot.models[1].outcome, ModelAttemptOutcome::Abandoned);
            assert_ne!(snapshot.models[0].attempt_id, snapshot.models[1].attempt_id);
            assert_eq!(
                snapshot.observations.len(),
                1,
                "missing spend is not zero spend"
            );
        })
        .await;
}

#[tokio::test]
async fn native_identity_and_projection_survive_a_new_capture_without_observer_authority() {
    let first = model_attempt_id("session", "step:a", 1, "turn", 0, 0);
    assert_ne!(
        first,
        model_attempt_id("session", "step:a", 2, "turn", 0, 0)
    );
    assert_ne!(
        first,
        model_attempt_id("session", "step:a:1", 1, "turn", 0, 0)
    );
    let fact = ModelAttemptFact {
        ordinal: 0,
        attempt_id: first.clone(),
        turn_id: "turn".into(),
        step_index: 0,
        attempt_index: 0,
        outcome: ModelAttemptOutcome::Abandoned,
    };
    let capture =
        UsageHandoffCapture::for_step("session", "step:a", 2, vec![fact], vec![]).unwrap();
    capture
        .scope(async {
            assert_eq!(prior_model_attempts().len(), 1);
            record_model_projection("foreign");
            assert_eq!(prior_model_attempts().len(), 1);
            record_model_projection(&first);
            assert!(prior_model_attempts().is_empty());
            assert_eq!(capture.snapshot().projected_models, vec![first]);
        })
        .await;
    assert!(current_model_attempt_id("session", "turn", 0, 0).is_none());
}

struct CountModel(Arc<AtomicUsize>);
impl LanguageModel for CountModel {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "admission"
    }
    fn stream(
        &self,
        _request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(Box::pin(futures::stream::empty()) as ModelStream) })
    }
}

#[tokio::test]
async fn abort_before_the_polled_provider_branch_does_not_mark_native_admission() {
    use crate::model_call::{ModelCallSettings, run_model_step};
    use futures::StreamExt;
    for aborted in [true, false] {
        let calls = Arc::new(AtomicUsize::new(0));
        let capture =
            UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![]).unwrap();
        capture
            .scope(async {
                let observation = AttemptUsage::reserve(owner(0)).unwrap();
                observation.mark_public_start();
                let abort = adam_definitions::context::CancelToken::new();
                if aborted {
                    abort.cancel();
                }
                let settings = ModelCallSettings {
                    model: Arc::new(CountModel(calls.clone())),
                    usage_observation: Some(observation),
                    inline_completion_journal: None,
                    instructions: vec![],
                    tools: Default::default(),
                    approval_resume_tools: Default::default(),
                    approval_resume_contexts: Default::default(),
                    headers: Default::default(),
                    reasoning: None,
                    provider_options: None,
                    max_output_tokens: None,
                    abort,
                    approvals_enabled: false,
                };
                let (stream, outcome) = run_model_step(settings, vec![]).into_parts();
                let _: Vec<_> = stream.collect().await;
                assert!(outcome.wait().await.is_err());
                assert_eq!(calls.load(Ordering::SeqCst), usize::from(!aborted));
                assert_eq!(capture.snapshot().models.len(), usize::from(!aborted));
            })
            .await;
    }
}

#[tokio::test]
async fn native_start_claim_crosses_the_pump_task_without_granting_admission() {
    let capture = UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![]).unwrap();
    capture
        .scope(async {
            let claims = current_native_model_start_claims().unwrap();
            let _observation = AttemptUsage::reserve(owner(0)).unwrap();
            let id = current_model_attempt_id("session", "turn", 0, 0).unwrap();
            let pump_id = id.clone();
            let pump = claims.clone();
            assert_eq!(
                tokio::spawn(async move {
                    assert!(current_native_model_start_claims().is_none());
                    pump.claim(&pump_id)
                })
                .await
                .unwrap(),
                Some(true)
            );
            assert_eq!(claim_native_model_start(&id), Some(false));
            assert_eq!(claims.claim("foreign"), None);
            assert!(
                capture.snapshot().models.is_empty(),
                "a start claim cannot mint a native model fact"
            );
        })
        .await;
    UsageHandoffCapture::new("legacy")
        .unwrap()
        .scope(async {
            assert!(current_native_model_start_claims().is_none());
        })
        .await;
}
