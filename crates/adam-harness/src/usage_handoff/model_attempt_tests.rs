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

#[tokio::test]
async fn failed_projection_requires_actual_start_admission_and_terminal_without_sealing_paid_usage()
{
    for public_started in [false, true] {
        for admitted in [false, true] {
            let capture =
                UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![]).unwrap();
            capture
                .scope(async {
                    let observation = AttemptUsage::reserve(owner(0)).unwrap();
                    let id = current_model_attempt_id("session", "turn", 0, 0).unwrap();
                    paid(&observation);
                    assert!(
                        failed_native_model_attempt(&id).is_none(),
                        "a key and paid Finish are not a failed lifecycle"
                    );
                    if public_started {
                        observation.mark_public_start();
                    }
                    if admitted {
                        observation.mark_provider_admitted();
                    }
                    assert!(failed_native_model_attempt(&id).is_none());
                    observation.mark_model_terminal(ModelAttemptOutcome::Failed);
                    assert_eq!(
                        failed_native_model_attempt(&id).is_some(),
                        public_started && admitted
                    );
                    assert_eq!(
                        failed_native_model_attempt(&id).is_some(),
                        public_started && admitted
                    );
                    assert!(failed_native_model_attempt("foreign").is_none());
                    // Querying must not consume the paid call receipt, seal the capture, or admit work.
                    assert!(observation.take_for_call().is_some());
                    let _later = AttemptUsage::reserve(owner(1)).unwrap();
                    let snapshot = capture.snapshot();
                    assert_eq!(snapshot.reserved, 2);
                    assert_eq!(
                        snapshot.models.len(),
                        usize::from(public_started && admitted)
                    );
                    assert_eq!(snapshot.observations[0].delta.cost_usd, Some(0.125));
                    assert_eq!(snapshot.observations[0].delta.input_tokens, Some(10));
                })
                .await;
        }
    }
}

#[tokio::test]
async fn native_terminal_guard_crosses_the_pump_without_consuming_other_observers_or_paid_facts() {
    for outcome in [
        ModelAttemptOutcome::Failed,
        ModelAttemptOutcome::Completed,
        ModelAttemptOutcome::Abandoned,
    ] {
        let capture =
            UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![]).unwrap();
        capture
            .scope(async {
                let observation = AttemptUsage::reserve(owner(0)).unwrap();
                let id = current_model_attempt_id("session", "turn", 0, 0).unwrap();
                let claims = current_native_model_start_claims().unwrap();
                assert_eq!(claims.allows_terminal(&id, outcome), Some(false));
                observation.mark_public_start();
                observation.mark_provider_admitted();
                // Accepted public StepCompleted precedes marking Completed in the harness. Only
                // that wrapper may use the still-open completion guard; it does not mint a fact.
                assert_eq!(
                    claims.allows_terminal(&id, ModelAttemptOutcome::Completed),
                    Some(true)
                );
                assert!(failed_native_model_attempt(&id).is_none());
                observation.mark_model_terminal(outcome);
                let pump_id = id.clone();
                assert_eq!(
                    tokio::spawn(async move {
                        assert!(current_native_model_start_claims().is_none());
                        assert_eq!(claims.allows_terminal("unknown", outcome), None);
                        claims.allows_terminal(&pump_id, outcome)
                    })
                    .await
                    .unwrap(),
                    Some(true)
                );
                for terminal in [
                    ModelAttemptOutcome::Failed,
                    ModelAttemptOutcome::Completed,
                    ModelAttemptOutcome::Abandoned,
                ] {
                    assert_eq!(
                        native_model_terminal_projection_allowed(&id, terminal),
                        Some(terminal == outcome)
                    );
                    assert_eq!(
                        native_model_terminal_projection_allowed(&id, terminal),
                        Some(terminal == outcome)
                    );
                }
                record_model_projection(&id);
                let snapshot = capture.snapshot();
                assert_eq!(snapshot.models[0].outcome, outcome);
                assert_eq!(snapshot.projected_models, vec![id]);
            })
            .await;
    }
}

#[tokio::test]
async fn completed_or_unadmitted_models_cannot_be_relabelled_failed_and_legacy_has_no_native_claim()
{
    let capture = UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![]).unwrap();
    capture
        .scope(async {
            let completed = AttemptUsage::reserve(owner(0)).unwrap();
            let id = current_model_attempt_id("session", "turn", 0, 0).unwrap();
            completed.mark_public_start();
            completed.mark_provider_admitted();
            completed.mark_model_terminal(ModelAttemptOutcome::Completed);
            completed.mark_model_terminal(ModelAttemptOutcome::Failed);
            assert!(failed_native_model_attempt(&id).is_none());
            assert_eq!(
                native_model_terminal_projection_allowed(&id, ModelAttemptOutcome::Failed),
                Some(false)
            );
            assert_eq!(
                native_model_terminal_projection_allowed(&id, ModelAttemptOutcome::Completed),
                Some(true)
            );
            let unadmitted = AttemptUsage::reserve(owner(1)).unwrap();
            let id = current_model_attempt_id("session", "turn", 1, 0).unwrap();
            unadmitted.mark_public_start();
            unadmitted.mark_model_terminal(ModelAttemptOutcome::Failed);
            assert!(failed_native_model_attempt(&id).is_none());
            assert_eq!(
                native_model_terminal_projection_allowed(&id, ModelAttemptOutcome::Failed),
                Some(false)
            );
        })
        .await;
    UsageHandoffCapture::new("session")
        .unwrap()
        .scope(async {
            assert!(failed_native_model_attempt("legacy").is_none());
            assert_eq!(
                native_model_terminal_projection_allowed("legacy", ModelAttemptOutcome::Failed),
                None
            );
            assert!(current_native_model_start_claims().is_none());
        })
        .await;
}

struct AdmissionSink {
    calls: Arc<AtomicUsize>,
    starts: AtomicUsize,
    reject: bool,
}
impl SessionDeliveryDecisionSink for AdmissionSink {
    fn record(
        &self,
        _input: &crate::types::StepInput,
        _decision: SessionDeliveryDecision,
    ) -> HarnessResult<()> {
        Err(HarnessError::message(
            "unexpected delivery decision in model admission fixture",
        ))
    }
    fn begin_model_attempt<'a>(
        &'a self,
        observation: &'a AttemptUsage,
    ) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
        Box::pin(async move {
            assert!(
                CURRENT.try_with(|_| ()).is_err(),
                "the provider pump has no ambient capture"
            );
            assert_eq!(
                self.calls.load(Ordering::SeqCst),
                0,
                "publication precedes provider effect"
            );
            let source = observation.native_model_start_source().unwrap();
            assert_eq!(source.ordinal, 0);
            assert_eq!(source.model_id, "native-reference");
            self.starts.fetch_add(1, Ordering::SeqCst);
            if self.reject {
                Err(HarnessError::message("refused native model start"))
            } else {
                Ok(())
            }
        })
    }
}

#[tokio::test]
async fn refused_model_start_prevents_provider_effect_without_stealing_observer_claims() {
    use crate::model_call::{ModelCallSettings, run_model_step};
    use futures::StreamExt;
    for reject in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let sink = Arc::new(AdmissionSink {
            calls: calls.clone(),
            starts: AtomicUsize::new(0),
            reject,
        });
        let capture = UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![])
            .unwrap()
            .with_delivery_decision_sink(sink.clone());
        capture
            .scope(async {
                let observation = AttemptUsage::reserve(owner(0)).unwrap();
                observation.set_model_reference("native-reference").unwrap();
                observation.mark_public_start();
                let id = current_model_attempt_id("session", "turn", 0, 0).unwrap();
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
                    abort: adam_definitions::context::CancelToken::new(),
                    approvals_enabled: false,
                };
                let (stream, result) = run_model_step(settings, vec![]).into_parts();
                let _: Vec<_> = stream.collect().await;
                assert!(result.wait().await.is_err());
                assert_eq!(sink.starts.load(Ordering::SeqCst), 1);
                assert_eq!(calls.load(Ordering::SeqCst), usize::from(!reject));
                assert_eq!(
                    claim_native_model_start(&id),
                    Some(true),
                    "the new publisher cannot take instrumentation's claim"
                );
                let snapshot = capture.snapshot();
                assert_eq!(snapshot.models.len(), usize::from(!reject));
                assert!(
                    snapshot.observations.is_empty(),
                    "no usage receipt is unknown spend, not zero spend"
                );
            })
            .await;
    }
}

#[tokio::test]
async fn terminal_source_survives_paid_drain_but_cannot_change_after_model_sealing() {
    let sink = Arc::new(AdmissionSink {
        calls: Arc::new(AtomicUsize::new(0)),
        starts: AtomicUsize::new(0),
        reject: false,
    });
    let capture = UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![])
        .unwrap()
        .with_delivery_decision_sink(sink);
    let observation = capture
        .scope(async {
            let observation = AttemptUsage::reserve(owner(0)).unwrap();
            observation.set_model_reference("native-reference").unwrap();
            observation.mark_public_start();
            observation
        })
        .await;
    observation.admit_provider().await.unwrap();
    paid(&observation);
    assert!(observation.take_for_call().is_some());
    observation.mark_model_terminal(ModelAttemptOutcome::Failed);
    let terminal = observation.native_model_terminal_source().unwrap();
    assert_eq!(terminal.outcome, ModelAttemptOutcome::Failed);
    assert!(observation.take_for_call().is_none());
    assert_eq!(capture.snapshot().models, vec![terminal]);
    assert!(observation.native_model_terminal_source().is_none());
    observation.mark_model_terminal(ModelAttemptOutcome::Completed);
    assert_eq!(
        capture.snapshot().models[0].outcome,
        ModelAttemptOutcome::Failed
    );
}

struct CallSink {
    effects: Arc<AtomicUsize>,
    requested: AtomicUsize,
    started: AtomicUsize,
    settled: AtomicUsize,
    reject_start: bool,
}
impl SessionDeliveryDecisionSink for CallSink {
    fn native_call_publication_enabled(&self) -> bool {
        true
    }
    fn record(
        &self,
        _input: &crate::types::StepInput,
        _decision: SessionDeliveryDecision,
    ) -> HarnessResult<()> {
        Err(HarnessError::message("unexpected delivery decision"))
    }
    fn publish_native_call<'a>(
        &'a self,
        observation: &'a crate::native_call_publication::NativeCallObservation,
    ) -> futures::future::BoxFuture<'a, HarnessResult<()>> {
        use crate::native_call_publication::{NativeCallOutcome, NativeCallTransition};
        Box::pin(async move {
            assert!(
                CURRENT.try_with(|_| ()).is_err(),
                "publication retains its explicit sink in the provider/executor task"
            );
            match observation.transition() {
                NativeCallTransition::Requested { model, request, .. } => {
                    assert_eq!(
                        model.attempt_id,
                        model_attempt_id("session", "step-1", 1, "turn", 0, 0)
                    );
                    assert_eq!(request.call_id(), "ordinary-call");
                    assert_eq!(self.effects.load(Ordering::SeqCst), 0);
                    self.requested.fetch_add(1, Ordering::SeqCst);
                }
                NativeCallTransition::Started { request, .. } => {
                    assert_eq!(request.call_id(), "ordinary-call");
                    assert_eq!(self.requested.load(Ordering::SeqCst), 1);
                    assert_eq!(self.effects.load(Ordering::SeqCst), 0);
                    self.started.fetch_add(1, Ordering::SeqCst);
                    if self.reject_start {
                        return Err(HarnessError::boundary_hook(HarnessError::message(
                            "native start refused",
                        )));
                    }
                }
                NativeCallTransition::Settled { outcome, .. } => {
                    assert_eq!(*outcome, NativeCallOutcome::Completed);
                    assert_eq!(self.effects.load(Ordering::SeqCst), 1);
                    self.settled.fetch_add(1, Ordering::SeqCst);
                }
                NativeCallTransition::WorkflowCleared { .. }
                | NativeCallTransition::BackgroundCleared { .. }
                | NativeCallTransition::Declined { .. } => {
                    panic!("no decline in this executor fixture")
                }
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn ordinary_call_start_is_acknowledged_before_effect_even_without_ambient_capture() {
    use crate::model_call::{ModelCallSettings, ModelTool, run_model_step};
    use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
    use futures::StreamExt;
    for reject in [false, true] {
        let effects = Arc::new(AtomicUsize::new(0));
        let sink = Arc::new(CallSink {
            effects: effects.clone(),
            requested: AtomicUsize::new(0),
            started: AtomicUsize::new(0),
            settled: AtomicUsize::new(0),
            reject_start: reject,
        });
        let capture = UsageHandoffCapture::for_step("session", "step-1", 1, vec![], vec![])
            .unwrap()
            .with_delivery_decision_sink(sink.clone());
        capture
            .scope(async {
                let observation = AttemptUsage::reserve(owner(0)).unwrap();
                observation.set_model_reference("native-reference").unwrap();
                observation.mark_public_start();
                let mut tool = ModelTool::client_side(
                    "ordinary",
                    None,
                    serde_json::json!({"type":"object"})
                        .as_object()
                        .unwrap()
                        .clone(),
                );
                let counter = effects.clone();
                tool.execute = Some(Arc::new(move |_, _| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async {
                        Ok(crate::model_call::NormalizedToolOutcome::Value(
                            serde_json::json!("done"),
                        ))
                    })
                }));
                let model = MockModel::respond(|_| MockModelResponse {
                    tool_calls: vec![MockModelToolCall {
                        id: Some("ordinary-call".into()),
                        ..MockModelToolCall::new("ordinary", serde_json::json!({}))
                    }],
                    ..Default::default()
                });
                let settings = ModelCallSettings {
                    model: Arc::new(model),
                    usage_observation: Some(observation),
                    inline_completion_journal: None,
                    instructions: vec![],
                    tools: crate::model_call::ModelToolSet::from_iter([("ordinary".into(), tool)]),
                    approval_resume_tools: Default::default(),
                    approval_resume_contexts: Default::default(),
                    headers: Default::default(),
                    reasoning: None,
                    provider_options: None,
                    max_output_tokens: None,
                    abort: adam_definitions::context::CancelToken::new(),
                    approvals_enabled: false,
                };
                let (stream, outcome) = run_model_step(settings, vec![]).into_parts();
                let _: Vec<_> = stream.collect().await;
                let result = outcome.wait().await;
                assert_eq!(result.is_err(), reject);
                assert_eq!(sink.requested.load(Ordering::SeqCst), 1);
                assert_eq!(sink.started.load(Ordering::SeqCst), 1);
                assert_eq!(effects.load(Ordering::SeqCst), usize::from(!reject));
                assert_eq!(sink.settled.load(Ordering::SeqCst), usize::from(!reject));
            })
            .await;
    }
}
