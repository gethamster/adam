//! Native stored-step validation and immutable pending data; no public input can mint a receipt.
use super::*;
use adam_definitions::BoxFuture;
use adam_workflow::{
    Engine, EngineConfig, MemoryStore, StartOptions, WorkflowRegistry, WorldStore,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[path = "usage_handoff_tests/model_attempts.rs"]
mod model_attempts;

#[path = "../tests/support/observed_store.rs"]
#[allow(dead_code)]
mod observed_store;

type Case = Arc<
    dyn Fn(
            WorkflowCtx,
            StepCtx,
            JsonValue,
        ) -> BoxFuture<'static, Result<JsonValue, adam_workflow::StepError>>
        + Send
        + Sync,
>;
#[allow(clippy::disallowed_methods)]
async fn execute(store: Arc<dyn WorldStore>, case: Case) -> JsonValue {
    let registry = WorkflowRegistry::new();
    registry.register_fn("workflow//handoff//native", move |ctx, input| {
        let case = case.clone();
        Box::pin(async move {
            let workflow = ctx.clone();
            ctx.step("turnStep", input, move |step, input| {
                case(workflow.clone(), step, input)
            })
            .await
        })
    });
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            step_retry_delay: std::time::Duration::from_millis(1),
            ..EngineConfig::for_deployment("handoff")
        },
    );
    let run = engine
        .start(
            "workflow//handoff//native",
            serde_json::json!({"original":"input","auth":{"principal":"alice"}}),
            StartOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.drive(run.run_id()),
    )
    .await
    .unwrap()
    .unwrap();
    run.return_value().await.unwrap()
}

#[tokio::test]
async fn paid_handoff_complete_empty_and_identical_duplicate_are_distinct_from_missing() {
    let entries = Arc::new(AtomicUsize::new(0));
    let seen = entries.clone();
    let output = execute(
        Arc::new(MemoryStore::new()),
        Arc::new(move |ctx, step, input| {
            let seen = seen.clone();
            Box::pin(async move {
                let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                    .await
                    .unwrap();
                seen.fetch_add(1, Ordering::SeqCst);
                if step.attempt == 1 {
                    handoff.persist_failure().await.unwrap();
                    handoff.persist_failure().await.unwrap(); // An uncertain caller repeats the same native operation.
                    let first = handoff
                        .writable
                        .as_ref()
                        .expect("legacy fixture stream")
                        .read_chunks(0, 1)
                        .await
                        .unwrap()
                        .chunks[0]
                        .clone();
                    handoff
                        .writable
                        .as_ref()
                        .expect("legacy fixture stream")
                        .write(first)
                        .await
                        .unwrap(); // A delayed exact old-owner duplicate is immutable data.
                    return Err(adam_workflow::StepError::failed(
                        "retry the same checkpoint",
                    ));
                }
                assert_eq!(handoff.prior.len(), 1);
                assert!(handoff.prior[&1].observations.is_empty());
                Ok(serde_json::json!("verified complete-empty"))
            })
        }),
    )
    .await;
    assert_eq!(output, "verified complete-empty");
    assert_eq!(entries.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn paid_handoff_prior_missing_conflict_foreign_input_and_oversized_refuse_before_admission() {
    for problem in ["missing", "conflict", "foreign-input", "oversized", "full"] {
        let admitted = Arc::new(AtomicUsize::new(0));
        let count = admitted.clone();
        let value = execute(
            Arc::new(MemoryStore::new()),
            Arc::new(move |ctx, step, input| {
                let count = count.clone();
                Box::pin(async move {
                    if step.attempt == 2 {
                        let error =
                            match UsageHandoff::open(&ctx, &step, &input, &step.run_id).await {
                                Err(error) => error,
                                Ok(_) => panic!("unverified prior attempt was admitted"),
                            };
                        if problem == "missing" {
                            assert!(matches!(error, SessionError::EffectOutcomeUnknown));
                        }
                        return Ok(serde_json::json!("blocked"));
                    }
                    let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                        .await
                        .unwrap();
                    count.fetch_add(1, Ordering::SeqCst);
                    if problem != "missing" {
                        handoff.persist_failure().await.unwrap();
                        let page = handoff
                            .writable
                            .as_ref()
                            .expect("legacy fixture stream")
                            .read_chunks(0, 1)
                            .await
                            .unwrap();
                        let mut record: Record = serde_json::from_slice(&page.chunks[0]).unwrap();
                        match problem {
                            "conflict" => {
                                record.reserved = 1;
                            }
                            "foreign-input" => {
                                record.input_sha256 = "another-original-input".into();
                            }
                            "oversized" | "full" => {}
                            _ => unreachable!(),
                        }
                        let bytes = if problem == "oversized" {
                            vec![b' '; MAX_RECORD_BYTES + 1]
                        } else {
                            serde_json::to_vec(&record).unwrap()
                        };
                        handoff
                            .writable
                            .as_ref()
                            .expect("legacy fixture stream")
                            .write(bytes.clone())
                            .await
                            .unwrap();
                        if problem == "full" {
                            for _ in 2..MAX_CHUNKS {
                                handoff
                                    .writable
                                    .as_ref()
                                    .expect("legacy fixture stream")
                                    .write(bytes.clone())
                                    .await
                                    .unwrap();
                            }
                        }
                    }
                    Err(adam_workflow::StepError::failed("failed native attempt"))
                })
            }),
        )
        .await;
        assert_eq!(value, "blocked");
        assert_eq!(admitted.load(Ordering::SeqCst), 1, "{problem}");
    }
}

#[tokio::test]
async fn paid_handoff_uncertain_append_accepts_only_the_exact_committed_record() {
    for after in [false, true] {
        let store = observed_store::ObservedStore::new(Arc::new(MemoryStore::new()));
        if after {
            store.observe_stream_writes_with_after_fault("lost acknowledgement", |e| {
                e.token.as_deref().is_some_and(|n| n.starts_with(NAMESPACE))
            });
        } else {
            store.observe_stream_writes_with_fault("before commit", |e| {
                e.token.as_deref().is_some_and(|n| n.starts_with(NAMESPACE))
            });
        }
        let value = execute(
            store,
            Arc::new(move |ctx, step, input| {
                Box::pin(async move {
                    let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                        .await
                        .unwrap();
                    assert_eq!(handoff.persist_failure().await.is_ok(), after);
                    if after {
                        assert_eq!(
                            handoff
                                .writable
                                .as_ref()
                                .expect("legacy fixture stream")
                                .tail_index()
                                .await
                                .unwrap(),
                            0
                        );
                        handoff.persist_failure().await.unwrap();
                        assert_eq!(
                            handoff
                                .writable
                                .as_ref()
                                .expect("legacy fixture stream")
                                .tail_index()
                                .await
                                .unwrap(),
                            0
                        );
                    }
                    Ok(serde_json::json!("done"))
                })
            }),
        )
        .await;
        assert_eq!(value, "done");
    }
}

#[tokio::test]
async fn paid_handoff_validates_native_step_original_input_and_old_attempt_before_append() {
    let prior: Arc<parking_lot::Mutex<Option<UsageHandoff>>> = Arc::default();
    let saved = prior.clone();
    execute(
        Arc::new(MemoryStore::new()),
        Arc::new(move |ctx, step, input| {
            let saved = saved.clone();
            Box::pin(async move {
                let mut changed = input.clone();
                changed["original"] = serde_json::json!("changed");
                assert!(
                    UsageHandoff::open(&ctx, &step, &changed, &step.run_id)
                        .await
                        .is_err()
                );
                assert!(
                    UsageHandoff::open(&ctx, &step, &input, "another-session")
                        .await
                        .is_err()
                );
                if step.attempt == 1 {
                    let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                        .await
                        .unwrap();
                    handoff.persist_failure().await.unwrap();
                    *saved.lock() = Some(handoff);
                    return Err(adam_workflow::StepError::failed("retry"));
                }
                let old = saved.lock().take().unwrap();
                assert!(
                    old.persist_failure().await.is_err(),
                    "a current-state read is a refusal, not atomic lease fencing"
                );
                let current = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                    .await
                    .unwrap();
                assert_eq!(current.prior.len(), 1);
                Ok(serde_json::json!("done"))
            })
        }),
    )
    .await;
}

#[test]
fn paid_handoff_reserved_envelope_fits_the_encoded_bound_before_receipts_arrive() {
    // Worst JSON escaping of every reserved native identity and full-width numbers. Provider
    // metadata is never serialized, so a later Finish cannot enlarge this reserved envelope.
    let owner = "\0".repeat(MAX_OWNER_BYTES);
    let record = Record {
        version: VERSION,
        run_id: owner.clone(),
        session_id: owner.clone(),
        step_id: owner.clone(),
        input_sha256: "f".repeat(64),
        attempt: MAX_ATTEMPTS,
        reserved: MAX_CONTRIBUTIONS as u32,
        observations: (0..MAX_CONTRIBUTIONS)
            .map(|ordinal| Observation {
                ordinal: ordinal as u32,
                turn_id: Some(owner.clone()),
                step_index: Some(u64::MAX),
                attempt_index: Some(u32::MAX),
                session_only: false,
                summary_ordinal: Some(u32::MAX),
                input_tokens: Some(u64::MAX),
                output_tokens: Some(u64::MAX),
                cache_read_tokens: Some(u64::MAX),
                cache_write_tokens: Some(u64::MAX),
                cost_usd: Some(f64::MAX),
            })
            .collect(),
        models: Some(
            (0..MAX_CONTRIBUTIONS)
                .map(|ordinal| ModelAttemptFact {
                    ordinal: ordinal as u32,
                    attempt_id: format!("native:{}", "f".repeat(64)),
                    turn_id: owner.clone(),
                    step_index: u64::MAX,
                    attempt_index: u32::MAX,
                    outcome: ModelAttemptOutcome::Abandoned,
                })
                .collect(),
        ),
        projected_models: Some(
            (0..MAX_CONTRIBUTIONS * MAX_ATTEMPTS as usize)
                .map(|_| format!("native:{}", "f".repeat(64)))
                .collect(),
        ),
    };
    assert!(serde_json::to_vec(&record).unwrap().len() <= MAX_RECORD_BYTES);
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn paid_handoff_new_step_with_same_input_does_not_read_an_old_steps_receipts() {
    let store = Arc::new(MemoryStore::new());
    let registry = WorkflowRegistry::new();
    let steps = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = steps.clone();
    registry.register_fn("workflow//handoff//two", move |ctx, _| {
        let seen = seen.clone();
        Box::pin(async move {
            for index in 0..2 {
                let workflow = ctx.clone();
                let seen = seen.clone();
                ctx.step(
                    "turnStep",
                    serde_json::json!({"same":"input"}),
                    move |step, input| {
                        let workflow = workflow.clone();
                        let seen = seen.clone();
                        Box::pin(async move {
                            let handoff =
                                UsageHandoff::open(&workflow, &step, &input, &step.run_id)
                                    .await
                                    .unwrap();
                            seen.lock().push((step.step_id.clone(), step.attempt));
                            if index == 0 && step.attempt == 1 {
                                handoff.persist_failure().await.unwrap();
                                return Err(adam_workflow::StepError::failed("retry original"));
                            }
                            assert_eq!(handoff.prior.len(), if index == 0 { 1 } else { 0 });
                            Ok(JsonValue::Null)
                        })
                    },
                )
                .await?;
            }
            Ok(JsonValue::Null)
        })
    });
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            step_retry_delay: std::time::Duration::from_millis(1),
            ..EngineConfig::default()
        },
    );
    let run = engine
        .start(
            "workflow//handoff//two",
            JsonValue::Null,
            StartOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.drive(run.run_id()),
    )
    .await
    .unwrap()
    .unwrap();
    let steps = steps.lock();
    assert_eq!(steps.len(), 3);
    assert_eq!(steps[0].0, steps[1].0);
    assert_ne!(steps[1].0, steps[2].0);
}

#[tokio::test]
async fn paid_handoff_unknown_prior_lookup_is_not_an_empty_receipt() {
    let store = observed_store::ObservedStore::new(Arc::new(MemoryStore::new()));
    let fault = store.clone();
    let admitted = Arc::new(AtomicUsize::new(0));
    let seen = admitted.clone();
    let value = execute(
        store,
        Arc::new(move |ctx, step, input| {
            let fault = fault.clone();
            let seen = seen.clone();
            Box::pin(async move {
                if step.attempt == 2 {
                    assert!(
                        UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                            .await
                            .is_err()
                    );
                    return Ok(serde_json::json!("unknown blocks admission"));
                }
                let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                    .await
                    .unwrap();
                seen.fetch_add(1, Ordering::SeqCst);
                handoff.persist_failure().await.unwrap();
                fault.fail_stream_reads("private receipt lookup unavailable");
                Err(adam_workflow::StepError::failed(
                    "retry with unknown lookup",
                ))
            })
        }),
    )
    .await;
    assert_eq!(value, "unknown blocks admission");
    assert_eq!(admitted.load(Ordering::SeqCst), 1);
}

#[path = "usage_handoff_tests/attempt_takeover.rs"]
mod attempt_takeover;

/// These are stored-input/receipt validator units, not the actual paid provider producer proof.
async fn execute_control(compact: bool, case: Case) -> JsonValue {
    use crate::session::turn_step_types::{TurnStepControl, TurnStepJournalInput, TurnStepPayload};
    let registry = WorkflowRegistry::new();
    registry.register_fn("workflow//handoff//control", move |ctx, _| {
        let case = case.clone();
        Box::pin(async move {
            let session = HarnessSession {
                session_id: ctx.run_id(),
                ..Default::default()
            };
            let payload = TurnStepPayload::control(if compact {
                TurnStepControl::Compact
            } else {
                TurnStepControl::Clear
            });
            let input = serde_json::to_value(TurnStepJournalInput {
                input: Some(payload),
                serialized_context: Default::default(),
                session_state: crate::durable_session_store::create_durable_session_state(&session),
            })
            .unwrap();
            let workflow = ctx.clone();
            ctx.step("turnStep", input, move |step, input| {
                case(workflow.clone(), step, input)
            })
            .await
        })
    });
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            step_retry_delay: std::time::Duration::from_millis(1),
            ..EngineConfig::for_deployment("handoff")
        },
    );
    let run = engine
        .start(
            "workflow//handoff//control",
            JsonValue::Null,
            StartOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.drive(run.run_id()),
    )
    .await
    .unwrap()
    .unwrap();
    run.return_value().await.unwrap()
}

fn manual_record(handoff: &UsageHandoff) -> Record {
    Record {
        version: MANUAL_COMPACTION_VERSION,
        run_id: handoff.step.run_id.clone(),
        session_id: handoff.step.run_id.clone(),
        step_id: handoff.step.step_id.clone(),
        input_sha256: handoff.input_sha256.clone(),
        attempt: handoff.step.attempt,
        reserved: 1,
        observations: vec![Observation {
            ordinal: 0,
            turn_id: None,
            step_index: None,
            attempt_index: None,
            session_only: true,
            summary_ordinal: Some(0),
            input_tokens: Some(11),
            output_tokens: Some(3),
            cache_read_tokens: Some(2),
            cache_write_tokens: Some(1),
            cost_usd: Some(0.25),
        }],
        models: Some(vec![]),
        projected_models: Some(vec![]),
    }
}

#[tokio::test]
async fn compact_receipt_requires_stored_control_and_absent_turn_model_coordinates() {
    for compact in [false, true] {
        let result = execute_control(
            compact,
            Arc::new(move |ctx, step, input| {
                Box::pin(async move {
                    let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                        .await
                        .unwrap();
                    assert_eq!(handoff.manual_compaction, compact);
                    let record = manual_record(&handoff);
                    assert_eq!(handoff.validate(&record).is_ok(), compact);
                    if compact {
                        let encoded = serde_json::to_value(&record).unwrap();
                        assert!(encoded["observations"][0].get("turn_id").is_none());
                        assert!(encoded["observations"][0].get("step_index").is_none());
                        assert!(encoded["observations"][0].get("attempt_index").is_none());
                        for variant in [
                            "legacy",
                            "turn",
                            "step",
                            "attempt",
                            "summary",
                            "foreign-input",
                            "foreign-session",
                            "model",
                        ] {
                            let mut bad = record.clone();
                            match variant {
                                "legacy" => bad.version = VERSION,
                                "turn" => {
                                    bad.observations[0].turn_id = Some("historical-turn".into())
                                }
                                "step" => bad.observations[0].step_index = Some(0),
                                "attempt" => bad.observations[0].attempt_index = Some(0),
                                "summary" => bad.observations[0].summary_ordinal = None,
                                "foreign-input" => {
                                    bad.input_sha256 = "foreign-principal-control".into()
                                }
                                "foreign-session" => bad.session_id = "another-session".into(),
                                "model" => {
                                    bad.projected_models =
                                        Some(vec![format!("native:{}", "0".repeat(64))])
                                }
                                _ => unreachable!(),
                            }
                            assert!(handoff.validate(&bad).is_err(), "{variant}");
                        }
                    }
                    Ok(serde_json::json!("checked"))
                })
            }),
        )
        .await;
        assert_eq!(result, "checked");
    }
}

#[tokio::test]
async fn compact_receipt_retry_adopts_only_session_totals_and_its_reporting_watermark() {
    let result = execute_control(
        true,
        Arc::new(|ctx, step, input| {
            Box::pin(async move {
                let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                    .await
                    .unwrap();
                if step.attempt == 1 {
                    let record = manual_record(&handoff);
                    handoff.validate(&record).unwrap();
                    handoff
                        .writable
                        .as_ref()
                        .expect("legacy fixture stream")
                        .write(serde_json::to_vec(&record).unwrap())
                        .await
                        .unwrap();
                    return Err(adam_workflow::StepError::failed(
                        "retry confirmed manual receipt",
                    ));
                }
                let session = HarnessSession {
                    session_id: step.run_id.clone(),
                    ..Default::default()
                };
                let before = accumulate_turn_usage(
                    None,
                    "actual-prior-turn",
                    Some(&TokenUsageDelta {
                        input_tokens: Some(7),
                        cost_usd: Some(0.5),
                        ..Default::default()
                    }),
                );
                let session = set_turn_usage_state(&session, &before);
                let original = crate::durable_session_store::create_durable_session_state(&session);
                let adopted = handoff.adopt(&original).unwrap();
                assert_eq!(adopted, handoff.adopt(&original).unwrap());
                let current = read_durable_session(&adopted).unwrap();
                let totals = get_turn_usage_state(current.state.as_ref()).unwrap();
                assert_eq!(totals.turn_id, "actual-prior-turn");
                assert_eq!(totals.turn.input_tokens, 7);
                assert_eq!(totals.turn.cost_usd, 0.5);
                assert_eq!(totals.session.input_tokens, 18);
                assert_eq!(totals.session.output_tokens, 3);
                assert_eq!(totals.session.cache_read_tokens, 2);
                assert_eq!(totals.session.cache_write_tokens, 1);
                assert_eq!(totals.session.cost_usd, 0.75);
                let usage = HarnessSession {
                    session_id: step.run_id,
                    state: current.state,
                    ..Default::default()
                };
                let (unreported, _) =
                    adam_harness::turn_tag_state::take_session_usage_delta(&usage);
                assert_eq!(unreported.input_tokens, 7);
                assert_eq!(unreported.output_tokens, 0);
                assert_eq!(unreported.cost_usd, Some(0.5));
                Ok(serde_json::json!("adopted"))
            })
        }),
    )
    .await;
    assert_eq!(result, "adopted");
}
