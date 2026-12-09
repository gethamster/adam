//! Private format/authority controls, separate from real paid model producer fixtures.
use super::*;

#[tokio::test]
async fn verified_v1_paid_observations_continue_without_invented_legacy_model_facts() {
    let value = execute(
        Arc::new(MemoryStore::new()),
        Arc::new(|ctx, step, input| {
            Box::pin(async move {
                let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                    .await
                    .unwrap();
                if step.attempt == 1 {
                    let old = Record {
                        version: LEGACY_VERSION,
                        run_id: step.run_id.clone(),
                        session_id: step.run_id.clone(),
                        step_id: step.step_id.clone(),
                        input_sha256: input_digest(&input).unwrap(),
                        attempt: 1,
                        reserved: 1,
                        observations: vec![Observation {
                            ordinal: 0,
                            turn_id: Some("original".into()),
                            step_index: Some(0),
                            attempt_index: Some(0),
                            session_only: false,
                            summary_ordinal: None,
                            input_tokens: Some(7),
                            output_tokens: Some(2),
                            cache_read_tokens: None,
                            cache_write_tokens: None,
                            cost_usd: Some(0.125),
                        }],
                        models: None,
                        projected_models: None,
                    };
                    let bytes = serde_json::to_vec(&old).unwrap();
                    assert!(!std::str::from_utf8(&bytes).unwrap().contains("models"));
                    handoff
                        .writable
                        .as_ref()
                        .expect("legacy fixture stream")
                        .write(bytes)
                        .await
                        .unwrap();
                    return Err(adam_workflow::StepError::failed(
                        "retry after legacy receipt",
                    ));
                }
                let session = HarnessSession {
                    session_id: step.run_id.clone(),
                    ..Default::default()
                };
                let state = crate::durable_session_store::create_durable_session_state(&session);
                let adopted = read_durable_session(&handoff.adopt(&state).unwrap()).unwrap();
                let totals = get_turn_usage_state(adopted.state.as_ref()).unwrap();
                assert_eq!(totals.session.input_tokens, 7);
                assert_eq!(totals.session.output_tokens, 2);
                assert_eq!(totals.session.cost_usd, 0.125);
                handoff
                    .capture
                    .scope(async {
                        assert!(adam_harness::usage_handoff::prior_model_attempts().is_empty());
                    })
                    .await;
                Ok(serde_json::json!("supported"))
            })
        }),
    )
    .await;
    assert_eq!(value, "supported");
}

#[tokio::test]
async fn v2_model_metadata_is_bound_to_the_actual_attempt_and_original_input() {
    execute(
        Arc::new(MemoryStore::new()),
        Arc::new(|ctx, step, input| {
            Box::pin(async move {
                let handoff = UsageHandoff::open(&ctx, &step, &input, &step.run_id)
                    .await
                    .unwrap();
                let mut record = Record {
                    version: VERSION,
                    run_id: step.run_id.clone(),
                    session_id: step.run_id.clone(),
                    step_id: step.step_id.clone(),
                    input_sha256: input_digest(&input).unwrap(),
                    attempt: step.attempt,
                    reserved: 1,
                    observations: vec![],
                    models: Some(vec![ModelAttemptFact {
                        ordinal: 0,
                        attempt_id: adam_harness::usage_handoff::model_attempt_id(
                            &step.run_id,
                            &step.step_id,
                            step.attempt,
                            "turn",
                            0,
                            0,
                        ),
                        turn_id: "turn".into(),
                        step_index: 0,
                        attempt_index: 0,
                        outcome: ModelAttemptOutcome::Abandoned,
                    }]),
                    projected_models: Some(vec![]),
                };
                assert!(handoff.validate(&record).is_ok());
                record.models.as_mut().unwrap()[0].attempt_id =
                    adam_harness::usage_handoff::model_attempt_id(
                        &step.run_id,
                        &step.step_id,
                        step.attempt + 1,
                        "turn",
                        0,
                        0,
                    );
                assert!(handoff.validate(&record).is_err());
                record.models = None;
                assert!(
                    handoff.validate(&record).is_err(),
                    "v2 cannot silently erase model metadata"
                );
                record.version = LEGACY_VERSION;
                record.projected_models = None;
                assert!(
                    handoff.validate(&record).is_ok(),
                    "legacy missing metadata has its explicit version"
                );
                Ok(JsonValue::Null)
            })
        }),
    )
    .await;
}
