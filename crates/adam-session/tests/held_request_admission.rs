//! Actual Queue admission before and after native prompt publication, through SQLite reopen.
//!
//! `held_request_answers_apart`, `held_request_changed_sign_in` and `held_request_earlier_speakers`
//! run more cases on the same fixture, each in a program of its own so that they run side by side.
#[path = "held_request_admission/current_calls.rs"]
mod current_calls;
#[path = "held_request_admission/fixture.rs"]
mod fixture;
#[path = "held_request_admission/speakers.rs"]
mod speakers;
use fixture::*;

#[tokio::test]
async fn actual_queue_admissions_distinguish_unpublished_and_visible_held_requests_across_sqlite() {
    let (audit, gates) = installed().await;
    current_calls::check(audit.clone(), gates.clone()).await;
    speakers::check(audit.clone(), gates.clone()).await;
    for scenario in ["before-prompt-cold", "published-steer", "published-approve"] {
        eprintln!("held admission scenario: {scenario}");
        audit.models.store(0, Ordering::SeqCst);
        audit.effects.lock().unwrap().clear();
        audit.policies.lock().unwrap().clear();
        audit.requests.lock().unwrap().clear();
        gates
            .block_model
            .store(scenario == "before-prompt-cold", Ordering::SeqCst);
        gates
            .block_hook
            .store(scenario != "before-prompt-cold", Ordering::SeqCst);
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("held.sqlite");
        let fixture = Fixture::open(&database).await;
        let id = fixture.start().await;
        let owner = tokio::spawn(drive(fixture.engine.clone(), id.clone()));
        if scenario == "before-prompt-cold" {
            reached(&gates.model_entered).await;
            assert!(
                !fixture
                    .events(&id)
                    .await
                    .iter()
                    .any(|e| e["type"] == "input.requested")
            );
            let early_receipt = fixture
                .send(
                    &id,
                    "alice",
                    "before-display",
                    DeliverPayload {
                        message: Some("approve".into()),
                        context: Some(vec!["before-display-context".into()]),
                        ..Default::default()
                    },
                )
                .await;
            assert!(early_receipt.belongs_to(&id));
            assert_untouched(&audit);
            assert!(
                !fixture
                    .events(&id)
                    .await
                    .iter()
                    .any(|e| e["type"] == "input.requested")
            );
            gates.model_release.notify_one();
            joined(owner).await;
            let before = fixture.events(&id).await;
            let request = prompt(&before);
            assert_untouched(&audit);
            fixture.close().await;
            let fixture = Fixture::open(&database).await;
            assert_eq!(
                fixture.events(&id).await,
                before,
                "cold reopen neither replays nor hides publication"
            );
            assert_untouched(&audit);
            let payload = DeliverPayload {
                input_responses: Some(vec![InputResponse {
                    request_id: request,
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            };
            let deciding = fixture
                .send(&id, "bob", "bob-decides", payload.clone())
                .await;
            drive(fixture.engine.clone(), id.clone()).await;
            let after = fixture.events(&id).await;
            assert_decision(&audit, &after, "bob", Some(&deciding));
            {
                let requests = audit.requests.lock().unwrap();
                assert_eq!(
                    requests
                        .iter()
                        .filter(|r| r.last_user_message.as_deref() == Some("approve"))
                        .count(),
                    1,
                    "earlier Queue text is a later ordinary turn exactly once"
                );
                let ordinary = requests
                    .iter()
                    .find(|r| r.last_user_message.as_deref() == Some("approve"))
                    .unwrap();
                assert_eq!(
                    ordinary
                        .messages
                        .iter()
                        .map(|m| m.text.matches("before-display-context").count())
                        .sum::<usize>(),
                    1
                );
            }
            assert_eq!(
                after
                    .iter()
                    .filter(|e| e["type"] == "turn.started"
                        && e["meta"]["deliveryIds"]
                            .as_array()
                            .is_some_and(|ids| ids.contains(&json!("before-display"))))
                    .count(),
                1,
                "ordinary delivery keeps original source metadata"
            );
            let model_requests = audit.requests.lock().unwrap().len();
            let replay = fixture.send(&id, "bob", "bob-decides", payload).await;
            assert!(replay.belongs_to(&id));
            assert_eq!(
                replay.receipt_id, deciding.receipt_id,
                "the same idempotency key reuses its original native acceptance"
            );
            drive(fixture.engine.clone(), id.clone()).await;
            assert_decision(&audit, &fixture.events(&id).await, "bob", Some(&deciding));
            assert_eq!(audit.requests.lock().unwrap().len(), model_requests);
            fixture.close().await;
        } else {
            reached(&gates.hook_entered).await;
            let visible = fixture.events(&id).await;
            let _request = prompt(&visible);
            assert_untouched(&audit);
            let text = if scenario == "published-steer" {
                "Drop the pending tool and answer this correction"
            } else {
                "approve"
            };
            let _receipt = fixture
                .send(
                    &id,
                    "alice",
                    scenario,
                    DeliverPayload {
                        message: Some(text.into()),
                        ..Default::default()
                    },
                )
                .await;
            assert_untouched(&audit);
            assert!(
                !fixture
                    .events(&id)
                    .await
                    .iter()
                    .any(|e| e["type"] == "approval.settled")
            );
            gates.hook_release.notify_one();
            joined(owner).await;
            drive(fixture.engine.clone(), id.clone()).await;
            let after = fixture.events(&id).await;
            if scenario == "published-approve" {
                assert_decision(&audit, &after, "alice", None);
            } else {
                assert!(audit.effects.lock().unwrap().is_empty());
                assert!(audit.policies.lock().unwrap().is_empty());
                assert!(after.iter().any(|e| {
                    e["type"] == "input.resolved"
                        && e["data"]["resolutions"]
                            .as_array()
                            .is_some_and(|rs| rs.iter().any(|r| r["outcome"] == "ignored"))
                }));
                assert_eq!(
                    audit
                        .requests
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|r| r.last_user_message.as_deref() == Some(text))
                        .count(),
                    1,
                    "accepted correction reaches one actual model call"
                );
            }
            assert_eq!(
                after
                    .iter()
                    .filter(|e| e["type"] == "input.requested")
                    .count(),
                1
            );
            fixture.close().await;
        }
    }
}
