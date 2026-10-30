//! Response acceptance must own every refused-candidate event through the parked boundary.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn response_only_acceptance_tags_rejected_candidate_and_waiting_with_its_delivery_id() {
    let fixture = Fixture::start().await;
    let checked = AssertUnwindSafe(async {
        let page = fixture.store(None);
        bounded(page.send(
            UserContent::text("Prepare an authorized change."),
            SendTurnOptions::default(),
        )).await.unwrap();
        let session = page.snapshot().session.unwrap().session_id;
        page.reset();
        let prefix = fixture.history(&session).await;
        let requested = matching(&prefix, "input.requested");
        assert_eq!(requested.len(), 1);
        let pending = requested[0]["data"]["requests"].as_array().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0]["action"]["callId"], CALL);
        let request = pending[0]["requestId"].as_str().unwrap().to_string();
        let models_before = fixture.observed.models.load(Ordering::SeqCst);
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let accepted = bounded(http.post(format!("{}/eve/v1/session/{session}", fixture.host))
            .header(HEADER, "alice")
            .json(&json!({"inputResponses":response(&request, "approve")}))
            .send()).await.unwrap();
        assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
        let accepted: Value = bounded(accepted.json()).await.unwrap();
        assert_eq!(accepted["sessionId"], session);
        let delivery_id = accepted["deliveryId"].as_str().expect("the real eve route identifies the accepted answer").to_string();
        assert!(!delivery_id.is_empty());
        let all = bounded(async {
            loop {
                let all = fixture.history(&session).await;
                let delta = &all[prefix.len()..];
                if matching(delta, "approval.candidate").len() == 2
                    && delta.last().is_some_and(|event| event["type"] == "session.waiting") {
                    break all;
                }
                tokio::task::yield_now().await;
            }
        }).await;
        assert_eq!(&all[..prefix.len()], prefix.as_slice(), "answer processing preserves the original durable stream prefix");
        let delta = &all[prefix.len()..];
        assert_eq!(delta.iter().map(|event| event["type"].as_str().unwrap()).collect::<Vec<_>>(),
            ["approval.candidate", "approval.candidate", "session.waiting"]);
        let candidates = matching(delta, "approval.candidate");
        assert_eq!(candidates[0]["data"]["outcome"], "pending");
        assert_eq!(candidates[1]["data"]["outcome"], "rejected");
        assert_eq!(candidates[1]["data"]["reason"], "Wrong responder.");
        for candidate in candidates {
            assert_eq!(candidate["data"]["requestId"], request);
            assert_eq!(candidate["data"]["responderPrincipalId"], "alice");
        }
        for event in delta {
            assert!(event["meta"]["deliveryIds"].as_array().is_some_and(|ids| ids.contains(&json!(delivery_id))),
                "the real accepted answer {delivery_id} must own its candidate/waiting event: {event}");
        }
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models_before);
        let policies = fixture.observed.policies.lock().unwrap().clone();
        assert_eq!(policies.len(), 1);
        assert_eq!(policies[0].request, request);
        assert_eq!(policies[0].responder, "alice");
        assert!(matching(delta, "input.resolved").is_empty(), "refusal cannot consume the pending request");
        assert!(matching(delta, "approval.settled").is_empty());
        assert!(matching(delta, "action.result").is_empty());
        let reload = fixture.store(Some(ClientSessionState {session_id:session.clone(), stream_index:0}));
        bounded(reload.resume()).await.unwrap();
        answerable(&reload, &request).await;
        assert_eq!(fixture.history(&session).await, all, "reload cannot manufacture correlation or resolution events");
        reload.reset();
    }).catch_unwind().await;
    fixture.close().await;
    if let Err(panic) = checked {
        std::panic::resume_unwind(panic);
    }
}
