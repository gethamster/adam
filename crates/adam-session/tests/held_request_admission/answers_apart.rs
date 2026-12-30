//! A person may answer two prompts of one step one after the other. The first answer's delivery is
//! settled while the session waits for the second, and both answers still count at the end.
use super::*;

pub(super) async fn check(audit: Arc<Audit>, gates: Arc<Gates>) {
    gates.twice.store(true, Ordering::SeqCst);
    for (question, order) in [(true, [0, 1]), (false, [0, 1]), (false, [1, 0])] {
        apart(&audit, &gates, question, order).await;
    }
    gates.twice.store(false, Ordering::SeqCst);
    gates.ask.store(false, Ordering::SeqCst);
}

/// Questions get typed text; approvals get a button press that names its request.
fn answer(question: bool, request: &str, text: &str) -> DeliverPayload {
    if question {
        return DeliverPayload {
            message: Some(text.into()),
            ..Default::default()
        };
    }
    DeliverPayload {
        input_responses: Some(vec![InputResponse {
            request_id: request.into(),
            option_id: Some("approve".into()),
            text: None,
        }]),
        ..Default::default()
    }
}

/// `order` says which prompt the person answers first. The approved calls always start in the
/// order of the prompts, so either approval can be the one that an earlier step settled.
async fn apart(audit: &Arc<Audit>, gates: &Arc<Gates>, question: bool, order: [usize; 2]) {
    let case = format!("question={question} order={order:?}");
    audit.models.store(0, Ordering::SeqCst);
    audit.effects.lock().unwrap().clear();
    audit.policies.lock().unwrap().clear();
    audit.requests.lock().unwrap().clear();
    *audit.effect_history.lock().unwrap() = None;
    gates.ask.store(question, Ordering::SeqCst);
    gates.block_model.store(false, Ordering::SeqCst);
    gates.block_hook.store(false, Ordering::SeqCst);
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("answers-apart.sqlite");
    let fixture = Fixture::open(&database).await;
    let id = fixture.start().await;
    drive(fixture.engine.clone(), id.clone()).await;
    let requests: Vec<String> = fixture
        .events(&id)
        .await
        .iter()
        .filter(|event| event["type"] == "input.requested")
        .flat_map(|event| event["data"]["requests"].as_array().unwrap())
        .map(|request| request["requestId"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(requests.len(), 2, "{case}: both prompts are open");
    assert_untouched(audit);

    let first = answer(question, &requests[order[0]], "yes");
    fixture.send(&id, "alice", "first", first).await;
    drive(fixture.engine.clone(), id.clone()).await;
    assert_eq!(
        audit.models.load(Ordering::SeqCst),
        1,
        "{case}: the session waits for the second answer"
    );
    assert!(audit.effects.lock().unwrap().is_empty(), "{case}");

    // `drive` also asserts that the session stays usable after the second answer.
    let second = answer(question, &requests[order[1]], "no");
    fixture.send(&id, "alice", "second", second).await;
    drive(fixture.engine.clone(), id.clone()).await;

    let events = fixture.events(&id).await;
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "turn.failed" || event["type"] == "session.failed"),
        "{case}: the session goes on"
    );
    let options: Vec<&str> = events
        .iter()
        .filter(|event| event["type"] == "input.resolved")
        .flat_map(|event| event["data"]["resolutions"].as_array().unwrap())
        .map(|resolution| resolution["response"]["optionId"].as_str().unwrap())
        .collect();
    let expected = if question {
        ["yes", "no"]
    } else {
        ["approve", "approve"]
    };
    assert_eq!(options, expected, "{case}: each answer counts once");
    assert_eq!(
        audit.effects.lock().unwrap().len(),
        if question { 0 } else { 2 },
        "{case}: each approved tool runs once"
    );
    assert_eq!(
        audit.models.load(Ordering::SeqCst),
        2,
        "{case}: the model continues once, with both answers"
    );
    fixture.close().await;
}
