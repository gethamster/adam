//! One person's sign-in details may change between two deliveries, for example when the host is
//! updated. Text and an answer that reach the parked session together still both count.
use super::*;

/// The same person, signed in by a newer host.
fn refreshed(id: &str) -> SessionAuthContext {
    let mut auth = actor(id);
    auth.attributes.insert(
        "application_revision".into(),
        adam_protocol::AuthAttributeValue::One("newer".into()),
    );
    auth
}

pub(super) async fn check(audit: Arc<Audit>, gates: Arc<Gates>) {
    for question in [true, false] {
        for text_first in [true, false] {
            together(&audit, &gates, question, text_first).await;
        }
    }
    gates.ask.store(false, Ordering::SeqCst);
}

async fn together(audit: &Arc<Audit>, gates: &Arc<Gates>, question: bool, text_first: bool) {
    let case = format!("question={question} text_first={text_first}");
    audit.models.store(0, Ordering::SeqCst);
    audit.effects.lock().unwrap().clear();
    audit.policies.lock().unwrap().clear();
    audit.requests.lock().unwrap().clear();
    *audit.effect_history.lock().unwrap() = None;
    gates.ask.store(question, Ordering::SeqCst);
    gates.block_model.store(false, Ordering::SeqCst);
    gates.block_hook.store(false, Ordering::SeqCst);
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("changed-sign-in.sqlite");
    let fixture = Fixture::open(&database).await;
    let id = fixture.start().await;
    drive(fixture.engine.clone(), id.clone()).await;
    let request = prompt(&fixture.events(&id).await);
    assert_untouched(audit);

    const TEXT: &str = "Also check the tests";
    let text = DeliverPayload {
        message: Some(TEXT.into()),
        ..Default::default()
    };
    let answer = DeliverPayload {
        input_responses: Some(vec![InputResponse {
            request_id: request,
            option_id: Some(if question { "yes" } else { "approve" }.into()),
            text: None,
        }]),
        ..Default::default()
    };
    let (first, second) = if text_first {
        (("text", text), ("answer", answer))
    } else {
        (("answer", answer), ("text", text))
    };
    fixture
        .send_signed(&id, actor("alice"), first.0, first.1)
        .await;
    fixture
        .send_signed(&id, refreshed("alice"), second.0, second.1)
        .await;
    drive(fixture.engine.clone(), id.clone()).await;

    let events = fixture.events(&id).await;
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "turn.failed" || event["type"] == "session.failed"),
        "{case}: the session goes on"
    );
    let resolved: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "input.resolved")
        .flat_map(|event| event["data"]["resolutions"].as_array().unwrap())
        .collect();
    assert_eq!(resolved.len(), 1, "{case}");
    assert_eq!(
        resolved[0]["response"]["optionId"],
        if question { "yes" } else { "approve" },
        "{case}: the answer counts"
    );
    assert_eq!(
        audit.effects.lock().unwrap().len(),
        usize::from(!question),
        "{case}: the approved tool runs once"
    );
    let requests = audit.requests.lock().unwrap();
    let last = requests.last().unwrap();
    assert_eq!(
        last.messages
            .iter()
            .map(|message| message.text.matches(TEXT).count())
            .sum::<usize>(),
        1,
        "{case}: the text reaches the model once"
    );
    drop(requests);
    fixture.close().await;
}
