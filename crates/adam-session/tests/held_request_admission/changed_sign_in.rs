//! One person's sign-in details may change between two deliveries, for example when the host is
//! updated. Text and an answer that reach the parked session together still both count, also when
//! the session is slow to read the second one.
use super::*;
use adam_workflow::EventData;
use adam_workflow::testing::{ChaosMode, ChaosStore};

/// The steps that read one stored message and admit it to the turn.
const READ: &str = "classifySessionIngressSource";
const ADMIT: &str = "admitSessionDelivery";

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
            together(&audit, &gates, question, text_first, false).await;
        }
        together(&audit, &gates, question, true, true).await;
    }
    gates.ask.store(false, Ordering::SeqCst);
}

/// With `read_late` the session has admitted the first message before it has read the second,
/// although both were stored before it woke.
async fn together(
    audit: &Arc<Audit>,
    gates: &Arc<Gates>,
    question: bool,
    text_first: bool,
    read_late: bool,
) {
    let case = format!("question={question} text_first={text_first} read_late={read_late}");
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
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let ordered = Arc::new(
        ChaosStore::new(store.clone(), usize::MAX, ChaosMode::BeforeCommit).with_session_cursor(),
    );
    let fixture = Fixture::over(store, ordered.clone());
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
    if read_late {
        ordered.arm_step_order(&id, ADMIT, READ, 1);
    }
    drive(fixture.engine.clone(), id.clone()).await;
    if read_late {
        let steps = message_steps(&fixture, &id).await;
        assert!(
            steps.starts_with(&[READ.into(), ADMIT.into(), READ.into()]),
            "{case}: the first message was admitted before the second was read: {steps:?}"
        );
    }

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

/// The steps that read and admitted the two messages, in the order they completed.
async fn message_steps(fixture: &Fixture, id: &str) -> Vec<String> {
    let events = fixture.store.list_events(id, 0, usize::MAX).await.unwrap();
    events
        .into_iter()
        .filter_map(|event| match event.data {
            EventData::StepCompleted { step_name, .. } => step_name,
            _ => None,
        })
        .filter(|name| [READ, ADMIT].contains(&name.as_str()))
        .skip_while(|name| name != READ)
        .collect()
}
