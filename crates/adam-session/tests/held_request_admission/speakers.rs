//! People who share one conversation principal never act inside each other's turn.
use super::*;

/// The conversation's principal, spoken for by a teammate; its owner is sent without a speaker.
pub(super) fn spoken(speaker: &str) -> SessionAuthContext {
    let mut auth = actor("alice");
    auth.attributes.insert(
        "studio_speaker_id".into(),
        adam_protocol::AuthAttributeValue::One(speaker.into()),
    );
    auth
}

pub(super) fn text(message: &str) -> DeliverPayload {
    DeliverPayload {
        message: Some(message.into()),
        ..Default::default()
    }
}

pub(super) async fn check(audit: Arc<Audit>, gates: Arc<Gates>) {
    audit.models.store(0, Ordering::SeqCst);
    audit.effects.lock().unwrap().clear();
    audit.policies.lock().unwrap().clear();
    audit.requests.lock().unwrap().clear();
    audit.turns.lock().unwrap().clear();
    *audit.effect_history.lock().unwrap() = None;
    gates.block_model.store(true, Ordering::SeqCst);
    gates.block_hook.store(false, Ordering::SeqCst);
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("speakers.sqlite");
    let fixture = Fixture::open(&database).await;
    let id = fixture.start().await;
    let owner = tokio::spawn(drive(fixture.engine.clone(), id.clone()));
    reached(&gates.model_entered).await;
    for (speaker, message) in [("bob", "Bob asks"), ("carol", "Carol asks")] {
        fixture
            .send_as(&id, spoken(speaker), speaker, None, text(message))
            .await;
    }
    gates.model_release.notify_one();
    joined(owner).await;
    assert_eq!(
        audit.requests.lock().unwrap().len(),
        1,
        "another person's message stays out of the running turn"
    );
    let request = prompt(&fixture.events(&id).await);
    assert_untouched(&audit);
    assert_eq!(*audit.turns.lock().unwrap(), [json!(actor("alice"))]);
    fixture.close().await;

    let fixture = Fixture::open(&database).await;
    // Reaches the parked session together with the answer it waits for.
    fixture
        .send_as(&id, spoken("dave"), "dave", None, text("Dave asks"))
        .await;
    let approval = DeliverPayload {
        input_responses: Some(vec![InputResponse {
            request_id: request,
            option_id: Some("approve".into()),
            text: None,
        }]),
        ..Default::default()
    };
    fixture
        .send_as(&id, actor("alice"), "approval", None, approval)
        .await;
    drive(fixture.engine.clone(), id.clone()).await;
    {
        let effects = audit.effects.lock().unwrap();
        assert_eq!(effects.len(), 1);
        assert_eq!(
            effects[0]["caller"],
            json!(actor("alice")),
            "the running turn keeps the rights of the person who started it"
        );
    }
    assert_eq!(
        *audit.turns.lock().unwrap(),
        [
            json!(actor("alice")),
            json!(spoken("bob")),
            json!(spoken("carol")),
            json!(spoken("dave")),
        ],
        "each waiting message starts one turn as the person who wrote it"
    );
    for message in ["Bob asks", "Carol asks", "Dave asks"] {
        assert_eq!(
            audit
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.last_user_message.as_deref() == Some(message))
                .count(),
            1
        );
    }
    fixture.close().await;
}
