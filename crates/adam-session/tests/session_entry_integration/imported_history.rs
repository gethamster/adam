use super::*;
use adam_channel::session::{SessionSendOptions, create_session};
use adam_protocol::{SessionHistoryMessage, SessionHistoryRole};
fn history() -> Vec<SessionHistoryMessage> {
    vec![
        SessionHistoryMessage {
            id: Some("source-user".into()),
            role: SessionHistoryRole::User,
            text: "seed-user".into(),
        },
        SessionHistoryMessage {
            id: None,
            role: SessionHistoryRole::Assistant,
            text: "seed-assistant".into(),
        },
    ]
}
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native fixture observation outside workflow execution"
)]
async fn check_native() {
    let h = harness().await;
    let mut input = run_input("__verify_imported_history__", "history-create");
    input.input.history = Some(history());
    input.input.context = Some(vec!["seed-context".into()]);
    let admitted = h.runtime.create_delivery(input).await.unwrap();
    let session = create_session(
        admitted.receipt.session_id.clone(),
        h.runtime.clone(),
        Default::default(),
    );
    drive(&h.engine, &session.id).await;
    let first = adam_channel::delivery::create_delivery(admitted, h.runtime.clone()).unwrap();
    drive(&h.engine, &session.id).await;
    let original = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        first.result::<Value>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(original.reply.as_deref(), Some("native-history-verified"));
    let later = session
        .send_delivery(
            "__verify_imported_history__",
            SessionSendOptions {
                history: Some(vec![SessionHistoryMessage {
                    id: Some("source-user".into()),
                    role: SessionHistoryRole::User,
                    text: "later-user".into(),
                }]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(later.receipt().session_id, session.id);
    drive(&h.engine, &session.id).await;
    let next = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        later.result::<Value>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(next.reply.as_deref(), Some("native-history-verified"));
    let before = adam_workflow::store::load_all_events(h.engine.store().as_ref(), &session.id)
        .await
        .unwrap()
        .len();
    for imported in [
        vec![SessionHistoryMessage {
            id: None,
            role: SessionHistoryRole::User,
            text: " ".into(),
        }],
        vec![history()[0].clone(), history()[0].clone()],
    ] {
        let error = h
            .runtime
            .dispatch_delivery_session(
                &session.id,
                adam_channel::delivery::DeliveryCommand::Send(SendCommand {
                    payload: DeliverPayload {
                        message: Some(UserContent::text("must not be admitted")),
                        history: Some(imported),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .expect_err("invalid raw native history");
        assert!(error.to_string().contains("history["));
        assert_eq!(
            adam_workflow::store::load_all_events(h.engine.store().as_ref(), &session.id)
                .await
                .unwrap()
                .len(),
            before
        );
    }

    assert_eq!(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            first.result::<Value>(Default::default())
        )
        .await
        .unwrap()
        .unwrap(),
        original
    );
}
#[tokio::test]
async fn native_history_is_model_visible_and_each_delivery_result_remains_stable() {
    Box::pin(check_native()).await;
}
async fn prewarm() {
    let h = harness().await;
    let mut input = run_input("unused", "history-prewarm");
    input.input.message = None;
    input.input.history = Some(history());
    let handle = h.runtime.create_session(input).await.unwrap();
    let session = create_session(handle.session_id, h.runtime.clone(), Default::default());
    drive(&h.engine, &session.id).await;
    let before = recorded_events(&h.runtime, &session.id).await;
    assert!(!said(&before, "native-history-verified"));
    let accepted = session
        .send(
            "__verify_imported_history__",
            SessionSendOptions {
                delivery: adam_channel::session::SessionDeliveryOptions {
                    context: Some(vec!["seed-context".into()]),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        accepted,
        SessionSendCommandResult::Accepted { .. }
    ));
    drive(&h.engine, &session.id).await;
    let first = recorded_events(&h.runtime, &session.id).await;
    assert!(said(&first, "native-history-verified"), "{first:?}");
    session
        .send(
            "__verify_imported_history__",
            SessionSendOptions {
                history: Some(vec![SessionHistoryMessage {
                    id: Some("source-user".into()),
                    role: SessionHistoryRole::User,
                    text: "later-user".into(),
                }]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    drive(&h.engine, &session.id).await;
    let all = recorded_events(&h.runtime, &session.id).await;
    assert!(
        said(&all[first.len()..], "native-history-verified"),
        "{all:?}"
    );
}
#[tokio::test]
async fn prewarmed_history_joins_only_the_first_real_message() {
    Box::pin(prewarm()).await;
}
