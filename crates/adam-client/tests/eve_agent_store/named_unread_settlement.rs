//! Store settlement uses exact named terminal deliveries, including delayed POST correlation.

use super::*;
use adam_client::message_reducer_types::MessageStatus;

fn ended(kind: &str, delivery: &str) -> Vec<StreamEvent> {
    with_delivery(
        stamp_test_events(vec![
            body(
                kind,
                json!({"sequence":0,"turnId":"turn_0","code":"LOCAL","message":"Local failure"}),
            ),
            waiting(),
        ]),
        delivery,
    )
    .iter()
    .map(|event| renamed(event, delivery))
    .collect()
}

fn failed_text(store: &Store) -> Vec<String> {
    store
        .snapshot()
        .data
        .messages
        .iter()
        .filter(|message| message.metadata.status == Some(MessageStatus::Failed))
        .flat_map(|message| {
            message.parts.iter().filter_map(|part| match part {
                EveMessagePart::Text { text, .. } => Some(text.clone()),
                _ => None,
            })
        })
        .collect()
}

async fn later_distinct_message(mock: &Arc<MockFetch>, store: &Store, live: &Controlled) {
    mock.resolve(Method::Post, started_response("delivery-c"));
    let events = with_delivery(
        stamp_test_events(vec![
            turn_started(1, "turn_1"),
            received("Later distinct C", 1, "turn_1"),
            completed("C completed", 1, 0, "turn_1"),
            waiting(),
        ]),
        "delivery-c",
    )
    .iter()
    .map(|event| renamed(event, "later-c"))
    .collect::<Vec<_>>();
    let before = mock.of(Method::Post).len();
    let sending = send(store, "Later distinct C");
    wait_for("later distinct POST on the retained live source", || {
        mock.of(Method::Post).len() == before + 1
    })
    .await;
    for event in &events {
        live.emit(event);
    }
    settle(sending).await.unwrap();
    assert_eq!(
        mock.of(Method::Get).len(),
        1,
        "ordinary follow-up retains the owned live stream"
    );
    assert!(store.snapshot().data.messages.iter().any(|message| {
        message.metadata.status == Some(MessageStatus::Complete)
            && message.parts.iter().any(
                |part| matches!(part,EveMessagePart::Text{text,..} if text=="Later distinct C"),
            )
    }));
}

#[tokio::test]
async fn named_unread_terminal_fails_original_text_and_later_submission_keeps_its_identity() {
    for optimistic in [true, false] {
        for kind in ["turn.cancelled", "turn.failed"] {
            let mock = MockFetch::new();
            let (live, live_response) = Controlled::new(None);
            mock.resolve(Method::Post, started_response("delivery-a"));
            mock.resolve(Method::Get, live_response);
            let store = create_store(
                &mock,
                EveAgentStoreInit {
                    optimistic,
                    ..Default::default()
                },
            );
            let sending = send(&store, "Original unread A");
            wait_for("response reader", || mock.of(Method::Get).len() == 1).await;
            let events = ended(kind, "delivery-a");
            for event in &events {
                live.emit(event);
            }
            settle(sending).await.unwrap();
            assert_eq!(failed_text(&store), vec!["Original unread A"]);
            assert!(
                store
                    .snapshot()
                    .events
                    .iter()
                    .all(|event| !matches!(event.body, StreamEventBody::MessageReceived(_)))
            );
            later_distinct_message(&mock, &store, &live).await;
            assert_eq!(failed_text(&store), vec!["Original unread A"]);
            store.reset();
            live.close();
        }
    }
}

#[tokio::test]
async fn pre_post_receipt_terminal_settles_the_unread_follow_up_after_exact_late_correlation() {
    for optimistic in [true, false] {
        for kind in ["turn.cancelled", "turn.failed"] {
            let mock = MockFetch::new();
            let (live, live_response) = Controlled::new(Some(1));
            let initial = stamp_test_events(vec![
                turn_started(0, "turn_0"),
                received("Already read A", 0, "turn_0"),
            ]);
            for event in &initial {
                live.emit(&renamed(event, "initial-a"));
            }
            mock.resolve(Method::Get, live_response);
            let receipt = mock.deferred(Method::Post);
            let store = create_store(
                &mock,
                EveAgentStoreInit {
                    optimistic,
                    ..attached("session_1", 0)
                },
            );
            let resuming = store.resume();
            wait_for("resumed streaming owner", || {
                status(&store) == EveAgentStoreStatus::Streaming
            })
            .await;
            let follow_up = send_with(&store, "Unread follow-up B", steer());
            wait_for("accepted POST still awaiting its receipt", || {
                mock.of(Method::Post).len() == 1
            })
            .await;
            let events = ended(kind, "delivery-b");
            for event in &events {
                live.emit(event);
            }
            wait_for("terminal preceding POST receipt", || {
                store.snapshot().events.contains(&events[0])
            })
            .await;
            assert!(
                !follow_up.is_finished(),
                "cannot correlate an unknown receipt by timing/text"
            );
            assert!(failed_text(&store).is_empty());
            assert!(receipt.send(started_response("delivery-b")).is_ok());
            settle(follow_up).await.unwrap();
            within(resuming).await.unwrap();
            assert_eq!(failed_text(&store), vec!["Unread follow-up B"]);
            assert_eq!(
                store
                    .snapshot()
                    .events
                    .iter()
                    .filter(|event| *event == &events[0])
                    .count(),
                1
            );
            later_distinct_message(&mock, &store, &live).await;
            assert_eq!(failed_text(&store), vec!["Unread follow-up B"]);
            store.reset();
            live.close();
        }
    }
}
