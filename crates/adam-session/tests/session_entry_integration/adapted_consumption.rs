//! Native consumption follows the adapter's actual input selection.
use super::*;
use adam_channel::adapter::{AdapterBehavior, default_deliver_result};
use adam_channel::delivery::SessionLineReadOptions;
use adam_channel::session::{SessionSendOptions, create_session};
use adam_protocol::{DeliveryOutcome, StepInput};

const KIND: &str = "native-adapted-consumption";

#[tokio::test]
async fn exact_history_records_use_the_real_modern_physical_namespace() {
    let h = harness().await;
    let admitted = h
        .runtime
        .create_delivery(run_input("exact record", "exact-history-record"))
        .await
        .unwrap();
    let id = admitted.receipt.session_id;
    drive(&h.engine, &id).await;
    assert!(
        h.runtime
            .has_session_publication_baseline(&id)
            .await
            .unwrap()
    );
    let tail = h.runtime.get_session_line_tail(&id).await.unwrap();
    assert!(tail >= 0);
    let mut lines = h
        .runtime
        .get_session_lines(&id, Default::default())
        .await
        .unwrap();
    for position in 0..=tail {
        let raw = lines.next().await.unwrap().unwrap();
        let expected: Value = serde_json::from_slice(&raw).unwrap();
        assert!(expected.get("facts").is_some());
        assert_eq!(
            h.runtime
                .get_session_history_record(&id, position as u64)
                .await
                .unwrap(),
            Some(expected)
        );
    }
    assert!(
        h.runtime
            .get_session_history_record(&id, tail as u64 + 1)
            .await
            .unwrap()
            .is_none()
    );
}
struct SelectiveDelivery;
impl AdapterBehavior for SelectiveDelivery {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        _ctx: &'a adam_channel::adapter_context::AdapterContext,
    ) -> adam_definitions::BoxFuture<'a, Result<Option<StepInput>, adam_definitions::BoxError>>
    {
        Box::pin(async move {
            if payload.message == Some(UserContent::text("drop before turn")) {
                Ok(None)
            } else if payload.message == Some(UserContent::text("project before turn")) {
                let mut input = default_deliver_result(payload).unwrap();
                input.message = Some(UserContent::Parts(vec![
                    adam_protocol::UserContentPart::Text {
                        text: "adapter-retained message".into(),
                        provider_options: None,
                    },
                    adam_protocol::UserContentPart::File {
                        data: adam_protocol::FileData::Bytes(b"private-inline-file".to_vec()),
                        filename: Some("fixture.txt".into()),
                        media_type: "text/plain".into(),
                        provider_options: None,
                    },
                ]));
                input.history = Some(vec![adam_protocol::SessionHistoryMessage {
                    id: Some("adapter-history".into()),
                    role: adam_protocol::SessionHistoryRole::Assistant,
                    text: "adapter-retained history".into(),
                }]);
                Ok(Some(input))
            } else {
                Ok(default_deliver_result(payload))
            }
        })
    }
}
pub(super) fn register_adapter() {
    let mut adapter = ChannelAdapter::bare(KIND);
    adapter.behavior = Arc::new(SelectiveDelivery);
    adam_runtime::compiled_agent_cache::register_framework_adapter(adapter);
}

async fn physical_facts(h: &Harness, id: &str) -> Vec<Value> {
    let tail = h.runtime.get_session_line_tail(id).await.unwrap();
    let stream = h
        .runtime
        .get_session_lines(
            id,
            SessionLineReadOptions {
                start_index: Some(0),
            },
        )
        .await
        .unwrap();
    let mut lines = Box::pin(stream);
    let mut facts = Vec::new();
    for _ in 0..=tail {
        let line = lines.next().await.unwrap().unwrap();
        let value: Value = serde_json::from_slice(&line).unwrap();
        facts.extend(value["facts"].as_array().unwrap().iter().cloned());
    }
    facts
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounded native fixture observation outside workflow execution"
)]
async fn check_native() {
    let h = harness().await;
    let mut input = run_input("drop before turn", "adapted-consumption");
    input.adapter = ChannelAdapter::bare(KIND);
    let admitted = h.runtime.create_delivery(input).await.unwrap();
    let id = admitted.receipt.session_id.clone();
    let first = adam_channel::delivery::create_delivery(admitted, h.runtime.clone()).unwrap();
    drive(&h.engine, &id).await;
    let original = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        first.result::<Value>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(original.outcome, DeliveryOutcome::Ignored);
    let before = physical_facts(&h, &id).await;
    assert!(before.iter().all(|f| f["type"] != "delivery.consumed"));
    assert!(before.iter().all(|f| f["type"] != "turn.started"));

    let session = create_session(id.clone(), h.runtime.clone(), Default::default());
    let dropped = session
        .send_delivery("drop before turn", SessionSendOptions::default())
        .await
        .unwrap();
    let next = session
        .send_delivery("accepted after drop", SessionSendOptions::default())
        .await
        .unwrap();
    drive(&h.engine, &id).await;
    let accepted = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        next.result::<Value>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(accepted.outcome, DeliveryOutcome::Handled);
    assert_eq!(
        accepted.reply.as_deref(),
        Some("You said: accepted after drop")
    );
    assert_eq!(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            dropped.result::<Value>(Default::default())
        )
        .await
        .unwrap()
        .unwrap()
        .outcome,
        DeliveryOutcome::Ignored
    );
    let after = physical_facts(&h, &id).await;
    let dropped_settlement = after
        .iter()
        .find(|f| {
            f["type"] == "delivery.settled"
                && f["data"]["deliveryId"] == dropped.receipt().delivery_id
        })
        .unwrap();
    assert!(dropped_settlement["data"].get("turnId").is_none());
    let consumed: Vec<_> = after
        .iter()
        .filter(|f| f["type"] == "delivery.consumed")
        .collect();
    assert_eq!(consumed.len(), 1);
    assert_eq!(
        consumed[0]["data"]["deliveryId"],
        next.receipt().delivery_id
    );
    assert_eq!(
        consumed[0]["data"]["parts"],
        json!([{"type":"text","text":"accepted after drop"}])
    );
    assert!(consumed[0]["data"].get("history").is_none());
    let started = after
        .iter()
        .position(|fact| fact["type"] == "turn.started")
        .unwrap();
    let consumed_position = after
        .iter()
        .position(|fact| fact["type"] == "delivery.consumed")
        .unwrap();
    assert!(
        started < consumed_position,
        "a public consumption must follow its owning turn start"
    );
    assert_eq!(
        first.result::<Value>(Default::default()).await.unwrap(),
        original
    );
}

#[tokio::test]
async fn dropped_adapter_input_never_consumes_or_starts_a_turn_and_next_message_works() {
    Box::pin(check_native()).await;
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native fixture observation outside workflow execution"
)]
async fn actual_adapter_content_owns_public_consumption_without_echoing_raw_history_or_file_bytes()
{
    let h = harness().await;
    let mut input = run_input("project before turn", "adapter-content");
    input.adapter = ChannelAdapter::bare(KIND);
    input.input.history = Some(vec![adam_protocol::SessionHistoryMessage {
        id: Some("raw-history".into()),
        role: adam_protocol::SessionHistoryRole::User,
        text: "raw history must not be echoed".into(),
    }]);
    let admitted = h.runtime.create_delivery(input).await.unwrap();
    let receipt = admitted.receipt.clone();
    let delivery = adam_channel::delivery::create_delivery(admitted, h.runtime.clone()).unwrap();
    drive(&h.engine, &receipt.session_id).await;
    let original = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        delivery.result::<Value>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(original.outcome, DeliveryOutcome::Handled);
    assert!(
        original
            .reply
            .as_deref()
            .unwrap()
            .contains("adapter-retained message")
    );
    let before = physical_facts(&h, &receipt.session_id).await;
    let consumed: Vec<_> = before
        .iter()
        .filter(|fact| fact["type"] == "delivery.consumed")
        .collect();
    assert_eq!(consumed.len(), 1);
    let fact = &consumed[0]["data"];
    assert_eq!(fact["deliveryId"], receipt.delivery_id);
    assert_eq!(
        fact["parts"],
        json!([{"type":"text","text":"adapter-retained message"},{"type":"file","mediaType":"text/plain","filename":"fixture.txt","size":19}])
    );
    assert_eq!(
        fact["history"],
        json!([{"id":"adapter-history","role":"assistant","text":"adapter-retained history"}])
    );
    assert!(
        !fact.to_string().contains("private-inline-file")
            && !fact.to_string().contains("raw history")
    );
    drive(&h.engine, &receipt.session_id).await;
    assert_eq!(
        delivery.result::<Value>(Default::default()).await.unwrap(),
        original
    );
    assert_eq!(physical_facts(&h, &receipt.session_id).await, before);
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native fixture observation outside workflow execution"
)]
async fn queued_adapter_content_stays_with_each_delivery_and_empty_history_is_omitted() {
    let h = harness().await;
    let mut input = run_input("drop before turn", "adapter-content-batch");
    input.adapter = ChannelAdapter::bare(KIND);
    let first = h.runtime.create_delivery(input).await.unwrap();
    let id = first.receipt.session_id.clone();
    drive(&h.engine, &id).await;
    let session = create_session(id.clone(), h.runtime.clone(), Default::default());
    let mut deliveries = Vec::new();
    for (index, message) in ["first retained", "second retained", "empty history"]
        .into_iter()
        .enumerate()
    {
        let history = if index == 2 {
            Vec::new()
        } else {
            vec![adam_protocol::SessionHistoryMessage {
                id: Some(format!("source-{index}")),
                role: adam_protocol::SessionHistoryRole::User,
                text: format!("imported-{index}"),
            }]
        };
        let delivery = session
            .send_delivery(
                message,
                SessionSendOptions {
                    history: Some(history.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        deliveries.push((delivery, message, history));
    }
    drive(&h.engine, &id).await;
    let before = physical_facts(&h, &id).await;
    let consumed: Vec<_> = before
        .iter()
        .filter(|fact| fact["type"] == "delivery.consumed")
        .collect();
    assert_eq!(consumed.len(), 3);
    for (delivery, message, history) in &deliveries {
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            delivery.result::<Value>(Default::default()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.outcome, DeliveryOutcome::Handled);
        let fact = &consumed
            .iter()
            .find(|fact| fact["data"]["deliveryId"] == delivery.receipt().delivery_id)
            .unwrap()["data"];
        assert_eq!(fact["parts"], json!([{"type":"text","text":message}]));
        if history.is_empty() {
            assert!(fact.get("history").is_none());
        } else {
            assert_eq!(fact["history"], serde_json::to_value(history).unwrap());
        }
    }
    drive(&h.engine, &id).await;
    assert_eq!(physical_facts(&h, &id).await, before);
}
