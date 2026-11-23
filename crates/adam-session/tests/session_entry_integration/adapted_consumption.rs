//! Native consumption follows the adapter's actual input selection.
use super::*;
use adam_channel::adapter::{AdapterBehavior, default_deliver_result};
use adam_channel::delivery::SessionLineReadOptions;
use adam_channel::session::{SessionSendOptions, create_session};
use adam_protocol::{DeliveryOutcome, StepInput};

const KIND: &str = "native-adapted-consumption";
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
        first.result::<Value>(Default::default()).await.unwrap(),
        original
    );
}

#[tokio::test]
async fn dropped_adapter_input_never_consumes_or_starts_a_turn_and_next_message_works() {
    Box::pin(check_native()).await;
}
