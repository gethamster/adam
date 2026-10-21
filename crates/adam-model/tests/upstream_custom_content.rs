//! Durable ordered custom content required by Anthropic #21736/#21979.
#![allow(clippy::result_large_err)]
use adam_model::{GeneratedPart, ModelStreamPart};
use adam_protocol::ModelMessage;
use serde_json::json;

#[tokio::test]
async fn collects_custom_boundaries_in_encounter_order_without_changing_terminal_usage() {
    let values = [
        json!({"type":"reasoning-start","id":"one"}),
        json!({"type":"reasoning-delta","id":"one","delta":"signed"}),
        json!({"type":"reasoning-end","id":"one","provider_metadata":{"anthropic":{"signature":"first"}}}),
        json!({"type":"custom","kind":"anthropic.fallback","provider_metadata":{"anthropic":{"type":"fallback","from":{"model":"first"},"to":{"model":"second"}}}}),
        json!({"type":"custom","kind":"future.opaque","provider_metadata":{"future":{"value":[1,2]}}}),
        json!({"type":"finish","finish_reason":"stop","usage":adam_model::ModelUsage { input_tokens: 7, output_tokens: 3, ..Default::default() }}),
    ];
    let parts: Vec<Result<ModelStreamPart, _>> = values
        .into_iter()
        .map(|v| Ok(serde_json::from_value(v).unwrap()))
        .collect();
    let result = adam_model::model::collect_stream(Box::pin(futures::stream::iter(parts)))
        .await
        .unwrap();
    assert_eq!(result.content.len(), 3);
    assert!(matches!(result.content[0], GeneratedPart::Reasoning { .. }));
    assert_eq!(
        serde_json::to_value(&result.content[1]).unwrap()["kind"],
        "anthropic.fallback"
    );
    assert_eq!(
        serde_json::to_value(&result.content[2]).unwrap()["kind"],
        "future.opaque"
    );
    assert_eq!(result.usage.input_tokens, 7);
    assert_eq!(result.usage.output_tokens, 3);
}

#[test]
fn durable_custom_preserves_unknown_kind_metadata_and_loads_old_history() {
    let wire = json!({"role":"assistant","content":[{"type":"text","text":"old"},{"type":"custom","kind":"future.opaque","providerOptions":{"future":{"value":[1,null,true]}}}]});
    let message: ModelMessage = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(message).unwrap(), wire);
    let old = json!({"role":"assistant","content":[{"type":"reasoning","text":"old","providerOptions":{"anthropic":{"signature":"sig"}}}]});
    assert_eq!(
        serde_json::to_value(serde_json::from_value::<ModelMessage>(old.clone()).unwrap()).unwrap(),
        old
    );
}
