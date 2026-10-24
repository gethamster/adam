//! Provider tool-content metadata remains lossless across existing history tags.
use adam_protocol::ToolResultOutput;
use serde_json::{Value, json};

#[test]
fn optional_content_metadata_survives_existing_wire_tags() {
    let value = json!({"type":"content","value":[
        {"type":"text","text":"Screenshot","providerOptions":{"openaiCompatible":{"cache_control":{"type":"ephemeral"}}}},
        {"type":"file","data":{"type":"url","url":"https://example.com/image.webp"},"mediaType":"image/webp","providerOptions":{"deepseek":{"imageDetail":"low"}}}
    ]});
    let typed: ToolResultOutput = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(&typed).unwrap(), value);
    let restored: ToolResultOutput =
        serde_json::from_str(&serde_json::to_string(&typed).unwrap()).unwrap();
    assert_eq!(restored, typed);
}

#[test]
fn old_content_omits_absent_optional_metadata_and_unknown_kinds_stay_rejected() {
    for value in [
        json!({"type":"content","value":[{"type":"text","text":"old"}]}),
        json!({"type":"content","value":[{"type":"file","data":{"type":"reference","reference":{"deepseek":"file-1"}},"mediaType":"image/png"}]}),
    ] {
        let parsed: ToolResultOutput = serde_json::from_value(value.clone()).unwrap();
        let actual: Value = serde_json::to_value(parsed).unwrap();
        assert_eq!(actual, value);
    }
    assert!(
        serde_json::from_value::<ToolResultOutput>(
            json!({"type":"content","value":[{"type":"custom","value":"unqualified"}]})
        )
        .is_err()
    );
}
