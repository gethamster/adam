//! Source tool outputs cross the actual authored-output normalization boundary.
use adam_harness::tool_model_output::normalize_tool_model_output;
use serde_json::json;

#[test]
fn url_and_metadata_survive_the_owning_tool_output_normalizer() {
    let output = json!({"type":"content","value":[
        {"type":"text","text":"Screenshot","providerOptions":{"openaiCompatible":{"extra":"text-meta"}}},
        {"type":"file","data":{"type":"url","url":"https://example.com/image.webp"},"mediaType":"image/webp","filename":"screen.webp","providerOptions":{"deepseek":{"imageDetail":"low"}}}
    ]});
    let normalized = normalize_tool_model_output(&output, Some("call-1"), "inspectImage").unwrap();
    assert_eq!(serde_json::to_value(&normalized).unwrap(), output);
    let restored: adam_protocol::ToolResultOutput =
        serde_json::from_str(&serde_json::to_string(&normalized).unwrap()).unwrap();
    assert_eq!(restored, normalized);
}

#[test]
fn malformed_content_metadata_and_file_sources_fail_at_the_normalizer() {
    for value in [
        json!({"type":"text","text":"bad","providerOptions":false}),
        json!({"type":"file","mediaType":"image/png","data":{"type":"url","url":12}}),
        json!({"type":"file","mediaType":"image/png","data":{"type":"text","text":"opaque"}}),
    ] {
        let output = json!({"type":"content","value":[value]});
        assert!(normalize_tool_model_output(&output, Some("call-1"), "inspectImage").is_err());
    }
}

#[test]
fn compaction_stubs_every_legacy_file_without_carrying_attachment_metadata() {
    use adam_harness::compaction_prompt::stub_content_output_file_parts;
    use adam_protocol::ToolResultOutput;

    let output: ToolResultOutput = serde_json::from_value(json!({"type":"content","value":[
        {"type":"text","text":"Keep this","providerOptions":{"openaiCompatible":{"marker":"text-meta"}}},
        {"type":"media","data":"private-media","mediaType":"image/png","providerOptions":{"deepseek":{"imageDetail":"low"}}},
        {"type":"file-data","data":"private-file","mediaType":"application/pdf","filename":"report.pdf","providerOptions":{"openaiCompatible":{"fileId":"private-file-id"}}},
        {"type":"file","data":{"type":"url","url":"https://example.com/private.png"},"mediaType":"image/png","filename":"screen.png","providerOptions":{"deepseek":{"fileId":"private-image-id"}}}
    ]})).unwrap();
    let result = stub_content_output_file_parts(&output);
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({"type":"content","value":[
            {"type":"text","text":"Keep this","providerOptions":{"openaiCompatible":{"marker":"text-meta"}}},
            {"type":"text","text":"Attached file attachment (image/png)"},
            {"type":"text","text":"Attached file report.pdf (application/pdf)"},
            {"type":"text","text":"Attached file screen.png (image/png)"}
        ]})
    );
    let serialized = serde_json::to_string(&result).unwrap();
    assert!(!serialized.contains("private"));
    let text_only: ToolResultOutput = serde_json::from_value(json!({"type":"content","value":[
        {"type":"text","text":"unchanged","providerOptions":{"deepseek":{"marker":"preserved"}}}
    ]}))
    .unwrap();
    assert_eq!(stub_content_output_file_parts(&text_only), text_only);
    let non_content = ToolResultOutput::Text {
        value: "unchanged".into(),
    };
    assert_eq!(stub_content_output_file_parts(&non_content), non_content);
}
