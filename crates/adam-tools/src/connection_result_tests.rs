use super::*;
use adam_definitions::tool::ToolModelOutputPart;
use serde_json::json;
fn tool(typed: bool) -> ConnectionToolMetadata {
    ConnectionToolMetadata {
        name: "t".into(),
        description: String::new(),
        input_schema: Default::default(),
        output_schema: typed.then(|| serde_json::from_value(json!({"type":"string"})).unwrap()),
        annotations: None,
    }
}
#[test]
fn extracts_structured_or_json_text_but_honors_declared_output_schema() {
    let raw =
        json!({"content":[{"type":"text","text":"{\"a\":1}"}],"_meta":{"private":"not-output"}});
    assert_eq!(
        to_connection_tool_result(ConnectionProtocol::Mcp, &tool(false), &raw).unwrap(),
        json!({"a":1})
    );
    assert_eq!(
        to_connection_tool_result(ConnectionProtocol::Mcp, &tool(true), &raw).unwrap(),
        "{\"a\":1}"
    );
    let raw = json!({"content":[{"type":"text","text":"fallback"}],"structuredContent":{"rows":[1]},"_meta":{"private":"not-output"}});
    assert_eq!(
        to_connection_tool_result(ConnectionProtocol::Mcp, &tool(false), &raw).unwrap(),
        json!({"rows":[1]})
    );
}
#[test]
fn reports_text_then_structured_then_generic_errors() {
    for (raw, expected) in [
        (
            json!({"isError":true,"content":[{"type":"text","text":"busy"}],"structuredContent":{"other":1}}),
            "busy",
        ),
        (
            json!({"isError":true,"content":[],"structuredContent":{"code":"busy"}}),
            "{\"code\":\"busy\"}",
        ),
        (
            json!({"isError":true,"content":[]}),
            "The tool reported an error.",
        ),
    ] {
        assert_eq!(
            to_connection_tool_result(ConnectionProtocol::Mcp, &tool(false), &raw).unwrap_err(),
            expected
        );
    }
}
#[test]
fn openapi_and_nonobject_results_pass_through() {
    let raw = json!({"status":200,"statusText":"OK","body":{"isError":true}});
    assert_eq!(
        to_connection_tool_result(ConnectionProtocol::OpenApi, &tool(false), &raw).unwrap(),
        raw
    );
    assert_eq!(
        to_connection_tool_result(ConnectionProtocol::Mcp, &tool(false), &json!(42)).unwrap(),
        42
    );
}
#[test]
fn nontext_content_wins_over_a_structured_copy_and_projects_resource_and_audio_parts() {
    let blocks = json!([
        {"type":"resource","resource":{"uri":"file:///a.pdf","mimeType":"application/pdf","blob":"UERG"}},
        {"type":"resource","resource":{"uri":"file:///notes.txt","text":"hello"}},
        {"type":"resource_link","name":"report","uri":"https://example.com/r"},
        {"type":"audio","data":"AAAA","mimeType":"audio/wav"}
    ]);
    let raw = json!({"content":blocks,"structuredContent":{"unused":true}});
    assert_eq!(
        to_connection_tool_result(ConnectionProtocol::Mcp, &tool(false), &raw).unwrap(),
        blocks
    );
    assert_eq!(
        connection_tool_model_output(&blocks),
        ToolModelOutput::content(vec![
            ToolModelOutputPart::file("UERG", "application/pdf", Some("file:///a.pdf".into())),
            ToolModelOutputPart::text("file:///notes.txt\nhello"),
            ToolModelOutputPart::text("Resource link: report https://example.com/r"),
            ToolModelOutputPart::file("AAAA", "audio/wav", None),
        ])
    );
}
#[test]
fn ordinary_arrays_and_malformed_json_remain_data_and_text() {
    assert_eq!(
        connection_tool_model_output(&json!([{"type":"invoice","id":1}])),
        ToolModelOutput::json(json!([{"type":"invoice","id":1}]))
    );
    assert_eq!(
        to_connection_tool_result(
            ConnectionProtocol::Mcp,
            &tool(false),
            &json!({"content":[{"type":"text","text":"{not json"}]})
        )
        .unwrap(),
        "{not json"
    );
}

#[test]
fn text_strings_and_invalid_resource_parts_always_produce_allowed_native_output() {
    assert_eq!(
        connection_tool_model_output(&json!("hello")),
        ToolModelOutput::text("hello")
    );
    assert_eq!(
        connection_tool_model_output(&json!([{"type":"resource"}])),
        ToolModelOutput::text("")
    );
    assert_eq!(
        connection_tool_model_output(&json!([{"type":"image","data":"AAAA","mimeType":""}])),
        ToolModelOutput::text("")
    );
    assert_eq!(
        connection_tool_model_output(&json!([{"type":"resource","resource":{"blob":"UERG"}}])),
        ToolModelOutput::content(vec![ToolModelOutputPart::file(
            "UERG",
            "application/octet-stream",
            None
        )])
    );
}
