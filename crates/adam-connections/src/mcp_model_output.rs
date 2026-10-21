//! Native public entry point for MCP content-only model projection.
pub use adam_tools::connections::mcp_result_model_output;

#[cfg(test)]
use adam_definitions::tool::{ToolModelOutput, ToolModelOutputPart};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_empty_successful_result_passes_the_real_harness_normalizer() {
        let projected = mcp_result_model_output(&json!({"content":[], "isError":false}));
        adam_harness::tool_model_output::normalize_tool_model_output(
            &serde_json::to_value(projected).unwrap(),
            Some("empty-call"),
            "empty-tool",
        )
        .expect("an MCP tool may successfully return no content");
    }

    #[test]
    fn sends_content_once_without_the_protocol_or_structured_copy() {
        let raw = json!({"resultType":"complete", "_meta":{"private":"hidden"},
            "content":[{"type":"text","text":"one row"}], "structuredContent":{"rows":[1]}, "isError":false});
        assert_eq!(
            mcp_result_model_output(&raw),
            ToolModelOutput::content(vec![ToolModelOutputPart::text("one row")])
        );
        assert_eq!(raw["structuredContent"]["rows"], json!([1]));
        assert_eq!(raw["_meta"]["private"], "hidden");
    }

    #[test]
    fn preserves_failed_call_marker_and_image_files() {
        let raw = json!({"isError":true,"content":[{"type":"text","text":"failed"},{"type":"image","data":"aGVsbG8=","mimeType":"image/png"}]});
        assert_eq!(
            mcp_result_model_output(&raw),
            ToolModelOutput::content(vec![
                ToolModelOutputPart::text("Tool call failed:"),
                ToolModelOutputPart::text("failed"),
                ToolModelOutputPart::file("aGVsbG8=", "image/png", None)
            ])
        );
    }

    #[test]
    fn unknown_blocks_are_json_text_and_legacy_results_fall_back_to_json() {
        let resource = json!({"type":"resource_link","uri":"file:///report","name":"report"});
        assert_eq!(
            mcp_result_model_output(&json!({"content":[resource.clone()]})),
            ToolModelOutput::content(vec![ToolModelOutputPart::text(resource.to_string())])
        );
        let legacy = json!({"oldStructuredValue":42});
        assert_eq!(
            mcp_result_model_output(&legacy),
            ToolModelOutput::json(legacy)
        );
    }

    #[test]
    fn explicit_empty_content_never_exposes_client_only_structured_data() {
        assert_eq!(
            mcp_result_model_output(
                &json!({"content":[],"structuredContent":{"private":"client only"}})
            ),
            ToolModelOutput::text("")
        );
    }
}
