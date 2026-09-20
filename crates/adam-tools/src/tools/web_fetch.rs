//! The `web_fetch` tool (`tools/provided/web-fetch.ts`).

use std::sync::Arc;

use adam_definitions::tool::{ToolDefinition, ToolLabel, ToolOutcome};

use crate::schema::{
    boolean, described, number, optional, required, schema_object, strict_object, string,
    string_enum,
};
use crate::tool_label::tool_label;
use crate::web_fetch::{WebFetchInput, execute_web_fetch_tool};
use crate::{parse_input, to_output};

pub fn web_fetch_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        optional(
            "format",
            described(
                string_enum(&["markdown", "text", "html"]),
                "The format to return the content in (text, markdown, or html). HTML responses are automatically converted to the requested format. Defaults to \"markdown\".",
            ),
        ),
        optional(
            "timeout",
            described(
                number(),
                "Optional timeout in seconds. Defaults to 30, max 120.",
            ),
        ),
        required(
            "url",
            described(
                string(),
                "The fully-formed URL to fetch content from. Must start with https://.",
            ),
        ),
    ]))
}

pub fn web_fetch_output_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[
        required("content", string()),
        required("contentType", string()),
        required("truncated", boolean()),
        required("url", string()),
    ]))
}

pub const WEB_FETCH_DESCRIPTION: &str = "Fetch a webpage and return its content in the requested format. Use this to retrieve and analyze content from URLs.\n\nUsage notes:\n- The URL must be a fully-formed valid URL starting with https://\n- HTML responses are automatically converted to markdown or plain text based on the requested format\n- Format options: \"markdown\" (default), \"text\", or \"html\"\n- Default timeout is 30 seconds (max 120 seconds)\n- Maximum response size is 5 MB; content is further capped at the shared tool-output budget (50 KB / 2000 lines)\n- This tool is read-only and does not modify any files";

/// The framework `web_fetch` tool definition.
pub fn web_fetch() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        WEB_FETCH_DESCRIPTION,
        web_fetch_input_schema(),
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: WebFetchInput = parse_input(input)?;
                let result = execute_web_fetch_tool(&input, Some(ctx.abort().clone())).await?;
                Ok(ToolOutcome::Value(to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(web_fetch_output_schema());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| tool_label("Fetch", input.get("url")))),
        ..Default::default()
    });
    definition
}
