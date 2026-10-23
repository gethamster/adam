//! Pinned prepareResponsesTools allowedTools semantics, including source warning fallbacks.
use adam_model::providers::OpenAiResponsesModel;
use adam_model::{ModelRequest, ToolChoice};
use serde_json::{Value, json};

fn function(name: &str, options: Value) -> Value {
    json!({"type":"function","name":name,"input_schema":{"type":"object"},"provider_options":{"openai":options}})
}
fn provider(name: &str, id: &str, args: Value) -> Value {
    json!({"type":"provider","name":name,"id":id,"args":args})
}
fn request(tools: Value, allowed: Value) -> ModelRequest {
    let mut request = ModelRequest::new(vec![]);
    request.tools = serde_json::from_value(tools).unwrap();
    request.provider_options =
        serde_json::from_value(json!({"openai":{"allowedTools":allowed}})).unwrap();
    request
}
fn body(request: &ModelRequest) -> Result<adam_protocol::JsonObject, String> {
    OpenAiResponsesModel::new("gpt-6-astra", "fixture")
        .build_body(request)
        .map_err(|error| error.to_string())
}

#[test]
fn allowed_selection_retains_tools_and_overrides_forced_omitted_choice() {
    for mode in [None, Some("required")] {
        let mut allowed = json!({"toolNames":["search","list_issues","search"]});
        if let Some(mode) = mode {
            allowed["mode"] = json!(mode);
        }
        let mut request = request(
            json!([
                function("search", json!({})),
                function("list_issues", json!({"omitFromRequestTools":true}))
            ]),
            allowed,
        );
        request.tool_choice = Some(ToolChoice::Tool {
            tool_name: "list_issues".into(),
        });
        let wire = body(&request).unwrap();
        assert_eq!(wire["tools"].as_array().unwrap().len(), 1);
        assert_eq!(
            wire["tool_choice"],
            json!({"type":"allowed_tools","mode":mode.unwrap_or("auto"),"tools":[{"type":"function","name":"search"},{"type":"function","name":"search"}]})
        );
        assert!(!wire.contains_key("allowedTools"));
    }
}

#[test]
fn aliases_prefer_direct_names_and_preserve_duplicate_order() {
    let request = request(
        json!([
            function("web_search", json!({})),
            provider("search", "openai.web_search", json!({}))
        ]),
        json!({"toolNames":["search","web_search","search","typo_tool"]}),
    );
    let wire = body(&request).unwrap();
    assert_eq!(
        wire["tool_choice"],
        json!({"type":"allowed_tools","mode":"auto","tools":[{"type":"web_search"},{"type":"function","name":"web_search"},{"type":"web_search"},{"type":"function","name":"typo_tool"}]})
    );
}

#[test]
fn ambiguous_alias_is_dropped_but_distinct_mcp_server_name_is_resolved() {
    let tools = json!([
        function("plain", json!({})),
        provider(
            "alpha",
            "openai.mcp",
            json!({"serverLabel":"alpha","serverUrl":"https://alpha.example/mcp"})
        ),
        provider(
            "beta",
            "openai.mcp",
            json!({"serverLabel":"beta","serverUrl":"https://beta.example/mcp"})
        )
    ]);
    let wire = body(&request(tools, json!({"toolNames":["plain","mcp","beta"]}))).unwrap();
    assert_eq!(
        wire["tool_choice"],
        json!({"type":"allowed_tools","mode":"auto","tools":[{"type":"function","name":"plain"},{"type":"mcp","server_label":"beta"}]})
    );
}

#[test]
fn unsupported_entries_drop_and_all_dropped_is_an_error() {
    let tools = json!([
        function("plain", json!({})),
        function("deferred", json!({"deferLoading":true})),
        function(
            "namespaced",
            json!({"namespace":{"name":"crm","description":"CRM"}})
        ),
        provider("search", "openai.tool_search", json!({}))
    ]);
    let wire = body(&request(
        tools.clone(),
        json!({"toolNames":["plain","deferred","namespaced","tool_search"]}),
    ))
    .unwrap();
    assert_eq!(
        wire["tool_choice"]["tools"],
        json!([{"type":"function","name":"plain"}])
    );
    assert!(
        body(&request(
            tools,
            json!({"toolNames":["deferred","namespaced","search"]})
        ))
        .is_err()
    );
}

#[test]
fn invalid_allowed_options_fail_even_without_tools() {
    for value in [
        Value::Null,
        json!({}),
        json!({"toolNames":[]}),
        json!({"toolNames":[1]}),
        json!({"toolNames":["x"],"mode":null}),
        json!({"toolNames":["x"],"mode":"none"}),
    ] {
        assert!(body(&request(json!([]), value.clone())).is_err(), "{value}");
    }
    let wire = body(&request(
        json!([]),
        json!({"toolNames":["unknown"],"ignored":true}),
    ))
    .unwrap();
    assert!(!wire.contains_key("tools"));
    assert!(!wire.contains_key("tool_choice"));
    assert!(!wire.contains_key("allowedTools"));
}
