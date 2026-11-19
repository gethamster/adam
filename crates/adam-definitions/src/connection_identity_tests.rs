//! Eve #4745 fallback identity and retained explicit legacy/source identity paths.
use super::*;
use crate::tool_result::{
    DefinitionSourceEntry, register_definition_source, stamp_definition_key, tool_result_from,
};
use adam_protocol::RuntimeActionResult;
use serde_json::json;

fn mcp(url: &str, description: &str) -> ConnectionDefinition {
    ConnectionDefinition::Mcp(McpClientConnectionDefinition {
        url: url.into(),
        description: description.into(),
        protocol_version_discovery: None,
        forward_principal: None,
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
fn openapi(base: Option<&str>, description: &str) -> ConnectionDefinition {
    ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
        base_url: base.map(str::to_owned),
        description: description.into(),
        spec: OpenApiSpecSource::Url("https://spec.example.test/openapi.json".into()),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: None,
    })
}
fn result(name: &str) -> RuntimeActionResult {
    serde_json::from_value(json!({"callId":"persisted-call","kind":"tool-result","output":{"ok":true},"toolName":name})).unwrap()
}

#[test]
fn fallback_identity_uses_url_and_description_for_both_protocols() {
    for define in [
        mcp as fn(&str, &str) -> ConnectionDefinition,
        |url, description| openapi(Some(url), description),
    ] {
        let first = define("https://identity-shared.example.test", "Jira");
        let second = define("https://identity-shared.example.test", "Confluence");
        assert_ne!(first.definition_key(), second.definition_key());
        assert_eq!(
            first.definition_key().0,
            r#"connection:["https://identity-shared.example.test","Jira"]"#
        );
    }
    assert_eq!(
        openapi(None, "Spec-only API").definition_key().0,
        r#"connection:["","Spec-only API"]"#
    );
    let quoted = mcp(
        "https://identity.example.test/\"",
        "description\nwith \"quotes\"",
    );
    assert_eq!(
        quoted.definition_key().0,
        format!(
            "connection:{}",
            json!([
                "https://identity.example.test/\"",
                "description\nwith \"quotes\""
            ])
        )
    );
}

#[test]
fn copied_same_host_definitions_narrow_only_their_own_results_without_conflict() {
    for (prefix, definitions) in [
        (
            "mcp",
            [
                mcp("https://identity-mcp-copy.example.test", "Jira"),
                mcp("https://identity-mcp-copy.example.test", "Confluence"),
            ],
        ),
        (
            "api",
            [
                openapi(Some("https://identity-api-copy.example.test"), "Jira"),
                openapi(Some("https://identity-api-copy.example.test"), "Confluence"),
            ],
        ),
    ] {
        for (suffix, loaded) in ["jira", "confluence"].into_iter().zip(&definitions) {
            let name = format!("{prefix}_{suffix}");
            assert!(
                register_definition_source(
                    &loaded.definition_key().0,
                    DefinitionSourceEntry::connection(name, None)
                )
                .is_none()
            );
        }
        let copy = definitions[0].clone();
        let name = format!("{prefix}_jira__getIssue");
        let matched = tool_result_from(&result(&name), &copy).unwrap();
        assert_eq!(matched.connection_tool_name, "getIssue");
        assert_eq!(matched.call_id, "persisted-call");
        assert_eq!(matched.output, json!({"ok":true}));
        assert!(
            tool_result_from(&result(&format!("{prefix}_confluence__getPage")), &copy).is_none()
        );
    }
    let loaded = openapi(None, "Identity spec-only unique API");
    assert!(
        register_definition_source(
            &loaded.definition_key().0,
            DefinitionSourceEntry::connection("identity_spec_only", None)
        )
        .is_none()
    );
    assert_eq!(
        tool_result_from(&result("identity_spec_only__list"), &loaded.clone())
            .unwrap()
            .connection_tool_name,
        "list"
    );
}

#[test]
fn explicit_legacy_and_source_stamps_still_narrow_historical_result_wire() {
    let url = "https://identity-legacy.example.test";
    let legacy = DefinitionKey::connection(url);
    assert_eq!(legacy.0, "connection:https://identity-legacy.example.test");
    for key in [
        legacy.0,
        "connection-source:identity-preserved-source".into(),
    ] {
        assert!(
            register_definition_source(
                &key,
                DefinitionSourceEntry::connection("identity_legacy", None)
            )
            .is_none()
        );
        let stamped = stamp_definition_key(mcp(url, "New descriptive fallback"), key);
        let stored = serde_json::to_vec(&result("identity_legacy__search")).unwrap();
        let restored: RuntimeActionResult = serde_json::from_slice(&stored).unwrap();
        assert_eq!(
            tool_result_from(&restored, &stamped)
                .unwrap()
                .connection_tool_name,
            "search"
        );
        assert_eq!(serde_json::to_vec(&restored).unwrap(), stored);
    }
}

#[test]
fn identical_fallbacks_remain_ambiguous_and_source_stamps_remain_precise() {
    let loaded = mcp("https://identity-same-description.example.test", "Shared");
    let key = loaded.definition_key();
    assert!(
        register_definition_source(
            &key.0,
            DefinitionSourceEntry::connection("identity_first", None)
        )
        .is_none()
    );
    assert!(
        register_definition_source(
            &key.0,
            DefinitionSourceEntry::connection("identity_second", None)
        )
        .is_some()
    );
    assert!(tool_result_from(&result("identity_first__search"), &loaded.clone()).is_none());
    for name in ["identity_first", "identity_second"] {
        let source = format!("connection-source:{name}-precise");
        assert!(
            register_definition_source(&source, DefinitionSourceEntry::connection(name, None))
                .is_none()
        );
        let stamped = stamp_definition_key(loaded.clone(), source);
        assert_eq!(
            tool_result_from(&result(&format!("{name}__search")), &stamped)
                .unwrap()
                .connection_tool_name,
            "search"
        );
    }
}
