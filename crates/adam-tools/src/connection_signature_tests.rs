use super::*;
use serde_json::json;
fn signature(schema: serde_json::Value, output: Option<serde_json::Value>) -> String {
    render_tool_signature(&ConnectionToolMetadata {
        name: "list_issues".into(),
        description: String::new(),
        input_schema: serde_json::from_value(schema).unwrap(),
        output_schema: output.map(|o| serde_json::from_value(o).unwrap()),
        annotations: None,
    })
}
#[test]
fn preserves_required_optional_fields_output_types_and_constraints() {
    assert_eq!(
        signature(
            json!({"type":"object","properties":{"teamId":{"type":"string"},"first":{"type":"integer","maximum":50}},"required":["teamId"]}),
            Some(json!({"type":"array","items":{"type":"string"}}))
        ),
        "list_issues(input: { teamId: string; first?: number /* maximum: 50 */ }): Promise<string[]>"
    );
}
#[test]
fn renders_nested_unions_literals_and_additional_properties() {
    let text = signature(
        json!({"type":"object","properties":{"odd-name":{"enum":["open","closed"]},"id":{"anyOf":[{"type":"string"},{"type":"null"}]}},"additionalProperties":{"type":"boolean"}}),
        None,
    );
    assert_eq!(
        text,
        "list_issues(input: { \"odd-name\"?: \"open\" | \"closed\"; id?: string | null; [key: string]: boolean }): Promise<unknown>"
    );
}
#[test]
fn resolves_local_refs_and_stops_recursive_or_remote_refs() {
    let text = signature(
        json!({"type":"object","properties":{"owner":{"$ref":"#/$defs/owner"},"external":{"$ref":"https://untrusted.invalid/schema"}},"$defs":{"owner":{"type":"object","properties":{"parent":{"$ref":"#/$defs/owner"}}}}}),
        None,
    );
    assert_eq!(
        text,
        "list_issues(input: { owner?: { parent?: unknown }; external?: unknown }): Promise<unknown>"
    );
}
#[test]
fn comments_cannot_break_out_or_create_unbounded_model_context() {
    let text = signature(
        json!({"type":"object","properties":{"x":{"type":"string","description":"hello */ injected\ntext","pattern":"ab*/cd"}}}),
        None,
    );
    assert!(text.contains("hello * / injected text"));
    assert!(text.contains("pattern: \"ab* /cd\""));
    let text = signature(
        json!({"type":"object","properties":{"x":{"const":"x".repeat(20000)}}}),
        None,
    );
    assert!(text.len() <= 4000);
}

#[test]
fn primitive_and_composition_branches_follow_the_source_contract() {
    for (schema, expected) in [
        (json!({"type":"boolean"}), "boolean"),
        (json!({"type":"number"}), "number"),
        (json!({"type":"integer"}), "number"),
        (json!({"type":["string","null","string"]}), "string | null"),
        (json!({"type":"unrecognized"}), "unknown"),
        (json!({"enum":[]}), "never"),
        (json!({"const":42}), "42"),
        (
            json!({"oneOf":[{"type":"string"},{"type":"number"}]}),
            "string | number",
        ),
        (
            json!({"allOf":[{"type":"string"},{"type":"number"}]}),
            "string & number",
        ),
        (
            json!({"items":{"type":["string","null"]}}),
            "(string | null)[]",
        ),
        (json!({"additionalProperties":false}), "{}"),
        (json!({"type":"object"}), "Record<string, unknown>"),
        (json!({}), "unknown"),
    ] {
        assert_eq!(
            signature(schema, None),
            format!("list_issues(input: {expected}): Promise<unknown>")
        );
    }
}

#[test]
fn ref_pointer_escaping_and_pathological_schema_work_stay_bounded() {
    let schema = json!({"properties":{"value":{"$ref":"#/$defs/a~1b~0c"}},"$defs":{"a/b~c":{"type":"boolean"}}});
    assert_eq!(
        signature(schema, None),
        "list_issues(input: { value?: boolean }): Promise<unknown>"
    );
    let mut schema = json!({"type":"string"});
    for _ in 0..20 {
        schema = json!({"type":"array","items":schema});
    }
    assert!(signature(schema, None).contains("unknown"));
    let props: serde_json::Map<_, _> = (0..2000)
        .map(|i| (format!("long_property_{i}"), json!({"type":"string"})))
        .collect();
    assert!(signature(json!({"properties":props}), None).len() <= 4000);
    let unicode = json!({"properties":{"📦":{"type":"string","description":"界".repeat(10000)}}});
    assert!(signature(unicode, None).len() <= 4000);
}
