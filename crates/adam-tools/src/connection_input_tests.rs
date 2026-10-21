use super::*;
use serde_json::json;
fn tool(schema: JsonValue) -> ConnectionToolMetadata {
    ConnectionToolMetadata {
        name: "list_items".into(),
        description: String::new(),
        input_schema: serde_json::from_value(schema).unwrap(),
        output_schema: None,
        annotations: None,
    }
}
#[test]
fn rejects_invalid_input_before_a_remote_effect_and_reports_the_signature() {
    let tool = tool(
        json!({"type":"object","properties":{"page":{"type":"integer","minimum":1}},"required":["page"],"additionalProperties":false}),
    );
    for input in [
        json!({}),
        json!({"page":0}),
        json!({"page":"one"}),
        json!({"page":1,"extra":true}),
    ] {
        let message = validate_connection_input("catalog", &tool, &input)
            .unwrap_err()
            .to_string();
        assert!(message.contains("Invalid input"));
        assert!(message.contains("catalog"));
        assert!(message.contains("Signature:"));
    }
    assert_eq!(
        validate_connection_input("catalog", &tool, &json!({"page":1})).unwrap(),
        serde_json::from_value::<JsonObject>(json!({"page":1})).unwrap()
    );
}
#[test]
fn applies_local_ref_object_and_array_defaults_after_validation_without_mutation() {
    let schema = json!({"$defs":{"depth":{"default":2,"type":"integer"}},"type":"object","properties":{
        "filter":{"type":"object","properties":{"depth":{"$ref":"#/$defs/depth"}}},
        "limit":{"default":10,"type":"integer"},"query":{"default":null,"type":"string"},
        "rows":{"type":"array","items":{"type":"object","properties":{"n":{"default":1,"type":"integer"}}}},
        "tags":{"default":["a"],"type":"array"},"variant":{"anyOf":[{"type":"object","properties":{"mode":{"default":"a"}}}]}
    }});
    let tool = tool(schema);
    let input = json!({"filter":{},"rows":[{}, {"n":5}],"variant":{}});
    let original = input.clone();
    assert_eq!(
        JsonValue::Object(validate_connection_input("catalog", &tool, &input).unwrap()),
        json!({"filter":{"depth":2},"limit":10,"query":null,"rows":[{"n":1},{"n":5}],"tags":["a"],"variant":{}})
    );
    assert_eq!(input, original);
    let mut first = validate_connection_input("catalog", &tool, &json!({})).unwrap();
    first.insert("tags".into(), json!(["changed"]));
    assert_eq!(
        validate_connection_input("catalog", &tool, &json!({})).unwrap()["tags"],
        json!(["a"])
    );
}
#[test]
fn unsupported_schemas_pass_to_the_remote_authority_without_local_default_filling() {
    for schema in [
        json!({"type":"invalid-native-type"}),
        json!({"$ref":"#/missing"}),
        json!({"$ref":"https://127.0.0.1:1/private-schema"}),
        json!({"$ref":"file:///private-schema"}),
        json!({"type":"object","properties":{"a":{"type":"string","pattern":"["}}}),
    ] {
        let input = json!({"a":"value"});
        assert_eq!(
            JsonValue::Object(validate_connection_input("catalog", &tool(schema), &input).unwrap()),
            input
        );
    }
}
#[test]
fn defaults_do_not_satisfy_missing_required_fields_or_overwrite_explicit_null() {
    let schema = tool(
        json!({"type":"object","properties":{"id":{"type":"integer","default":1}},"required":["id"]}),
    );
    assert!(validate_connection_input("catalog", &schema, &json!({})).is_err());
    let schema = tool(json!({"properties":{"value":{"default":"fallback"}}}));
    assert_eq!(
        validate_connection_input("catalog", &schema, &json!({"value":null})).unwrap()["value"],
        JsonValue::Null
    );
    assert!(validate_connection_input("catalog", &schema, &json!([])).is_err());
}
#[test]
fn enforces_legacy_dependencies_and_tuple_items_with_modern_keywords() {
    let schema = tool(
        json!({"$defs":{"count":{"type":"integer"}},"dependencies":{"card":["billing_address"],"other":{"required":["name"]}},"properties":{"rows":{"type":"array","items":[{"$ref":"#/$defs/count"},{"type":"string"}],"additionalItems":false}}}),
    );
    for input in [
        json!({"card":"4242"}),
        json!({"other":true}),
        json!({"rows":["bad","ok"]}),
        json!({"rows":[1,"ok",true]}),
    ] {
        assert!(
            validate_connection_input("catalog", &schema, &input).is_err(),
            "accepted {input}"
        );
    }
    assert!(
        validate_connection_input(
            "catalog",
            &schema,
            &json!({"card":"4242","billing_address":"Main","other":true,"name":"n","rows":[1,"ok"]})
        )
        .is_ok()
    );
}
#[test]
fn format_is_annotation_and_boolean_exclusive_bounds_keep_their_meaning() {
    let schema = tool(
        json!({"properties":{"email":{"type":"string","format":"email"},"n":{"type":"number","minimum":1,"exclusiveMinimum":true},"inclusive":{"type":"number","minimum":1,"exclusiveMinimum":false}}}),
    );
    assert!(
        validate_connection_input(
            "catalog",
            &schema,
            &json!({"email":"not an email","n":2,"inclusive":1})
        )
        .is_ok()
    );
    assert!(validate_connection_input("catalog", &schema, &json!({"n":1})).is_err());
}
