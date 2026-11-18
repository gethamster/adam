//! The previous closed execution field must reject new completion policy in every old reader.
use adam_context::dynamic_tool_metadata::{CurrentDynamicToolMetadata, DynamicToolExecution};
use serde_json::{Value, json};

// Frozen prior reader shapes. These are test-only decoders, not runtime migration support.
#[allow(dead_code)]
mod previous_reader {
    use adam_context::dynamic_tool_metadata::OldSourceOffsetDynamicToolCallbacks;
    use adam_definitions::durable_callbacks::DurableDynamicToolCallbacks;
    use adam_protocol::JsonObject;
    use serde::Deserialize;
    adam_protocol::literal_marker!(BackgroundExecution = "background");
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct Base {
        #[serde(default)]
        approval_target: Option<adam_definitions::approval::ApprovalTarget>,
        #[serde(default)]
        available_in_subagents: Option<bool>,
        name: String,
        description: String,
        #[serde(default)]
        execution: Option<BackgroundExecution>,
        input_schema: JsonObject,
        #[serde(default)]
        output_schema: Option<JsonObject>,
        resolver_slug: String,
        entry_key: String,
    }
    #[derive(Deserialize)]
    pub struct Current {
        #[serde(flatten)]
        base: Base,
        callbacks: DurableDynamicToolCallbacks,
    }
    #[derive(Deserialize)]
    pub struct SourceOffset {
        #[serde(flatten)]
        base: Base,
        callbacks: OldSourceOffsetDynamicToolCallbacks,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct StepFunction {
        #[serde(flatten)]
        base: Base,
        #[serde(default)]
        execute_step_fn_name: Option<String>,
        #[serde(default)]
        approval_step_fn_name: Option<String>,
        #[serde(default)]
        approval_response_step_fn_name: Option<String>,
        #[serde(default)]
        closure_vars: Option<JsonObject>,
    }
}
fn metadata() -> Value {
    json!({"name":"git_gh","description":"private command","inputSchema":{"type":"object"},"resolverSlug":"mount.git","entryKey":"gh","callbacks":{"execute":{"closure":{}}}})
}
fn select_inline(value: &mut Value) {
    value["execution"] = json!("inline");
    value["behavior"] =
        json!({"availability":[],"handling":{"kind":"inline","completionOnAbortMs":60000}});
}
#[test]
fn all_three_previous_fallback_readers_reject_selected_inline_metadata() {
    let current = metadata();
    let mut offset = current.clone();
    offset["callbacks"]["execute"]["stepId"] = json!("old-offset");
    let mut step = current.clone();
    step.as_object_mut().unwrap().remove("callbacks");
    step["executeStepFnName"] = json!("old-step-function");
    assert!(serde_json::from_value::<previous_reader::Current>(current.clone()).is_ok());
    assert!(serde_json::from_value::<previous_reader::SourceOffset>(offset.clone()).is_ok());
    assert!(serde_json::from_value::<previous_reader::StepFunction>(step.clone()).is_ok());
    let (mut current, mut offset, mut step) = (current, offset, step);
    for entry in [&mut current, &mut offset, &mut step] {
        select_inline(entry);
    }
    assert!(serde_json::from_value::<previous_reader::Current>(current).is_err());
    assert!(serde_json::from_value::<previous_reader::SourceOffset>(offset).is_err());
    assert!(serde_json::from_value::<previous_reader::StepFunction>(step).is_err());
}
#[test]
fn ordinary_metadata_wire_stays_unchanged_and_selected_policy_round_trips() {
    let old = metadata();
    let ordinary: CurrentDynamicToolMetadata = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(serde_json::to_value(ordinary).unwrap(), old);
    let mut selected = old;
    select_inline(&mut selected);
    let entry: CurrentDynamicToolMetadata = serde_json::from_value(selected.clone()).unwrap();
    assert_eq!(entry.base.execution, Some(DynamicToolExecution::Inline));
    assert_eq!(serde_json::to_value(entry).unwrap(), selected);
}
