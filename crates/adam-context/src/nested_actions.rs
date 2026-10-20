//! Step-local nested tool effects, shared without a tools-to-harness dependency.
use crate::{ContextReaderExt, context_key, current_context};
use adam_protocol::{JsonObject, JsonValue};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub struct NestedToolAction {
    pub input: JsonObject,
    pub is_error: bool,
    pub output: JsonValue,
    pub tool_name: String,
}
context_key!(transient pub static NESTED_TOOL_ACTIONS_KEY: BTreeMap<String,Vec<NestedToolAction>> = "eve.nestedToolActions");

/// Records a child effect; outside a framework step there is no event sink to report to.
pub fn report_nested_tool_action(parent_call_id: &str, action: NestedToolAction) {
    let Some(context) = current_context() else {
        return;
    };
    let mut context = context.lock();
    let mut pending = context
        .get(&NESTED_TOOL_ACTIONS_KEY)
        .cloned()
        .unwrap_or_default();
    pending
        .entry(parent_call_id.to_string())
        .or_default()
        .push(action);
    context.set_virtual_context(&NESTED_TOOL_ACTIONS_KEY, pending);
}

/// Drains only one parent's recorded effects, preserving their execution order.
pub fn take_nested_tool_actions(parent_call_id: &str) -> Vec<NestedToolAction> {
    let Some(context) = current_context() else {
        return Vec::new();
    };
    let mut context = context.lock();
    let mut pending = context
        .get(&NESTED_TOOL_ACTIONS_KEY)
        .cloned()
        .unwrap_or_default();
    let actions = pending.remove(parent_call_id).unwrap_or_default();
    context.set_virtual_context(&NESTED_TOOL_ACTIONS_KEY, pending);
    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ContextContainer, serialize_context, share, with_context};
    use serde_json::json;
    fn action(name: &str) -> NestedToolAction {
        NestedToolAction {
            input: JsonObject::new(),
            is_error: false,
            output: json!(name),
            tool_name: name.into(),
        }
    }
    #[test]
    fn reports_and_drains_only_the_requested_parent_in_execution_order() {
        let context = share(ContextContainer::new());
        with_context(&context, || {
            report_nested_tool_action("parent", action("first"));
            report_nested_tool_action("other", action("independent"));
            report_nested_tool_action("parent", action("second"));
            assert_eq!(
                take_nested_tool_actions("parent"),
                vec![action("first"), action("second")]
            );
            assert!(take_nested_tool_actions("parent").is_empty());
            assert_eq!(
                take_nested_tool_actions("other"),
                vec![action("independent")]
            );
        });
    }
    #[test]
    fn nested_effects_are_step_local_and_reporting_without_a_scope_is_harmless() {
        report_nested_tool_action("outside", action("ignored"));
        assert!(take_nested_tool_actions("outside").is_empty());
        let context = share(ContextContainer::new());
        with_context(&context, || {
            report_nested_tool_action("parent", action("private"))
        });
        assert!(
            !serialize_context(&*context.lock())
                .unwrap()
                .contains_key("eve.nestedToolActions")
        );
        context.lock().clear_virtual_context();
        with_context(&context, || {
            assert!(take_nested_tool_actions("parent").is_empty())
        });
    }
}
