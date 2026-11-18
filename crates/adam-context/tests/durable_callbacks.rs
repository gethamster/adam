//! `tools/durable-callbacks.test.ts` and `context/dynamic-tool-metadata.test.ts`.
//!
//! hand-checked (`context/dynamic-tool-metadata.test.ts`): `fails_when_old_metadata_has_no_current_resolver_replacement`
//! asserts both the old-step-function branch and the old-source-offset-with-wrong-resolver branch, which together
//! cover eve's separate "fails when old step-function metadata has no current resolver replacement" and "requires a
//! matching resolver replacement before converting source offsets" cases.

use std::sync::Arc;

use adam_context::*;
use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackPhase, DurableDynamicCallbackReference, DurableDynamicLabelCallbacks,
    DurableDynamicToolCallbacks,
};
use pretty_assertions::assert_eq;
use serde_json::json;

fn owner(name: &str) -> DynamicToolCallbackOwner {
    DynamicToolCallbackOwner {
        evaluation_id: None,
        session_id: name.into(),
        scope: DynamicToolCallbackScope::Session,
        resolver_slug: "test".into(),
        entry_key: name.into(),
        name: name.into(),
    }
}

fn reference() -> DurableDynamicCallbackReference {
    DurableDynamicCallbackReference::default()
}

fn noop() -> adam_definitions::durable_callbacks::DurableDynamicCallbackFn {
    Arc::new(|| ())
}

#[test]
fn checks_nested_label_references_by_their_registry_phases() {
    let callback_owner = owner("nested-label-registration-test");
    for phase in [
        DurableDynamicCallbackPhase::Execute,
        DurableDynamicCallbackPhase::LabelComplete,
        DurableDynamicCallbackPhase::LabelDelta,
        DurableDynamicCallbackPhase::LabelStart,
    ] {
        register_durable_dynamic_callback(noop(), phase, &callback_owner);
    }
    let callbacks = DurableDynamicToolCallbacks {
        label: Some(DurableDynamicLabelCallbacks {
            complete: Some(reference()),
            delta: Some(reference()),
            start: Some(reference()),
        }),
        ..DurableDynamicToolCallbacks::execute_only(Default::default())
    };
    assert!(!has_unregistered_durable_dynamic_callbacks(
        &[DurableDynamicToolCallbacksRef {
            callback_scope: None,
            evaluation: None,
            callbacks: &callbacks,
            name: &callback_owner.name,
            resolver_slug: &callback_owner.resolver_slug,
            entry_key: &callback_owner.entry_key,
        }],
        &callback_owner.session_id,
        callback_owner.scope,
    ));
    assert!(
        lookup_durable_dynamic_callback(&callback_owner, DurableDynamicCallbackPhase::Execute)
            .is_some()
    );
    clear_durable_dynamic_callbacks(&callback_owner.session_id, None);
    assert!(
        lookup_durable_dynamic_callback(&callback_owner, DurableDynamicCallbackPhase::Execute)
            .is_none()
    );
}

#[test]
fn detects_a_missing_nested_label_phase() {
    let callback_owner = owner("missing-nested-label-registration-test");
    register_durable_dynamic_callback(
        noop(),
        DurableDynamicCallbackPhase::Execute,
        &callback_owner,
    );
    let callbacks = DurableDynamicToolCallbacks {
        label: Some(DurableDynamicLabelCallbacks {
            complete: None,
            delta: Some(reference()),
            start: None,
        }),
        ..DurableDynamicToolCallbacks::execute_only(Default::default())
    };
    assert!(has_unregistered_durable_dynamic_callbacks(
        &[DurableDynamicToolCallbacksRef {
            callback_scope: None,
            evaluation: None,
            callbacks: &callbacks,
            name: &callback_owner.name,
            resolver_slug: &callback_owner.resolver_slug,
            entry_key: &callback_owner.entry_key,
        }],
        &callback_owner.session_id,
        callback_owner.scope,
    ));
    clear_durable_dynamic_callbacks(&callback_owner.session_id, None);
}

#[test]
fn clears_only_one_resolvers_bindings_and_downcasts_callbacks() {
    let first = owner("scoped-clear-test");
    let mut other = first.clone();
    other.resolver_slug = "other".into();
    let callback: adam_definitions::durable_callbacks::DurableDynamicCallbackFn =
        Arc::new(|x: i32| x + 1);
    register_durable_dynamic_callback(callback, DurableDynamicCallbackPhase::Execute, &first);
    register_durable_dynamic_callback(noop(), DurableDynamicCallbackPhase::Execute, &other);
    let found =
        lookup_durable_dynamic_callback(&first, DurableDynamicCallbackPhase::Execute).unwrap();
    let typed = downcast_durable_dynamic_callback::<fn(i32) -> i32>(&found);
    assert!(typed.is_none(), "closures are not fn pointers");
    clear_durable_dynamic_callbacks(
        &first.session_id,
        Some(&DynamicToolCallbackResolver {
            scope: DynamicToolCallbackScope::Session,
            resolver_slug: "test".into(),
        }),
    );
    assert!(
        lookup_durable_dynamic_callback(&first, DurableDynamicCallbackPhase::Execute).is_none()
    );
    assert!(
        lookup_durable_dynamic_callback(&other, DurableDynamicCallbackPhase::Execute).is_some()
    );
    clear_durable_dynamic_callbacks(&first.session_id, None);
}

fn base() -> serde_json::Value {
    json!({
        "description": "test tool",
        "entryKey": "tool",
        "inputSchema": {"type": "object"},
        "name": "tool",
        "resolverSlug": "test"
    })
}

fn persisted(extra: serde_json::Value) -> PersistedDynamicToolMetadata {
    let mut value = base();
    for (key, entry) in extra.as_object().unwrap() {
        value[key] = entry.clone();
    }
    serde_json::from_value(value).unwrap()
}

fn current() -> CurrentDynamicToolMetadata {
    match persisted(json!({"callbacks": {"execute": {"closure": {"source": "current"}}}})) {
        PersistedDynamicToolMetadata::Current(current) => current,
        other => panic!("expected current, got {other:?}"),
    }
}

#[test]
fn distinguishes_the_current_schema_from_both_old_schemas() {
    let current = PersistedDynamicToolMetadata::Current(current());
    let old_step_function =
        persisted(json!({"closureVars": {"source": "step-function"}, "executeStepFnName": "fn_0"}));
    let old_source_offset = persisted(
        json!({"callbacks": {"execute": {"closure": {"source": "source-offset"}, "stepId": "eve:dynamic-tool//old/execute/0-100"}}}),
    );
    assert!(is_current_dynamic_tool_metadata(&current));
    assert!(!is_current_dynamic_tool_metadata(&old_step_function));
    assert!(is_old_step_function_dynamic_tool_metadata(
        &old_step_function
    ));
    assert!(!is_current_dynamic_tool_metadata(&old_source_offset));
    assert!(!is_old_source_offset_dynamic_tool_metadata(&current));
    assert!(is_old_source_offset_dynamic_tool_metadata(
        &old_source_offset
    ));
}

#[test]
fn does_not_mistake_an_additive_current_field_for_a_source_offset() {
    let additive = persisted(
        json!({"callbacks": {"execute": {"closure": {"source": "current"}, "futureField": true}}}),
    );
    assert!(is_current_dynamic_tool_metadata(&additive));
    assert!(!is_old_source_offset_dynamic_tool_metadata(&additive));
    let round: serde_json::Value = serde_json::to_value(&additive).unwrap();
    assert_eq!(round["callbacks"]["execute"]["futureField"], json!(true));
}

#[test]
fn preserves_current_metadata_and_replaces_old_step_function_metadata() {
    let current = current();
    let old_step_function =
        persisted(json!({"closureVars": {"source": "step-function"}, "executeStepFnName": "fn_0"}));
    assert_eq!(
        to_current_dynamic_tool_metadata(
            &PersistedDynamicToolMetadata::Current(current.clone()),
            None
        )
        .unwrap(),
        current
    );
    assert_eq!(
        to_current_dynamic_tool_metadata(&old_step_function, Some(&current)).unwrap(),
        current
    );
}

#[test]
fn removes_source_offsets_while_preserving_every_callback_closure() {
    let mut every_phase = current();
    every_phase.callbacks.approval_request = Some(DurableDynamicCallbackReference::new(
        json!({"source": "current"}).as_object().cloned().unwrap(),
    ));
    every_phase.callbacks.approval_response = every_phase.callbacks.approval_request.clone();
    every_phase.callbacks.to_model_output = every_phase.callbacks.approval_request.clone();
    let old = persisted(json!({"callbacks": {
        "approvalRequest": {"closure": {"phase": "request"}, "stepId": "old-request"},
        "approvalResponse": {"closure": {"phase": "response"}, "stepId": "old-response"},
        "execute": {"closure": {"source": "source-offset"}, "stepId": "eve:dynamic-tool//old/execute/0-100"},
        "toModelOutput": {"closure": {"phase": "output"}, "stepId": "old-output"}
    }}));
    let converted = to_current_dynamic_tool_metadata(&old, Some(&every_phase)).unwrap();
    assert_eq!(
        serde_json::to_value(&converted.callbacks).unwrap(),
        json!({
            "execute": {"closure": {"source": "source-offset"}},
            "approvalRequest": {"closure": {"phase": "request"}},
            "approvalResponse": {"closure": {"phase": "response"}},
            "toModelOutput": {"closure": {"phase": "output"}}
        })
    );
}

#[test]
fn fails_when_old_metadata_has_no_current_resolver_replacement() {
    let old_step_function =
        persisted(json!({"closureVars": {"source": "step-function"}, "executeStepFnName": "fn_0"}));
    assert!(
        to_current_dynamic_tool_metadata(&old_step_function, None)
            .unwrap_err()
            .message()
            .starts_with("Dynamic tool \"tool\" uses old persisted metadata")
    );
    let old_source_offset =
        persisted(json!({"callbacks": {"execute": {"closure": {}, "stepId": "old"}}}));
    assert!(
        to_current_dynamic_tool_metadata(&old_source_offset, None)
            .unwrap_err()
            .message()
            .starts_with("Dynamic tool \"tool\" uses old persisted metadata")
    );
    let mut different = current();
    different.base.resolver_slug = "different".into();
    assert!(
        to_current_dynamic_tool_metadata(&old_source_offset, Some(&different))
            .unwrap_err()
            .message()
            .starts_with(
                "Dynamic tool \"tool\" received current metadata from a different resolver"
            )
    );
}

#[test]
fn refuses_to_drop_approval_phases_from_old_step_function_metadata() {
    let old = persisted(
        json!({"closureVars": {}, "executeStepFnName": "fn_0", "approvalStepFnName": "old-approval"}),
    );
    assert!(
        to_current_dynamic_tool_metadata(&old, Some(&current()))
            .unwrap_err()
            .message()
            .starts_with("Dynamic tool \"tool\" lost its approval-request callback")
    );
    let list = to_current_dynamic_tool_metadata_list(
        &[PersistedDynamicToolMetadata::Current(current())],
        &[],
    )
    .unwrap();
    assert_eq!(list.len(), 1);
}
