//! Approval belongs to the exact connection/tool pair and the originally parked instance.
use super::{
    execution::{ExecuteTarget, read_target},
    registry,
};
use crate::connections::{ConnectionRegistryAccess, ConnectionSummary};
use adam_context::{ContextReaderExt, context_key, current_context, get_context};
use adam_definitions::{
    BoxError, BoxFuture,
    approval::{
        Approval, ApprovalContext, ApprovalResponseContext, ApprovalResponseDecision,
        ApprovalStatus,
    },
    durable_callbacks::StampedDurableDynamicCallback,
    tool::ToolDefinition,
};
use adam_protocol::{JsonObject, JsonValue};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
const CHANGED: &str = "The connection for this tool call changed or is unavailable. Request a new tool call and approval.";
const MAX_PINS: usize = 50;
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Pin {
    connection: String,
    tool: String,
    instance_id: Option<String>,
    changed: bool,
    /// None is legacy metadata; Some records whether THIS original call required a response policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response_policy_required: Option<bool>,
}
context_key!(static PINS:IndexMap<String,Pin>="eve.connectionApprovalPins");
// Persist code-rebind provenance, never an approval decision or grant. A recovered
// parked callback must still resolve after current configuration removes a policy.
#[derive(Clone, Default, Serialize, Deserialize)]
struct CallbackPhases {
    request: bool,
    response: bool,
}
context_key!(static PHASES:CallbackPhases="eve.connectionApprovalCallbackPhases");

fn target_key(target: &ExecuteTarget) -> String {
    serde_json::to_string(&[&target.connection, &target.tool]).expect("string pair serializes")
}
fn key(input: &JsonValue) -> String {
    read_target(input).map_or_else(|| "connection_execute".into(), |t| target_key(&t))
}
fn matches(call: &str, target: &ExecuteTarget, connection: &ConnectionSummary) -> bool {
    get_context(&PINS)
        .ok()
        .flatten()
        .and_then(|p| p.get(call).cloned())
        .is_some_and(|p| {
            !p.changed
                && p.connection == target.connection
                && p.tool == target.tool
                && p.instance_id == connection.instance_id
        })
}
fn record(
    call: &str,
    target: &ExecuteTarget,
    connection: &ConnectionSummary,
    changed: bool,
    response_policy_required: Option<bool>,
) {
    let Some(ctx) = current_context() else { return };
    let mut ctx = ctx.lock();
    let mut pins = ctx.get(&PINS).cloned().unwrap_or_default();
    if pins.contains_key(call) && !changed {
        return;
    }
    if !pins.contains_key(call) && pins.len() >= MAX_PINS {
        pins.shift_remove_index(0);
    }
    // Rechecks may update a changed identity, never downgrade the original policy requirement.
    let response_policy_required = pins
        .get(call)
        .map_or(response_policy_required, |pin| pin.response_policy_required);
    pins.insert(
        call.into(),
        Pin {
            connection: target.connection.clone(),
            tool: target.tool.clone(),
            instance_id: connection.instance_id.clone(),
            changed,
            response_policy_required,
        },
    );
    ctx.set(&PINS, pins);
}
pub(super) fn release(
    call: &str,
    target: &ExecuteTarget,
    connection: &ConnectionSummary,
    approval: Option<&Approval>,
) -> Result<Option<Pin>, adam_definitions::tool::ToolError> {
    let Some(ctx) = current_context() else {
        return Ok(None);
    };
    let mut ctx = ctx.lock();
    let mut pins = ctx.get(&PINS).cloned().unwrap_or_default();
    let pinned = pins.shift_remove(call);
    ctx.set(&PINS, pins);
    if pinned.as_ref().is_some_and(|p| {
        p.changed
            || p.connection != target.connection
            || p.tool != target.tool
            || p.instance_id != connection.instance_id
    }) {
        return Err(adam_definitions::tool::ToolError::message(CHANGED));
    }
    // Automatic approvals and ungated calls also need a stable instance across sign-in.
    // This captures invocation identity, never a consent decision.
    Ok(Some(pinned.unwrap_or_else(|| Pin {
        connection: target.connection.clone(),
        tool: target.tool.clone(),
        instance_id: connection.instance_id.clone(),
        changed: false,
        response_policy_required: Some(
            approval.is_some_and(|approval| approval.response_policy().is_some()),
        ),
    })))
}

/// A runtime sign-in pause retains the exact instance approved before execution began.
pub(super) fn restore(call: &str, pin: Option<Pin>) {
    let (Some(ctx), Some(pin)) = (current_context(), pin) else {
        return;
    };
    let mut ctx = ctx.lock();
    let mut pins = ctx.get(&PINS).cloned().unwrap_or_default();
    if pins.contains_key(call) {
        return;
    }
    if pins.len() >= MAX_PINS {
        pins.shift_remove_index(0);
    }
    pins.insert(call.into(), pin);
    ctx.set(&PINS, pins);
}
async fn request(mut context: ApprovalContext) -> Result<ApprovalStatus, BoxError> {
    let Some(target) = context.tool_input.as_ref().and_then(read_target) else {
        return Ok(ApprovalStatus::NotApplicable);
    };
    let registry = registry().map_err(|e| Box::new(e) as BoxError)?;
    let Some(connection) = registry
        .connections()
        .into_iter()
        .find(|c| c.connection_name == target.connection)
    else {
        return Ok(ApprovalStatus::NotApplicable);
    };
    let recheck = adam_context::approval_recheck::is_approval_recheck();
    if recheck && !matches(&context.call_id, &target, &connection) {
        record(&context.call_id, &target, &connection, true, None);
    }
    let approval = registry.connection_approval(&target.connection);
    if !recheck {
        record(
            &context.call_id,
            &target,
            &connection,
            false,
            Some(
                approval
                    .as_ref()
                    .is_some_and(|approval| approval.response_policy().is_some()),
            ),
        );
    }
    let Some(approval) = approval else {
        return Ok(ApprovalStatus::NotApplicable);
    };
    let qualified = target.qualified_name();
    let exact = context.approved_tools.contains(&target_key(&target));
    context.approved_tools.remove(&qualified);
    if exact {
        context.approved_tools.insert(qualified.clone());
    }
    context.tool_name = qualified;
    context.tool_input = Some(JsonValue::Object(target.input.clone()));
    context.evaluation = adam_definitions::approval::approval_evaluation(&context)
        .map(|evaluation| evaluation.scoped(target_key(&target)));
    (approval.request_policy())(context).await
}
fn original_response_policy_required(call: &str) -> bool {
    get_context(&PINS)
        .ok()
        .flatten()
        .and_then(|pins| pins.get(call).and_then(|pin| pin.response_policy_required))
        .unwrap_or_else(|| {
            // Legacy pins cannot distinguish mixed connections: retain known provenance,
            // and fail closed if the old phase marker itself is unavailable.
            get_context(&PHASES)
                .ok()
                .flatten()
                .is_none_or(|phases| phases.response)
        })
}

async fn response(
    mut context: ApprovalResponseContext,
) -> Result<ApprovalResponseDecision, BoxError> {
    let Some(target) = context.request.tool_input.as_ref().and_then(read_target) else {
        return Ok(rejected(
            "The connection for this tool call is unavailable.",
        ));
    };
    let Ok(registry) = registry() else {
        return Ok(rejected(
            "The connection for this tool call is unavailable.",
        ));
    };
    let Some(connection) = registry
        .connections()
        .into_iter()
        .find(|c| c.connection_name == target.connection)
    else {
        return Ok(rejected(
            "The connection for this tool call is unavailable.",
        ));
    };
    if !matches(&context.request.call_id, &target, &connection) {
        return Ok(rejected(CHANGED));
    }
    let Some(policy) = registry
        .connection_approval(&target.connection)
        .and_then(|a| a.response_policy().cloned())
    else {
        if original_response_policy_required(&context.request.call_id) {
            return Err("The response policy for this tool call is unavailable.".into());
        }
        return Ok(ApprovalResponseDecision::Allowed);
    };
    context.request.tool_name = target.qualified_name();
    context.request.tool_input = Some(JsonValue::Object(target.input));
    policy(context).await
}
fn rejected(reason: &str) -> ApprovalResponseDecision {
    ApprovalResponseDecision::Rejected {
        reason: reason.into(),
    }
}
type RequestCallback = Arc<
    dyn Fn(JsonObject, ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
        + Send
        + Sync,
>;
type ResponseCallback = Arc<
    dyn Fn(
            JsonObject,
            ApprovalResponseContext,
        ) -> BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
        + Send
        + Sync,
>;
type KeyCallback = Arc<dyn Fn(JsonObject, &JsonValue) -> Result<String, BoxError> + Send + Sync>;
pub(super) fn configure(tool: &mut ToolDefinition, registry: &dyn ConnectionRegistryAccess) {
    let approvals: Vec<_> = registry
        .connections()
        .iter()
        .filter_map(|c| registry.connection_approval(&c.connection_name))
        .collect();
    let current_response = approvals.iter().any(|a| a.response_policy().is_some());
    let mut phases = get_context(&PHASES).ok().flatten().unwrap_or_default();
    phases.response |= current_response;
    phases.request = true;
    let has_response = phases.response;
    if let Some(ctx) = current_context() {
        ctx.lock().set(&PHASES, phases);
    }
    install_callbacks(tool, has_response);
}

/// Rebuilds native callback code shape, never a policy decision or a live service binding.
pub(super) fn restore_callbacks(
    tool: &mut ToolDefinition,
    context: &adam_context::ContextContainer,
    response_required: bool,
) -> Result<(), BoxError> {
    let phases = context
        .get(&PHASES)
        .filter(|phases| phases.request)
        .ok_or("Native connection callbacks have no retained phase provenance.")?;
    if response_required && !phases.response {
        return Err("Native connection response callback has no retained phase provenance.".into());
    }
    install_callbacks(tool, response_required);
    Ok(())
}

fn install_callbacks(tool: &mut ToolDefinition, has_response: bool) {
    tool.approval = Some(Approval::Configured {
        request: Arc::new(|ctx| Box::pin(request(ctx))),
        response: has_response.then(|| {
            Arc::new(|ctx| {
                Box::pin(response(ctx))
                    as BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
            }) as adam_definitions::approval::ApprovalResponsePolicy
        }),
    });
    tool.approval_key = Some(Arc::new(key));
    let request: RequestCallback = Arc::new(|_, ctx| Box::pin(request(ctx)));
    let response: ResponseCallback = Arc::new(|_, ctx| Box::pin(response(ctx)));
    let key: KeyCallback = Arc::new(|_, input| Ok(key(input)));
    let callbacks = tool
        .durable_callbacks
        .as_mut()
        .expect("native tool has callbacks");
    callbacks.approval_request = Some(StampedDurableDynamicCallback::new(
        request,
        JsonObject::new(),
    ));
    callbacks.approval_key = Some(StampedDurableDynamicCallback::new(key, JsonObject::new()));
    if has_response {
        callbacks.approval_response = Some(StampedDurableDynamicCallback::new(
            response,
            JsonObject::new(),
        ));
    }
}

#[cfg(test)]
mod restoration_tests {
    use super::*;
    use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
    use adam_definitions::tool::DynamicToolResult;

    #[tokio::test]
    async fn native_reconstruction_uses_phase_provenance_without_binding_a_registry() {
        for (recorded_response, response) in [(false, false), (true, true), (true, false)] {
            let mut context = adam_context::ContextContainer::new();
            context.set(
                &PHASES,
                CallbackPhases {
                    request: true,
                    response: recorded_response,
                },
            );
            let persisted = adam_context::serialize_context(&context).unwrap();
            let context = adam_context::deserialize_context(persisted).await.unwrap();
            let native = Arc::new(crate::tools::connection_tools::connection_tools());
            let adam_definitions::Export::DynamicTools(scoped) =
                adam_definitions::extension_scoped_export::scope_export(
                    adam_definitions::Export::DynamicTools(native.clone()),
                    &adam_definitions::extension_scope::ExtensionConfigScope::default(),
                )
            else {
                panic!("scope wrapper must retain the dynamic tool export");
            };
            assert!(!Arc::ptr_eq(&native.evaluate, &scoped.evaluate));
            let restored = crate::tools::connection_tools::restore_connection_tools_definition(
                &scoped, &context, response,
            )
            .unwrap()
            .unwrap();
            let DynamicToolResult::Map(tools) = restored else {
                panic!("native reconstruction must restore both fixed tools");
            };
            let callbacks = tools["connection_execute"]
                .durable_callbacks
                .as_ref()
                .unwrap();
            assert!(callbacks.execute.is_some());
            assert!(callbacks.approval_request.is_some());
            assert!(callbacks.approval_key.is_some());
            assert_eq!(callbacks.approval_response.is_some(), response);
            assert!(
                context
                    .get(&crate::connections::CONNECTION_REGISTRY_KEY)
                    .is_none()
            );
            let ordinary = adam_context::scoped(
                adam_context::share(context),
                crate::tools::connection_tools::resolve_connection_tools(),
            )
            .await
            .unwrap();
            assert!(
                matches!(ordinary, DynamicToolResult::None),
                "saved code-shape provenance must not advertise ordinary tools without a registry"
            );
        }
    }

    #[test]
    fn native_reconstruction_requires_retained_provenance_and_exact_code_identity() {
        let mut context = adam_context::ContextContainer::new();
        let native = crate::tools::connection_tools::connection_tools();
        assert!(
            crate::tools::connection_tools::restore_connection_tools_definition(
                &native, &context, false
            )
            .is_err()
        );
        context.set(
            &PHASES,
            CallbackPhases {
                request: false,
                response: true,
            },
        );
        assert!(
            crate::tools::connection_tools::restore_connection_tools_definition(
                &native, &context, false
            )
            .is_err()
        );
        context.set(
            &PHASES,
            CallbackPhases {
                request: true,
                response: false,
            },
        );
        assert!(
            crate::tools::connection_tools::restore_connection_tools_definition(
                &native, &context, true,
            )
            .is_err()
        );
        let evaluator: DynamicResolver<DynamicToolResult> =
            Arc::new(|_| Box::pin(async { panic!("authored resolver must not execute here") }));
        let authored =
            DynamicDefinition::new(evaluator).with_key_prefix(native.definition_key.0.as_str());
        assert!(
            crate::tools::connection_tools::restore_connection_tools_definition(
                &authored, &context, false,
            )
            .unwrap()
            .is_none()
        );
    }
}
