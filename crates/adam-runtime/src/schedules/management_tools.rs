//! Ordinary generated management tools using existing requester approval and tool execution.

use std::sync::Arc;

use adam_compiler::manifest::{CompiledScheduleCollectionDefinition, CompiledToolDefinition};
use adam_compiler::source_graph::AgentSourceOwner;
use adam_context::{ContextReaderExt, context_key, current_context};
use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalResponseDecision, ApprovalStatus,
};
use adam_definitions::schedule_collection::{
    DynamicSchedulesDefinition, ScheduleOperation, ScheduleToolExposure,
};
use adam_definitions::schedule_provider::ScheduleList;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_protocol::JsonValue;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::BoxError;
use crate::resolve_helpers::create_resolved_module_source_ref;
use crate::schedules::collection_client::*;
use crate::types::ResolvedToolDefinition;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", content = "prepared", rename_all = "lowercase")]
enum PreparedWrite {
    Create(PreparedScheduleCreate),
    Update(PreparedScheduleUpdate),
}

context_key!(static PREPARED_WRITES:Vec<(String,PreparedWrite)>="eve.schedulePreparedWrites");

fn snapshot_key(
    compiled: &CompiledScheduleCollectionDefinition,
    op: ScheduleOperation,
    call_id: &str,
) -> String {
    serde_json::to_string(&(&compiled.source_id, &compiled.name, op, call_id))
        .expect("schedule source strings serialize")
}

fn stored(key: &str) -> Option<PreparedWrite> {
    current_context().and_then(|scope| {
        scope
            .lock()
            .get(&PREPARED_WRITES)
            .and_then(|items| items.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()))
    })
}

fn remember(key: String, value: PreparedWrite) -> Result<(), BoxError> {
    let scope = current_context().ok_or("Schedule approval requires its native context.")?;
    let mut scope = scope.lock();
    let mut items = scope.get(&PREPARED_WRITES).cloned().unwrap_or_default();
    items.retain(|(existing, _)| existing != &key);
    items.push((key, value));
    while items.len() > 32 || serde_json::to_vec(&items)?.len() > 512 * 1024 {
        items.remove(0);
    }
    scope.set(&PREPARED_WRITES, items);
    Ok(())
}

fn forget(key: &str) {
    if let Some(scope) = current_context() {
        let mut scope = scope.lock();
        let mut items = scope.get(&PREPARED_WRITES).cloned().unwrap_or_default();
        items.retain(|(existing, _)| existing != key);
        scope.set(&PREPARED_WRITES, items);
    }
}

fn update_input(value: &JsonValue) -> Result<ScheduleClientUpdate, BoxError> {
    let object = value
        .as_object()
        .ok_or("Schedule update input must be an object.")?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "name" | "expression" | "payload"))
    {
        return Err("Unknown schedule update field.".into());
    }
    let name = object
        .get("name")
        .and_then(JsonValue::as_str)
        .ok_or("Schedule update requires a name.")?
        .to_string();
    Ok(ScheduleClientUpdate {
        name,
        expression: object
            .get("expression")
            .cloned()
            .map(serde_json::from_value)
            .transpose()?,
        payload: object.get("payload").cloned(),
    })
}

async fn prepare(
    compiled: &CompiledScheduleCollectionDefinition,
    op: ScheduleOperation,
    input: &JsonValue,
    abort: adam_definitions::CancelToken,
) -> Result<PreparedWrite, BoxError> {
    let client = client_for_source(compiled)?.with_abort(abort);
    match op {
        ScheduleOperation::Create => Ok(PreparedWrite::Create(
            client
                .prepare_create(&serde_json::from_value(input.clone())?)
                .await?,
        )),
        ScheduleOperation::Update => Ok(PreparedWrite::Update(
            client.prepare_update(&update_input(input)?).await?,
        )),
        _ => Err("Only payload writes have prepared schedule approval snapshots.".into()),
    }
}

fn prepared_input(input: &JsonValue, prepared: &PreparedWrite) -> Result<JsonValue, BoxError> {
    let mut input = input
        .as_object()
        .cloned()
        .ok_or("Invalid schedule tool input.")?;
    let payload = match prepared {
        PreparedWrite::Create(p) => Some(&p.envelope.payload),
        PreparedWrite::Update(p) => p.envelope.as_ref().map(|e| &e.payload),
    };
    if let Some(payload) = payload {
        input.insert("payload".into(), payload.clone());
    }
    Ok(JsonValue::Object(input))
}

fn write_approval(
    compiled: &CompiledScheduleCollectionDefinition,
    operation: ScheduleOperation,
    policy: Approval,
) -> Approval {
    let descriptor = compiled.clone();
    let request_policy = policy.request_policy().clone();
    let request = Arc::new(move |mut context: ApprovalContext| {
        let descriptor = descriptor.clone();
        let policy = request_policy.clone();
        Box::pin(async move {
            let result:Result<ApprovalStatus,BoxError>=async {
                let input=context.tool_input.clone().ok_or("Schedule approval input is missing.")?;
                let prepared=prepare(&descriptor,operation,&input,context.abort.clone()).await?;
                let key=snapshot_key(&descriptor,operation,&context.call_id);
                if adam_context::approval_recheck::is_approval_recheck() {
                    if stored(&key).as_ref()!=Some(&prepared) { return Ok(ApprovalStatus::Denied { reason:Some("The prepared schedule changed or its approval expired; request approval again.".into()) }); }
                } else { remember(key,prepared.clone())?; }
                context.tool_input=Some(prepared_input(&input,&prepared)?);
                policy(context).await
            }.await;
            Ok(result.unwrap_or_else(|_| ApprovalStatus::Denied {
                reason: Some("Schedule preparation failed; no provider mutation was made.".into()),
            }))
        }) as adam_definitions::BoxFuture<'static, Result<ApprovalStatus, BoxError>>
    });
    let descriptor = compiled.clone();
    let response_policy = policy.response_policy().cloned();
    let response = Arc::new(
        move |mut context: adam_definitions::approval::ApprovalResponseContext| {
            let descriptor = descriptor.clone();
            let policy = response_policy.clone();
            Box::pin(async move {
                let key = snapshot_key(&descriptor, operation, &context.request.call_id);
                let Some(prepared) = stored(&key) else {
                    return Ok(ApprovalResponseDecision::Rejected {
                        reason: "Schedule approval expired; request approval again.".into(),
                    });
                };
                if let Some(input) = &context.request.tool_input {
                    context.request.tool_input = Some(prepared_input(input, &prepared)?);
                }
                match policy {
                    Some(policy) => policy(context).await,
                    None => {
                        let principal = context.request.principal.as_ref();
                        let responder = &context.responder;
                        let same = principal.is_some_and(|p| {
                            p.principal_type == responder.principal_type
                                && p.authenticator == responder.authenticator
                                && p.issuer == responder.issuer
                                && p.principal_id == responder.principal_id
                                && p.subject == responder.subject
                        });
                        Ok(if same {
                            ApprovalResponseDecision::Allowed
                        } else {
                            ApprovalResponseDecision::Rejected {reason:"Only the authenticated schedule requester may approve this write.".into()}
                        })
                    }
                }
            })
                as adam_definitions::BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
        },
    );
    Approval::Configured {
        request,
        response: Some(response),
    }
}

/// Resolves every direct operation through the ordinary authored tool registry.
pub fn create_management_tools(
    compiled: &CompiledScheduleCollectionDefinition,
    definition: &Arc<DynamicSchedulesDefinition>,
    owner: AgentSourceOwner,
) -> Result<Vec<ResolvedToolDefinition>, BoxError> {
    definition.validate()?;
    if definition.tool == ScheduleToolExposure::Disabled {
        return Ok(Vec::new());
    }
    ScheduleOperation::ALL.into_iter().map(|operation| {
        let name=format!("schedule__{}__{}",compiled.name.replace('/',"-"),operation.as_str());
        let descriptor=compiled.clone();
        let execute=Arc::new(move |input:JsonValue,context:Arc<dyn adam_definitions::tool::ToolContext>| {
            let descriptor=descriptor.clone();
            Box::pin(async move {
                let result: Result<JsonValue, BoxError> = async {
                    let client=client_for_source(&descriptor)?.with_abort(context.abort().clone());
                    let key=snapshot_key(&descriptor,operation,context.call_id());
                    let name=||input.get("name").and_then(JsonValue::as_str).ok_or("Schedule name is required.");
                    let value=match operation {
                        ScheduleOperation::Create=>{
                            let Some(PreparedWrite::Create(approved))=stored(&key) else { return Err("Schedule creation has no owned prepared approval snapshot.".into()); };
                            serde_json::to_value(client.create_approved(serde_json::from_value(input.clone())?,Some(&approved)).await?)?
                        }
                        ScheduleOperation::Update=>{
                            let Some(PreparedWrite::Update(approved))=stored(&key) else { return Err("Schedule update has no owned prepared approval snapshot.".into()); };
                            serde_json::to_value(client.update_approved(update_input(&input)?,Some(&approved)).await?)?
                        }
                        ScheduleOperation::Get=>serde_json::to_value(client.get(name()?).await?)?,
                        ScheduleOperation::List=>serde_json::to_value(client.list(serde_json::from_value::<ScheduleList>(input.clone())?).await?)?,
                        ScheduleOperation::Enable=>serde_json::to_value(client.enable(name()?).await?)?,
                        ScheduleOperation::Disable=>serde_json::to_value(client.disable(name()?).await?)?,
                        ScheduleOperation::Invoke=>{ client.invoke(name()?).await?;json!({"accepted":true}) },
                        ScheduleOperation::Delete=>json!({"deleted":client.delete(name()?).await?}),
                    };
                    forget(&key); Ok(value)
                }.await;
                result.map(ToolOutcome::Value).map_err(ToolError::from)
            }) as adam_definitions::BoxFuture<'static,Result<ToolOutcome,ToolError>>
        });
        let schema=input_schema(operation,&compiled.input_schema);
        let description=format!("{} {} schedules. Stored payloads and creator credentials are not returned.",operation.as_str(),compiled.name);
        let mut tool=ToolDefinition::new(description.clone(),schema.clone(),execute);
        let default=match operation { ScheduleOperation::Get|ScheduleOperation::List=>None,_=>Some(Approval::always()) };
        let policy=definition.approval.get(&operation).cloned().or(default);
        tool.approval=match (operation,policy) {
            (ScheduleOperation::Create|ScheduleOperation::Update,Some(policy))=>Some(write_approval(compiled,operation,policy)),
            (_,policy)=>policy,
        };
        let requires_approval=tool.approval.is_some();
        let compiled_tool=CompiledToolDefinition { available_in_subagents:None,behavior:None,description:description.clone(),execution:None,export_name:compiled.export_name.clone(),has_execute:true,has_model_output_projection:false,input_schema:Some(schema),logical_path:compiled.logical_path.clone(),name:name.clone(),output_schema:None,requires_approval,source_id:compiled.source_id.clone(),workflow_program:None,web_search_layout:false };
        Ok(ResolvedToolDefinition {name,description,definition:Some(Arc::new(tool)),compiled:Arc::new(compiled_tool),owner:owner.clone(),source:create_resolved_module_source_ref(&compiled.source_id,&compiled.logical_path,compiled.export_name.as_deref())})
    }).collect()
}

fn input_schema(
    operation: ScheduleOperation,
    payload: &adam_protocol::JsonObject,
) -> adam_protocol::JsonObject {
    let name = json!({"type":"string","minLength":1,"maxLength":256});
    let timing = json!({"oneOf":[
        {"type":"object","properties":{"type":{"const":"cron"},"cron":{"type":"string"},"timezone":{"type":"string"},"jitter":{"type":"integer","minimum":1,"maximum":15}},"required":["type","cron"],"additionalProperties":false},
        {"type":"object","properties":{"type":{"const":"single"},"at":{"type":"string"},"timezone":{"type":"string"}},"required":["type","at"],"additionalProperties":false},
        {"type":"object","properties":{"type":{"const":"delay"},"minutes":{"type":"integer","minimum":1,"maximum":525600}},"required":["type","minutes"],"additionalProperties":false}]});
    let schema = match operation {
        ScheduleOperation::Create => {
            json!({"type":"object","properties":{"name":name,"expression":timing,"payload":payload},"required":["name","expression","payload"],"additionalProperties":false})
        }
        ScheduleOperation::Update => {
            json!({"type":"object","properties":{"name":name,"expression":timing,"payload":payload},"required":["name"],"anyOf":[{"required":["expression"]},{"required":["payload"]}],"additionalProperties":false})
        }
        ScheduleOperation::List => {
            json!({"type":"object","properties":{"cursor":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100}},"additionalProperties":false})
        }
        _ => {
            json!({"type":"object","properties":{"name":name},"required":["name"],"additionalProperties":false})
        }
    };
    schema.as_object().cloned().expect("schema is an object")
}
