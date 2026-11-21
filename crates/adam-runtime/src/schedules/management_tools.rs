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
    let input = client_input(compiled, input)?;
    match op {
        ScheduleOperation::Create => Ok(PreparedWrite::Create(
            client
                .prepare_create(&serde_json::from_value(input.clone())?)
                .await?,
        )),
        ScheduleOperation::Update => Ok(PreparedWrite::Update(
            client.prepare_update(&update_input(&input)?).await?,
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

#[derive(Clone)]
struct ToolMember {
    compiled: CompiledScheduleCollectionDefinition,
    definition: Arc<DynamicSchedulesDefinition>,
    scope_description: Option<String>,
}

struct ToolFamily {
    members: Vec<ToolMember>,
    description: Option<String>,
}

impl ToolFamily {
    fn member(&self, input: &JsonValue) -> Result<&ToolMember, BoxError> {
        let first = &self.members[0];
        if first.compiled.named_scope.is_none() {
            return Ok(first);
        }
        let name = input
            .get("scope")
            .and_then(JsonValue::as_str)
            .ok_or("A declared schedule scope is required.")?;
        self.members
            .iter()
            .find(|member| {
                member
                    .compiled
                    .named_scope
                    .as_ref()
                    .is_some_and(|scope| scope.name == name)
            })
            .ok_or_else(|| "The requested schedule scope is not declared.".into())
    }

    fn named(&self) -> bool {
        self.members[0].compiled.named_scope.is_some()
    }
}

fn client_input(
    compiled: &CompiledScheduleCollectionDefinition,
    input: &JsonValue,
) -> Result<JsonValue, BoxError> {
    if let Some(scope) = &compiled.named_scope {
        let mut fields = input
            .as_object()
            .cloned()
            .ok_or("Schedule input must be an object.")?;
        if fields.remove("scope").as_ref().and_then(JsonValue::as_str) != Some(scope.name.as_str())
        {
            return Err("The schedule input does not name its selected scope.".into());
        }
        Ok(JsonValue::Object(fields))
    } else {
        Ok(input.clone())
    }
}

fn policy_for(member: &ToolMember, operation: ScheduleOperation) -> Option<Approval> {
    member
        .definition
        .approval
        .get(&operation)
        .cloned()
        .or_else(|| match operation {
            ScheduleOperation::Get | ScheduleOperation::List => None,
            _ => Some(Approval::always()),
        })
}

fn prepared_policy(
    member: &ToolMember,
    operation: ScheduleOperation,
    policy: Approval,
) -> Approval {
    match operation {
        ScheduleOperation::Create | ScheduleOperation::Update => {
            write_approval(&member.compiled, operation, policy)
        }
        _ => policy,
    }
}

fn requester_response(
    context: &adam_definitions::approval::ApprovalResponseContext,
) -> ApprovalResponseDecision {
    let same = requester_matches(context.request.principal.as_ref(), &context.responder);
    if same {
        ApprovalResponseDecision::Allowed
    } else {
        ApprovalResponseDecision::Rejected {
            reason: "Only the requester may answer this approval.".into(),
        }
    }
}

fn requester_matches(
    requester: Option<&adam_protocol::SessionAuthContext>,
    responder: &adam_protocol::SessionAuthContext,
) -> bool {
    requester.is_none_or(|requester| {
        adam_protocol::ResponderIdentity::from(requester)
            == adam_protocol::ResponderIdentity::from(responder)
    })
}

fn family_approval(family: Arc<ToolFamily>, operation: ScheduleOperation) -> Option<Approval> {
    if !family.named() {
        return policy_for(&family.members[0], operation)
            .map(|policy| prepared_policy(&family.members[0], operation, policy));
    }
    if family
        .members
        .iter()
        .all(|member| policy_for(member, operation).is_none())
    {
        return None;
    }
    let gate_responses = family.members.iter().any(|member| {
        policy_for(member, operation).is_some_and(|policy| policy.response_policy().is_some())
    });
    let request_family = family.clone();
    let request: adam_definitions::approval::ApprovalPolicy = Arc::new(move |mut context| {
        let family = request_family.clone();
        Box::pin(async move {
            let input = context
                .tool_input
                .as_ref()
                .ok_or("Schedule approval input is missing.")?;
            let member = family.member(input)?;
            let scope = &member
                .compiled
                .named_scope
                .as_ref()
                .expect("named family")
                .name;
            context.evaluation = context
                .evaluation
                .map(|evaluation| evaluation.scoped(scope.clone()));
            match policy_for(member, operation) {
                Some(policy) => {
                    (prepared_policy(member, operation, policy).request_policy())(context).await
                }
                None => Ok(ApprovalStatus::NotApplicable),
            }
        })
    });
    let response = gate_responses.then(|| {
        Arc::new(
            move |context: adam_definitions::approval::ApprovalResponseContext| {
                let family = family.clone();
                Box::pin(async move {
                    let input = context
                        .request
                        .tool_input
                        .as_ref()
                        .ok_or("Schedule approval input is missing.")?;
                    let member = family.member(input)?;
                    if let Some(policy) = policy_for(member, operation)
                        && policy.response_policy().is_some()
                    {
                        let policy = prepared_policy(member, operation, policy);
                        return (policy.response_policy().expect("authored response policy"))(
                            context,
                        )
                        .await;
                    }
                    // The Harness still requires authentication when this shared router is present.
                    Ok(requester_response(&context))
                })
                    as adam_definitions::BoxFuture<
                        'static,
                        Result<ApprovalResponseDecision, BoxError>,
                    >
            },
        ) as adam_definitions::approval::ApprovalResponsePolicy
    });
    Some(Approval::Configured { request, response })
}

async fn execute_member(
    member: &ToolMember,
    operation: ScheduleOperation,
    input: JsonValue,
    context: &dyn adam_definitions::tool::ToolContext,
) -> Result<JsonValue, BoxError> {
    let input = client_input(&member.compiled, &input)?;
    let client = client_for_source(&member.compiled)?.with_abort(context.abort().clone());
    let key = snapshot_key(&member.compiled, operation, context.call_id());
    let name = || {
        input
            .get("name")
            .and_then(JsonValue::as_str)
            .ok_or("Schedule name is required.")
    };
    let value = match operation {
        ScheduleOperation::Create => {
            let Some(PreparedWrite::Create(approved)) = stored(&key) else {
                return Err("Schedule creation has no owned prepared approval snapshot.".into());
            };
            serde_json::to_value(
                client
                    .create_approved(serde_json::from_value(input.clone())?, Some(&approved))
                    .await?,
            )?
        }
        ScheduleOperation::Update => {
            let Some(PreparedWrite::Update(approved)) = stored(&key) else {
                return Err("Schedule update has no owned prepared approval snapshot.".into());
            };
            serde_json::to_value(
                client
                    .update_approved(update_input(&input)?, Some(&approved))
                    .await?,
            )?
        }
        ScheduleOperation::Get => serde_json::to_value(client.get(name()?).await?)?,
        ScheduleOperation::List => serde_json::to_value(
            client
                .list(serde_json::from_value::<ScheduleList>(input.clone())?)
                .await?,
        )?,
        ScheduleOperation::Enable => serde_json::to_value(client.enable(name()?).await?)?,
        ScheduleOperation::Disable => serde_json::to_value(client.disable(name()?).await?)?,
        ScheduleOperation::Invoke => {
            client.invoke(name()?).await?;
            json!({"accepted": true})
        }
        ScheduleOperation::Delete => json!({"deleted": client.delete(name()?).await?}),
    };
    forget(&key);
    Ok(value)
}

/// Resolves every direct operation through the ordinary authored tool registry.
pub fn create_management_tools(
    compiled: &CompiledScheduleCollectionDefinition,
    definition: &Arc<DynamicSchedulesDefinition>,
    owner: AgentSourceOwner,
) -> Result<Vec<ResolvedToolDefinition>, BoxError> {
    create_tool_family(vec![(compiled.clone(), definition.clone())], None, owner)
}

/// One family for the validated named siblings of one actual root source.
pub(crate) fn create_named_management_tools(
    members: Vec<(
        CompiledScheduleCollectionDefinition,
        Arc<DynamicSchedulesDefinition>,
    )>,
    root: &DynamicSchedulesDefinition,
    owner: AgentSourceOwner,
) -> Result<Vec<ResolvedToolDefinition>, BoxError> {
    if members.is_empty() || members.iter().any(|(entry, _)| entry.named_scope.is_none()) {
        return Err("Named schedule tools require declared named children.".into());
    }
    create_tool_family(members, Some(root), owner)
}

fn create_tool_family(
    members: Vec<(
        CompiledScheduleCollectionDefinition,
        Arc<DynamicSchedulesDefinition>,
    )>,
    root: Option<&DynamicSchedulesDefinition>,
    owner: AgentSourceOwner,
) -> Result<Vec<ResolvedToolDefinition>, BoxError> {
    let first = members
        .first()
        .ok_or("Schedule tools require a collection.")?;
    let slot = first.0.tool_slot();
    for (compiled, definition) in &members {
        definition.validate()?;
        if compiled.tool_slot() != slot
            || compiled.source_id != first.0.source_id
            || compiled.logical_path != first.0.logical_path
            || compiled.export_name != first.0.export_name
            || compiled.input_schema != first.0.input_schema
            || compiled.tool != first.0.tool
        {
            return Err("Schedule tool members do not share one compiled root source.".into());
        }
    }
    if first.1.tool == ScheduleToolExposure::Disabled {
        return Ok(Vec::new());
    }
    let description = root.map_or_else(
        || first.1.description.clone(),
        |root| root.description.clone(),
    );
    let family = Arc::new(ToolFamily {
        description,
        members: members
            .into_iter()
            .map(|(compiled, definition)| {
                let scope_description = compiled.named_scope.as_ref().and_then(|selected| {
                    root.and_then(|root| root.scopes.as_ref())
                        .and_then(|scopes| scopes.get(&selected.name))
                        .and_then(|scope| scope.description.clone())
                });
                ToolMember {
                    compiled,
                    definition,
                    scope_description,
                }
            })
            .collect(),
    });
    ScheduleOperation::ALL
        .into_iter()
        .map(|operation| {
            let first = &family.members[0];
            let compiled = &first.compiled;
            let name = format!("{slot}__{}", operation.as_str());
            let execute_family = family.clone();
            let execute = Arc::new(
                move |input: JsonValue, context: Arc<dyn adam_definitions::tool::ToolContext>| {
                    let family = execute_family.clone();
                    Box::pin(async move {
                        let result = match family.member(&input) {
                            Ok(member) => {
                                execute_member(member, operation, input, context.as_ref()).await
                            }
                            Err(error) => Err(error),
                        };
                        result.map(ToolOutcome::Value).map_err(ToolError::from)
                    })
                        as adam_definitions::BoxFuture<'static, Result<ToolOutcome, ToolError>>
                },
            );
            let mut schema = input_schema(operation, &compiled.input_schema);
            if family.named() {
                let names = family
                    .members
                    .iter()
                    .map(|member| {
                        member
                            .compiled
                            .named_scope
                            .as_ref()
                            .expect("named family")
                            .name
                            .clone()
                    })
                    .collect::<Vec<_>>();
                let descriptions = family
                    .members
                    .iter()
                    .map(|member| {
                        let scope = &member
                            .compiled
                            .named_scope
                            .as_ref()
                            .expect("named family")
                            .name;
                        member.scope_description.as_ref().map_or_else(
                            || scope.clone(),
                            |description| format!("{scope}: {description}"),
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ");
                schema
                    .get_mut("properties")
                    .and_then(JsonValue::as_object_mut)
                    .expect("generated properties")
                    .insert(
                        "scope".into(),
                        json!({"type":"string","enum":names,"description":descriptions}),
                    );
                schema
                    .entry("required")
                    .or_insert_with(|| json!([]))
                    .as_array_mut()
                    .expect("generated required")
                    .push(json!("scope"));
            }
            let collection = compiled
                .named_scope
                .as_ref()
                .map_or(compiled.name.as_str(), |scope| scope.definition.as_str());
            let description = format!(
                "{} {} schedules. Stored payloads and creator credentials are not returned.{}",
                operation.as_str(),
                collection,
                family
                    .description
                    .as_ref()
                    .map(|text| format!(" {text}"))
                    .unwrap_or_default()
            );
            let mut tool = ToolDefinition::new(description.clone(), schema.clone(), execute);
            tool.approval = family_approval(family.clone(), operation);
            let compiled_tool = CompiledToolDefinition {
                available_in_subagents: None,
                behavior: None,
                description: description.clone(),
                execution: None,
                export_name: compiled.export_name.clone(),
                has_execute: true,
                has_model_output_projection: false,
                input_schema: Some(schema),
                logical_path: compiled.logical_path.clone(),
                name: name.clone(),
                output_schema: None,
                requires_approval: tool.approval.is_some(),
                source_id: compiled.source_id.clone(),
                workflow_program: None,
                web_search_layout: false,
            };
            Ok(ResolvedToolDefinition {
                name,
                description,
                definition: Some(Arc::new(tool)),
                compiled: Arc::new(compiled_tool),
                owner: owner.clone(),
                source: create_resolved_module_source_ref(
                    &compiled.source_id,
                    &compiled.logical_path,
                    compiled.export_name.as_deref(),
                ),
            })
        })
        .collect()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routed_default_keeps_framework_requester_identity_and_null_semantics() {
        let alice = adam_protocol::SessionAuthContext {
            attributes: Default::default(),
            authenticator: "http".into(),
            issuer: None,
            principal_id: "alice".into(),
            principal_type: "user".into(),
            subject: Some("old".into()),
        };
        let mut changed = alice.clone();
        changed.subject = Some("new".into());
        assert!(requester_matches(Some(&alice), &changed));
        changed.principal_id = "bob".into();
        assert!(!requester_matches(Some(&alice), &changed));
        assert!(requester_matches(None, &changed));
        changed = alice.clone();
        changed.authenticator = "other".into();
        assert!(!requester_matches(Some(&alice), &changed));
        changed = alice.clone();
        changed.issuer = Some("other".into());
        assert!(!requester_matches(Some(&alice), &changed));
        changed = alice.clone();
        changed.principal_type = "service".into();
        assert!(!requester_matches(Some(&alice), &changed));
    }

    #[test]
    fn only_the_exact_declared_routing_field_is_removed_before_client_decoding() {
        let compiled = CompiledScheduleCollectionDefinition {
            name: "jobs/personal".into(),
            description: None,
            input_schema: Default::default(),
            provider_kind: "vercel".into(),
            source_id: "schedules/jobs.rs".into(),
            logical_path: "schedules/jobs.rs".into(),
            export_name: None,
            tool: ScheduleToolExposure::Direct,
            named_scope: Some(adam_compiler::manifest::CompiledScheduleNamedScope {
                definition: "jobs".into(),
                name: "personal".into(),
            }),
        };
        assert!(client_input(&compiled, &json!({"name":"job"})).is_err());
        assert!(client_input(&compiled, &json!({"scope":"toString","name":"job"})).is_err());
        let input = client_input(
            &compiled,
            &json!({"scope":"personal","name":"job","extra":true}),
        )
        .unwrap();
        assert_eq!(input, json!({"name":"job","extra":true}));
        assert!(update_input(&input).is_err());
    }
}
