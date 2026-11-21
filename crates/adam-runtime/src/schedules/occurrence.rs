//! Verified service occurrences revalidate the stored creator before native Session admission.

use std::sync::Arc;

use adam_channel::runtime::SharedRuntime;
use adam_compiler::manifest::CompiledScheduleCollectionDefinition;
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::schedule_collection::*;
use adam_definitions::schedule_provider::*;
use adam_definitions::{BoxError, BoxFuture, CancelToken};
use adam_protocol::SessionAuthContext;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::compiled_agent_cache::CompiledRuntimeAgentBundle;
use crate::runtime_context_keys::BUNDLE_KEY;
use crate::schedules::collection_client::load_collection;
use crate::schedules::payload::*;
use crate::schedules::vercel::VercelScheduleProvider;
use crate::schedules::vercel_queue::QueueDelivery;

/// Application topic derived from the real compiled application name.
pub fn schedule_queue_topic(application: &str) -> Result<String, BoxError> {
    let application = application.trim();
    if application.is_empty() {
        return Err("Schedule application must not be empty.".into());
    }
    Ok(format!(
        "__eve_schedule_{}",
        &hex::encode(Sha256::digest(application.as_bytes()))[..32]
    ))
}

fn permanent(message: impl Into<String>) -> BoxError {
    Box::new(PermanentScheduleError(message.into()))
}

#[derive(Debug, thiserror::Error)]
#[error("Schedule failure notification did not complete.")]
struct NotificationError(#[source] BoxError);

async fn notify_permanent_failure(
    definition: &DynamicSchedulesDefinition,
    occurrence: &ScheduleOccurrenceIdentity,
    error: &BoxError,
) -> Result<(), BoxError> {
    if error.downcast_ref::<PermanentScheduleError>().is_some()
        && let Some(failed) = &definition.on_failed
    {
        failed(ScheduleOccurrenceEvent {
            occurrence: occurrence.clone(),
            reason: Some(error.to_string()),
        })
        .await
        .map_err(|error| Box::new(NotificationError(error)) as BoxError)?;
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduledMessage {
    source: String,
    name: String,
    namespace: String,
    schedule_id: String,
    execution_id: Option<String>,
    scheduled_at: Option<String>,
    fired_at: Option<String>,
    payload: StoredSchedulePayload,
}

struct DeliveredScheduleHandle {
    provider: Arc<dyn ScheduleProvider>,
    context: ScheduleProviderContext,
    name: String,
}

impl ScheduleHandle for DeliveredScheduleHandle {
    fn disable(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            let mut context = self.context.clone();
            context.operation_id = uuid::Uuid::new_v4().to_string();
            self.provider.disable(context, self.name.clone()).await?;
            Ok(())
        })
    }
    fn delete(&self) -> BoxFuture<'_, Result<bool, BoxError>> {
        let mut context = self.context.clone();
        context.operation_id = uuid::Uuid::new_v4().to_string();
        self.provider.delete(context, self.name.clone())
    }
}

/// Resolves attributes only onto the captured identity; no returned identity may replace it.
pub fn resolve_creator_auth(
    result: ScheduleAuthResult,
    principal: &SchedulePrincipalReference,
) -> Result<SessionAuthContext, BoxError> {
    validate_principal(principal).map_err(|_| permanent("Invalid stored schedule creator."))?;
    let attributes = match result {
        ScheduleAuthResult::Denied => {
            return Err(permanent("The schedule creator is no longer authorized."));
        }
        ScheduleAuthResult::Attributes(attributes) => attributes,
        ScheduleAuthResult::Identity(identity) => {
            if identity.principal_type != principal.principal_type
                || identity.authenticator != principal.authenticator
                || identity.issuer != principal.issuer
                || identity.principal_id != principal.principal_id
                || identity.subject != principal.subject
            {
                return Err(permanent(
                    "Schedule execution auth does not match the captured creator.",
                ));
            }
            identity.attributes
        }
    };
    Ok(SessionAuthContext {
        attributes,
        authenticator: principal.authenticator.clone(),
        issuer: principal.issuer.clone(),
        principal_id: principal.principal_id.clone(),
        principal_type: principal.principal_type.clone(),
        subject: principal.subject.clone(),
    })
}

/// Source-owned inputs for a message received through the configured authenticated Queue client.
pub struct ScheduledOccurrenceInput<'a> {
    pub bundle: Arc<CompiledRuntimeAgentBundle>,
    pub runtime: SharedRuntime,
    pub application: &'a str,
    pub collections: &'a [CompiledScheduleCollectionDefinition],
    pub delivery: &'a QueueDelivery,
    pub provider: &'a VercelScheduleProvider,
    pub abort: &'a CancelToken,
}

/// Verifies the actual service resource before invoking either creator auth or authored work.
pub async fn dispatch_queue_occurrence(
    input: ScheduledOccurrenceInput<'_>,
) -> Result<(), BoxError> {
    let expected_topic = schedule_queue_topic(input.application)?;
    if input.delivery.topic() != expected_topic {
        return Err(permanent(
            "Schedule delivery topic does not match this application.",
        ));
    }
    let bytes = serde_json::to_vec(input.delivery.payload())?;
    if bytes.len() > MAX_SCHEDULE_MESSAGE_BYTES {
        return Err(permanent(
            "Schedule queue message exceeds its payload limit.",
        ));
    }
    let message: ScheduledMessage = serde_json::from_slice(&bytes)
        .map_err(|_| permanent("Invalid scheduled queue message."))?;
    if message.source != "dynamic"
        || message.payload.eve.version != 1
        || message.payload.eve.application != input.application
        || message.payload.payload.version != 3
        || [&message.name, &message.namespace, &message.schedule_id]
            .iter()
            .any(|v| v.trim().is_empty())
    {
        return Err(permanent(
            "Scheduled delivery does not match this deployed application.",
        ));
    }
    let compiled = input
        .collections
        .iter()
        .find(|entry| entry.name == message.payload.eve.collection)
        .ok_or_else(|| permanent("Schedule collection is not deployed by this application."))?;
    let definition = load_collection(
        compiled,
        &input.bundle.module_map,
        input.bundle.node_id.as_deref(),
    )?;
    let provider = definition
        .provider
        .as_any()
        .downcast_ref::<VercelScheduleProvider>()
        .ok_or_else(|| permanent("Schedule collection does not use this configured provider."))?;
    if !provider.shares_backend(input.provider) {
        return Err(permanent(
            "Schedule collection provider binding does not match this consumer.",
        ));
    }
    let occurrence = ScheduleOccurrenceIdentity {
        collection: compiled.name.clone(),
        name: message.name.clone(),
        schedule_id: message.schedule_id.clone(),
        execution_id: message
            .execution_id
            .unwrap_or_else(|| input.delivery.message_id().to_string()),
        scheduled_at: message
            .scheduled_at
            .or(message.fired_at)
            .unwrap_or_else(|| input.delivery.timestamp().to_string()),
    };
    if occurrence.execution_id.trim().is_empty()
        || chrono::DateTime::parse_from_rfc3339(&occurrence.scheduled_at).is_err()
    {
        return Err(permanent("Invalid schedule occurrence identity."));
    }
    // The handle becomes available only after the actual authenticated service lookup matches.
    let resource = provider
        .get_delivery_resource(&message.name, &message.namespace, input.abort)
        .await?;
    let Some(resource) = resource else {
        let error = permanent("Scheduled resource no longer exists.");
        notify_permanent_failure(&definition, &occurrence, &error).await?;
        return Err(error);
    };
    if resource.record.schedule_id != message.schedule_id
        || resource.record.name != message.name
        || resource.namespace != message.namespace
        || resource.source != "dynamic"
        || resource.target_topic.as_deref() != Some(expected_topic.as_str())
    {
        let error = permanent("Schedule resource does not match the received occurrence.");
        notify_permanent_failure(&definition, &occurrence, &error).await?;
        return Err(error);
    }
    let context = ScheduleProviderContext {
        abort: input.abort.clone(),
        collection: compiled.name.clone(),
        namespace: message.namespace,
        operation_id: uuid::Uuid::new_v4().to_string(),
        target: ScheduleDeliveryTarget {
            key: input.application.to_string(),
            deliver: None,
        },
    };
    let schedule: Arc<dyn ScheduleHandle> = Arc::new(DeliveredScheduleHandle {
        provider: definition.provider.clone(),
        context,
        name: message.name,
    });
    let mut scope = ContextContainer::new();
    scope.set(&BUNDLE_KEY, input.bundle.clone());
    scoped(share(scope), async {
        let outcome: Result<(), BoxError> = async {
            validate_scope(&message.payload.payload.scope)
                .map_err(|_| permanent("Invalid stored schedule scope."))?;
            validate_principal(&message.payload.payload.principal)
                .map_err(|_| permanent("Invalid stored schedule creator."))?;
            if definition.prepare_payload.is_none() {
                validate_payload(&definition.input_schema, &message.payload.payload.payload)
                    .map_err(|_| permanent("Stored schedule payload is invalid."))?;
            }
            let auth = resolve_creator_auth(
                (definition.auth)(ScheduleAuthContext {
                    principal: message.payload.payload.principal.clone(),
                    payload: message.payload.payload.payload.clone(),
                    occurrence: occurrence.clone(),
                    schedule: schedule.clone(),
                })
                .await?,
                &message.payload.payload.principal,
            )?;
            if input.abort.is_cancelled() {
                return Err("Scheduled occurrence was cancelled before dispatch.".into());
            }
            let dispatcher = adam_channel::schedule::ScheduleDispatcher::new(
                input.runtime,
                input.bundle.all_channels(),
            );
            dispatcher
                .trigger_collection(adam_channel::schedule::ScheduleCollectionDispatchInput {
                    collection_id: compiled.name.clone(),
                    definition: definition.clone(),
                    payload: message.payload.payload.payload,
                    occurrence: occurrence.clone(),
                    auth,
                    schedule,
                })
                .await?;
            if let Some(dispatched) = &definition.on_dispatched {
                dispatched(ScheduleOccurrenceEvent {
                    occurrence: occurrence.clone(),
                    reason: None,
                })
                .await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = &outcome {
            notify_permanent_failure(&definition, &occurrence, error).await?;
        }
        outcome
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fresh_attributes_do_not_replace_the_stored_creator() {
        let principal = SchedulePrincipalReference {
            principal_type: "user".into(),
            authenticator: "http".into(),
            issuer: Some("issuer".into()),
            principal_id: "alice".into(),
            subject: Some("subject".into()),
        };
        let alice = resolve_creator_auth(
            ScheduleAuthResult::Attributes(Default::default()),
            &principal,
        )
        .unwrap();
        assert_eq!(alice.principal_id, "alice");
        for field in 0..5 {
            let mut wrong = alice.clone();
            match field {
                0 => wrong.principal_type = "runtime".into(),
                1 => wrong.authenticator = "other".into(),
                2 => wrong.issuer = None,
                3 => wrong.principal_id = "bob".into(),
                _ => wrong.subject = None,
            };
            assert!(
                resolve_creator_auth(ScheduleAuthResult::Identity(wrong), &principal)
                    .unwrap_err()
                    .downcast_ref::<PermanentScheduleError>()
                    .is_some()
            );
        }
        assert!(resolve_creator_auth(ScheduleAuthResult::Denied, &principal).is_err());
    }
}
