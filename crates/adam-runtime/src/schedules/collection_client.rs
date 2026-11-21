//! Source-bound schedule management with fresh caller scope on every operation.

use std::sync::Arc;

use adam_compiler::manifest::{CompiledAgentResources, CompiledScheduleCollectionDefinition};
use adam_compiler::module_map::CompiledModuleMap;
use adam_context::keys::*;
use adam_context::{ContextReaderExt, current_context};
use adam_definitions::schedule_collection::*;
use adam_definitions::schedule_provider::*;
use adam_definitions::{CancelToken, Export};
use adam_protocol::{JsonValue, SessionAuth};
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::BoxError;
use crate::compiled_agent_cache::CompiledRuntimeAgentBundle;
use crate::resolve_helpers::{create_resolved_module_source_ref, load_resolved_module_export};
use crate::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use crate::schedules::payload::*;

/// A code-client creation input. Display labels may repeat; returned management names are unique.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleClientCreate {
    pub name: String,
    pub expression: ScheduleTiming,
    pub payload: JsonValue,
}

/// Replacement fields; Some(Null) is a payload replacement, distinct from omission.
#[derive(Clone, Debug)]
pub struct ScheduleClientUpdate {
    pub name: String,
    pub expression: Option<ScheduleTiming>,
    pub payload: Option<JsonValue>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedScheduleCreate {
    pub display_name: String,
    pub expression: ScheduleTiming,
    pub namespace: String,
    pub envelope: ScheduleEnvelope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedScheduleUpdate {
    pub name: String,
    pub namespace: String,
    pub expression: Option<ScheduleTiming>,
    pub envelope: Option<ScheduleEnvelope>,
}

/// A bound declaration, not cached user permission. Every operation reloads current ownership.
#[derive(Clone)]
pub struct ScheduleCollectionClient {
    application: String,
    node_id: Option<String>,
    compiled: CompiledScheduleCollectionDefinition,
    abort: CancelToken,
}

/// Binds a registered declaration from the active native bundle to a management client.
pub fn schedules(
    definition: &Arc<DynamicSchedulesDefinition>,
) -> Result<ScheduleCollectionClient, BoxError> {
    bind_selected(definition, None)
}

/// Selects one declared named scope of the actual root in the active compiled node.
/// The returned client reloads current source and caller scope before every operation.
pub fn schedules_in(
    definition: &Arc<DynamicSchedulesDefinition>,
    scope_name: &str,
) -> Result<ScheduleCollectionClient, BoxError> {
    bind_selected(definition, Some(scope_name))
}

fn bind_selected(
    definition: &DynamicSchedulesDefinition,
    scope_name: Option<&str>,
) -> Result<ScheduleCollectionClient, BoxError> {
    let (bundle, application, entries) = current_declarations()?;
    let bindings = entries
        .into_iter()
        .map(|entry| {
            let root = load_root(&entry, &bundle.module_map, bundle.node_id.as_deref())?;
            // Validate the actual declared child even when the reference chooses another member.
            super::named_scope::materialize(&root, &entry)?;
            Ok((entry, root))
        })
        .collect::<Result<Vec<_>, BoxError>>()?;
    let compiled = select_with_scope(definition, &bindings, scope_name)?.clone();
    Ok(ScheduleCollectionClient {
        application,
        node_id: bundle.node_id.clone(),
        compiled,
        abort: CancelToken::new(),
    })
}

#[cfg(test)]
fn select_declaration<'a>(
    reference: &DynamicSchedulesDefinition,
    bindings: &'a [(
        CompiledScheduleCollectionDefinition,
        Arc<DynamicSchedulesDefinition>,
    )],
) -> Result<&'a CompiledScheduleCollectionDefinition, BoxError> {
    select_with_scope(reference, bindings, None)
}

fn select_with_scope<'a>(
    reference: &DynamicSchedulesDefinition,
    bindings: &'a [(
        CompiledScheduleCollectionDefinition,
        Arc<DynamicSchedulesDefinition>,
    )],
    scope_name: Option<&str>,
) -> Result<&'a CompiledScheduleCollectionDefinition, BoxError> {
    let matches = bindings
        .iter()
        .filter(|(_, live)| live.same_declaration(reference))
        .collect::<Vec<_>>();
    let first = matches.first().ok_or(
        "schedules() requires the actual declared collection export from the active compiled node.",
    )?;
    if matches.iter().any(|(entry, _)| {
        entry.source_id != first.0.source_id
            || entry.logical_path != first.0.logical_path
            || entry.export_name != first.0.export_name
    }) {
        return Err(
            "The schedule declaration has multiple bindings in the active compiled node.".into(),
        );
    }
    match scope_name {
        None if first.0.named_scope.is_some() => {
            Err("This schedule root declares scopes; use schedules_in with a declared name.".into())
        }
        None if matches.len() == 1 => Ok(&first.0),
        None => Err(
            "The schedule declaration has multiple bindings in the active compiled node.".into(),
        ),
        Some(_) if first.0.named_scope.is_none() => {
            Err("This schedule root declares no named scopes.".into())
        }
        Some(name) => {
            let mut selected = matches.iter().filter(|(entry, _)| {
                entry
                    .named_scope
                    .as_ref()
                    .is_some_and(|scope| scope.name == name)
            });
            let result = selected
                .next()
                .ok_or("The requested schedule scope is not declared.")?;
            if selected.next().is_some() {
                return Err("The named schedule scope has multiple compiled bindings.".into());
            }
            Ok(&result.0)
        }
    }
}

pub(crate) fn client_for_source(
    compiled: &CompiledScheduleCollectionDefinition,
) -> Result<ScheduleCollectionClient, BoxError> {
    let (bundle, application, entries) = current_declarations()?;
    if !entries.iter().any(|entry| entry == compiled) {
        return Err(
            "Schedule management source no longer matches the active compiled declaration.".into(),
        );
    }
    load_collection(compiled, &bundle.module_map, bundle.node_id.as_deref())?;
    Ok(ScheduleCollectionClient {
        application,
        node_id: bundle.node_id.clone(),
        compiled: compiled.clone(),
        abort: CancelToken::new(),
    })
}

fn current_declarations() -> Result<
    (
        Arc<CompiledRuntimeAgentBundle>,
        String,
        Vec<CompiledScheduleCollectionDefinition>,
    ),
    BoxError,
> {
    let context = current_context()
        .ok_or("Schedule management requires an active native session context.")?;
    let bundle = context
        .lock()
        .get(&BUNDLE_KEY)
        .cloned()
        .ok_or("Schedule management requires its compiled bundle.")?;
    let manifest = crate::loaders::load_compiled_manifest(
        &crate::runtime_session::get_active_runtime_session(),
        &bundle.compiled_artifacts_source,
    )?;
    let resources: &CompiledAgentResources = match bundle.node_id.as_deref() {
        None | Some("__root__") => &manifest.node.resources,
        Some(id) => manifest
            .subagents
            .iter()
            .find(|node| node.node_id == id)
            .ok_or("Schedule collection node is not deployed.")?
            .resources(),
    };
    Ok((
        bundle,
        manifest.config.name.clone(),
        resources.schedule_collections.clone(),
    ))
}

/// Loads the exact selected module/export and rejects compile/runtime declaration mismatches.
pub fn load_collection(
    compiled: &CompiledScheduleCollectionDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<Arc<DynamicSchedulesDefinition>, BoxError> {
    let root = load_root(compiled, module_map, node_id)?;
    super::named_scope::materialize(&root, compiled)
}

pub(crate) fn load_root(
    compiled: &CompiledScheduleCollectionDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<Arc<DynamicSchedulesDefinition>, BoxError> {
    let source = create_resolved_module_source_ref(
        &compiled.source_id,
        &compiled.logical_path,
        compiled.export_name.as_deref(),
    );
    let Export::DynamicSchedules(definition) =
        load_resolved_module_export(module_map, node_id, &source, "schedule collection")?
    else {
        return Err(
            "The selected schedule collection export has the wrong definition kind.".into(),
        );
    };
    definition.validate()?;
    if definition.provider.kind() != compiled.provider_kind
        || definition.input_schema != compiled.input_schema
        || definition.tool != compiled.tool
    {
        return Err("The live schedule collection does not match its compiled declaration.".into());
    }
    Ok(definition)
}

/// Derives the source-defined namespace without treating it as permission.
pub fn schedule_namespace(
    application: &str,
    collection: &str,
    scope: &ScheduleScope,
) -> Result<String, BoxError> {
    validate_scope(scope)?;
    let bytes = serde_json::to_vec(&("eve-schedule-namespace-v2", application, collection, scope))?;
    Ok(format!(
        "eve-{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(bytes))
    ))
}

fn default_scope(context: &ScheduleScopeContext) -> Result<Option<ScheduleScope>, BoxError> {
    let Some(auth) = context.auth.current.as_ref() else {
        return Ok(None);
    };
    if matches!(auth.principal_type.as_str(), "anonymous" | "runtime") {
        return Ok(None);
    }
    if auth.principal_type == "local-dev" {
        return Ok(Some(ScheduleScope::Key("local-dev".into())));
    }
    let key = serde_json::to_string(&(
        &auth.principal_type,
        &auth.authenticator,
        &auth.issuer,
        &auth.principal_id,
    ))?;
    Ok(Some(ScheduleScope::Key(key)))
}

struct AuthorizedOperation {
    definition: Arc<DynamicSchedulesDefinition>,
    caller: ScheduleScopeContext,
    scope: ScheduleScope,
    provider: ScheduleProviderContext,
}

impl ScheduleCollectionClient {
    pub fn with_abort(mut self, abort: CancelToken) -> Self {
        self.abort = abort;
        self
    }
    async fn authorize(
        &self,
        operation: ScheduleOperation,
        name: Option<&str>,
    ) -> Result<AuthorizedOperation, BoxError> {
        if self.abort.is_cancelled() {
            return Err("Schedule operation was cancelled.".into());
        }
        let (bundle, application, entries) = current_declarations()?;
        if bundle.node_id != self.node_id
            || application != self.application
            || !entries.iter().any(|entry| entry == &self.compiled)
        {
            return Err("Schedule collection source changed before management.".into());
        }
        let definition = load_collection(
            &self.compiled,
            &bundle.module_map,
            bundle.node_id.as_deref(),
        )?;
        let context = current_context().ok_or("Missing schedule caller context.")?;
        let caller = {
            let context = context.lock();
            ScheduleScopeContext {
                application: application.clone(),
                collection: self.compiled.name.clone(),
                scope_name: self
                    .compiled
                    .named_scope
                    .as_ref()
                    .map(|scope| scope.name.clone()),
                operation,
                name: name.map(str::to_string),
                session_id: context.get(&SESSION_ID_KEY).cloned().unwrap_or_default(),
                auth: SessionAuth {
                    current: context.get(&AUTH_KEY).cloned().flatten(),
                    initiator: context.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
                },
                channel_kind: context
                    .get(&CHANNEL_KEY)
                    .map(|channel| channel.kind.clone()),
                continuation_token: context.get(&CONTINUATION_TOKEN_KEY).cloned(),
                channel_metadata: context
                    .get(&CHANNEL_INSTRUMENTATION_KEY)
                    .map(|channel| channel.metadata.clone())
                    .unwrap_or_default(),
                occurrence: context.get(&SCHEDULE_OCCURRENCE_KEY).cloned(),
            }
        };
        let scope = match &definition.scope {
            Some(resolve) => resolve(caller.clone()).await?,
            None => default_scope(&caller)?,
        }
        .ok_or("Schedule operation is not available in this caller's scope.")?;
        let namespace = schedule_namespace(&application, &self.compiled.name, &scope)?;
        let provider = ScheduleProviderContext {
            abort: self.abort.clone(),
            collection: self.compiled.name.clone(),
            namespace,
            operation_id: uuid::Uuid::new_v4().to_string(),
            target: ScheduleDeliveryTarget {
                key: application,
                deliver: None,
            },
        };
        Ok(AuthorizedOperation {
            definition,
            caller,
            scope,
            provider,
        })
    }

    async fn envelope(
        operation: &AuthorizedOperation,
        payload: &JsonValue,
        timing: &ScheduleTiming,
    ) -> Result<ScheduleEnvelope, BoxError> {
        let principal = principal_reference(operation.caller.auth.current.as_ref())?;
        validate_payload(&operation.definition.input_schema, payload)?;
        let payload = match &operation.definition.prepare_payload {
            Some(prepare) => {
                prepare(
                    payload.clone(),
                    SchedulePreparePayloadContext {
                        caller: operation.caller.clone(),
                        expression: timing.clone(),
                    },
                )
                .await?
            }
            None => payload.clone(),
        };
        bounded_snapshot(&ScheduleEnvelope {
            version: 3,
            payload,
            scope: operation.scope.clone(),
            principal,
        })
    }

    pub async fn prepare_create(
        &self,
        input: &ScheduleClientCreate,
    ) -> Result<PreparedScheduleCreate, BoxError> {
        let display_name = validate_name(&input.name)?;
        validate_timing(&input.expression)?;
        let operation = self
            .authorize(ScheduleOperation::Create, Some(&display_name))
            .await?;
        let expression = resolve_timing(&input.expression)?;
        operation
            .definition
            .provider
            .validate_expression(&expression)?;
        let envelope = Self::envelope(&operation, &input.payload, &input.expression).await?;
        bounded_snapshot(&PreparedScheduleCreate {
            display_name,
            expression: input.expression.clone(),
            namespace: operation.provider.namespace,
            envelope,
        })
    }

    pub async fn create(&self, input: ScheduleClientCreate) -> Result<ScheduleRecord, BoxError> {
        self.create_approved(input, None).await
    }

    pub(crate) async fn create_approved(
        &self,
        input: ScheduleClientCreate,
        approved: Option<&PreparedScheduleCreate>,
    ) -> Result<ScheduleRecord, BoxError> {
        let prepared = self.prepare_create(&input).await?;
        if approved.is_some_and(|expected| expected != &prepared) {
            return Err("The prepared schedule changed; request a new creation approval.".into());
        }
        let operation = self
            .authorize(ScheduleOperation::Create, Some(&prepared.display_name))
            .await?;
        // Scope and creator are rechecked across preparation awaits, before the only mutation.
        let principal = principal_reference(operation.caller.auth.current.as_ref())?;
        if operation.provider.namespace != prepared.namespace
            || principal != prepared.envelope.principal
            || operation.scope != prepared.envelope.scope
        {
            return Err("Schedule caller or scope changed before creation.".into());
        }
        let expression = resolve_timing(&prepared.expression)?;
        operation
            .definition
            .provider
            .validate_expression(&expression)?;
        let name = format!(
            "{}--{}",
            &prepared.display_name[..prepared.display_name.len().min(218)],
            uuid::Uuid::new_v4()
        );
        operation
            .definition
            .provider
            .create(
                operation.provider,
                ScheduleCreate {
                    name,
                    expression,
                    payload: serde_json::to_value(prepared.envelope)?,
                },
            )
            .await
    }

    pub async fn prepare_update(
        &self,
        input: &ScheduleClientUpdate,
    ) -> Result<PreparedScheduleUpdate, BoxError> {
        let name = validate_name(&input.name)?;
        if input.expression.is_none() && input.payload.is_none() {
            return Err("Schedule update requires timing or a payload replacement.".into());
        }
        if let Some(timing) = &input.expression {
            validate_timing(timing)?;
        }
        let operation = self
            .authorize(ScheduleOperation::Update, Some(&name))
            .await?;
        let record = operation
            .definition
            .provider
            .get(operation.provider.clone(), name.clone())
            .await?
            .ok_or("Schedule was not found.")?;
        let timing = match input.expression.clone() {
            Some(timing) => timing,
            None => match record.expression {
                ScheduleExpression::Cron {
                    cron,
                    timezone,
                    jitter,
                } => ScheduleTiming::Cron {
                    cron,
                    timezone,
                    jitter,
                },
                ScheduleExpression::Single { at, timezone } => {
                    ScheduleTiming::Single { at, timezone }
                }
            },
        };
        operation
            .definition
            .provider
            .validate_expression(&resolve_timing(&timing)?)?;
        let envelope = match &input.payload {
            Some(payload) => Some(Self::envelope(&operation, payload, &timing).await?),
            None => None,
        };
        bounded_snapshot(&PreparedScheduleUpdate {
            name,
            namespace: operation.provider.namespace,
            expression: input.expression.clone(),
            envelope,
        })
    }

    pub async fn update(&self, input: ScheduleClientUpdate) -> Result<ScheduleRecord, BoxError> {
        self.update_approved(input, None).await
    }

    pub(crate) async fn update_approved(
        &self,
        input: ScheduleClientUpdate,
        approved: Option<&PreparedScheduleUpdate>,
    ) -> Result<ScheduleRecord, BoxError> {
        let prepared = self.prepare_update(&input).await?;
        if approved.is_some_and(|expected| expected != &prepared) {
            return Err("The prepared schedule changed; request a new update approval.".into());
        }
        let operation = self
            .authorize(ScheduleOperation::Update, Some(&prepared.name))
            .await?;
        if operation.provider.namespace != prepared.namespace {
            return Err("Schedule scope changed before update.".into());
        }
        if let Some(envelope) = &prepared.envelope
            && (principal_reference(operation.caller.auth.current.as_ref())? != envelope.principal
                || operation.scope != envelope.scope)
        {
            return Err("Schedule creator changed before update.".into());
        }
        let expression = prepared
            .expression
            .as_ref()
            .map(resolve_timing)
            .transpose()?;
        operation
            .definition
            .provider
            .update(
                operation.provider,
                prepared.name,
                SchedulePatch {
                    expression,
                    payload: prepared.envelope.map(serde_json::to_value).transpose()?,
                },
            )
            .await
    }

    pub async fn get(&self, name: &str) -> Result<Option<ScheduleRecord>, BoxError> {
        let name = validate_name(name)?;
        let op = self.authorize(ScheduleOperation::Get, Some(&name)).await?;
        op.definition.provider.get(op.provider, name).await
    }
    pub async fn list(&self, input: ScheduleList) -> Result<SchedulePage, BoxError> {
        if input.limit.is_some_and(|limit| !(1..=100).contains(&limit)) {
            return Err("Schedule list limit must be 1 through 100.".into());
        }
        let op = self.authorize(ScheduleOperation::List, None).await?;
        op.definition.provider.list(op.provider, input).await
    }
    pub async fn enable(&self, name: &str) -> Result<ScheduleRecord, BoxError> {
        let name = validate_name(name)?;
        let op = self
            .authorize(ScheduleOperation::Enable, Some(&name))
            .await?;
        op.definition.provider.enable(op.provider, name).await
    }
    pub async fn disable(&self, name: &str) -> Result<ScheduleRecord, BoxError> {
        let name = validate_name(name)?;
        let op = self
            .authorize(ScheduleOperation::Disable, Some(&name))
            .await?;
        op.definition.provider.disable(op.provider, name).await
    }
    pub async fn invoke(&self, name: &str) -> Result<(), BoxError> {
        let name = validate_name(name)?;
        let op = self
            .authorize(ScheduleOperation::Invoke, Some(&name))
            .await?;
        op.definition.provider.invoke(op.provider, name).await
    }
    pub async fn delete(&self, name: &str) -> Result<bool, BoxError> {
        let name = validate_name(name)?;
        let op = self
            .authorize(ScheduleOperation::Delete, Some(&name))
            .await?;
        op.definition.provider.delete(op.provider, name).await
    }
}

#[cfg(test)]
mod declaration_binding_tests {
    use super::*;

    fn definition() -> Arc<DynamicSchedulesDefinition> {
        let provider = Arc::new(
            crate::schedules::vercel::VercelScheduleProvider::new(
                "http://127.0.0.1:1",
                Arc::new(|| {
                    Box::pin(async { panic!("binding must not read provider credentials") })
                }),
            )
            .unwrap(),
        );
        let mut definition = DynamicSchedulesDefinition::new(
            Default::default(),
            provider,
            Arc::new(|_| Box::pin(async { panic!("binding must not authorize an occurrence") })),
            Arc::new(|_| Box::pin(async { panic!("binding must not run an occurrence") })),
        );
        definition.id = Some("jobs".into());
        Arc::new(definition)
    }

    fn descriptor() -> CompiledScheduleCollectionDefinition {
        CompiledScheduleCollectionDefinition {
            name: "jobs".into(),
            description: None,
            input_schema: Default::default(),
            provider_kind: "vercel".into(),
            source_id: "source:schedules/jobs.rs".into(),
            logical_path: "schedules/jobs.rs".into(),
            export_name: None,
            named_scope: None,
            tool: ScheduleToolExposure::Direct,
        }
    }

    #[test]
    fn scoped_declaration_binds_while_fresh_lookalikes_refuse_and_clone_fields_are_not_authority() {
        let original = definition();
        let Export::DynamicSchedules(scoped) =
            adam_definitions::extension_scoped_export::scope_export(
                Export::DynamicSchedules(original.clone()),
                &Default::default(),
            )
        else {
            panic!("dynamic schedule expected")
        };
        assert!(!Arc::ptr_eq(&original, &scoped));
        let actual = descriptor();
        let bindings = vec![(actual.clone(), scoped)];
        assert_eq!(select_declaration(&original, &bindings).unwrap(), &actual);
        let mut lookalike = DynamicSchedulesDefinition::new(
            original.input_schema.clone(),
            original.provider.clone(),
            original.auth.clone(),
            original.run.clone(),
        );
        lookalike.id = original.id.clone();
        assert!(select_declaration(&lookalike, &bindings).is_err());
        let mut changed = original.as_ref().clone();
        changed.id = Some("foreign".into());
        changed
            .input_schema
            .insert("foreign".into(), JsonValue::Bool(true));
        changed.provider = definition().provider.clone();
        changed.scope = Some(Arc::new(|_| {
            Box::pin(async { panic!("argument clone scope is not deployed policy") })
        }));
        changed.tool = ScheduleToolExposure::Disabled;
        changed.approval.insert(
            ScheduleOperation::Create,
            adam_definitions::approval::Approval::never(),
        );
        assert_eq!(select_declaration(&changed, &bindings).unwrap(), &actual);
    }

    #[test]
    fn ambiguous_declaration_clones_refuse_even_when_one_is_the_exact_live_arc() {
        let original = definition();
        let first = descriptor();
        let mut second = first.clone();
        second.source_id = "source:schedules/other.rs".into();
        second.logical_path = "schedules/other.rs".into();
        let bindings = vec![
            (first, original.clone()),
            (second, Arc::new(original.as_ref().clone())),
        ];
        assert!(
            select_declaration(&original, &bindings)
                .unwrap_err()
                .to_string()
                .contains("multiple bindings")
        );
    }

    #[test]
    fn named_selection_requires_one_actual_root_and_an_explicit_declared_child() {
        use adam_compiler::manifest::CompiledScheduleNamedScope;
        let original = definition();
        let mut personal = descriptor();
        personal.name = "jobs/personal".into();
        personal.named_scope = Some(CompiledScheduleNamedScope {
            definition: "jobs".into(),
            name: "personal".into(),
        });
        let mut channel = personal.clone();
        channel.name = "team-jobs".into();
        channel.named_scope.as_mut().unwrap().name = "channel".into();
        let bindings = vec![
            (personal.clone(), original.clone()),
            (channel, original.clone()),
        ];
        assert!(select_with_scope(&original, &bindings, None).is_err());
        assert_eq!(
            select_with_scope(&original, &bindings, Some("personal")).unwrap(),
            &personal
        );
        assert!(select_with_scope(&original, &bindings, Some("toString")).is_err());
        assert!(select_with_scope(&definition(), &bindings, Some("personal")).is_err());
        let mut foreign = personal.clone();
        foreign.source_id = "foreign".into();
        let ambiguous = vec![(personal, original.clone()), (foreign, original.clone())];
        assert!(select_with_scope(&original, &ambiguous, Some("personal")).is_err());
    }

    #[test]
    fn named_overlay_preserves_provider_and_rejects_removed_or_changed_live_children() {
        use adam_compiler::manifest::CompiledScheduleNamedScope;
        let mut root = definition().as_ref().clone();
        let mut child = ScheduleNamedScope::new(Arc::new(|caller| {
            assert_eq!(caller.scope_name.as_deref(), Some("personal"));
            Box::pin(async { Ok(Some(ScheduleScope::Key("current".into()))) })
        }));
        child.id = Some("old-personal-jobs".into());
        root.scopes = Some(std::collections::BTreeMap::from([(
            "personal".into(),
            child,
        )]));
        let root = Arc::new(root);
        let mut compiled = descriptor();
        compiled.name = "old-personal-jobs".into();
        compiled.named_scope = Some(CompiledScheduleNamedScope {
            definition: "jobs".into(),
            name: "personal".into(),
        });
        let live = super::super::named_scope::materialize(&root, &compiled).unwrap();
        assert!(Arc::ptr_eq(&live.provider, &root.provider));
        assert!(live.same_declaration(&root));
        let caller = ScheduleScopeContext {
            application: "app".into(),
            collection: compiled.name.clone(),
            scope_name: None,
            operation: ScheduleOperation::Get,
            name: None,
            session_id: "session".into(),
            auth: Default::default(),
            channel_kind: None,
            continuation_token: None,
            channel_metadata: Default::default(),
            occurrence: None,
        };
        assert_eq!(
            futures::executor::block_on(live.scope.as_ref().unwrap()(caller)).unwrap(),
            Some(ScheduleScope::Key("current".into()))
        );
        compiled.name = "jobs/personal".into();
        assert!(super::super::named_scope::materialize(&root, &compiled).is_err());
        compiled.name = "old-personal-jobs".into();
        compiled.named_scope.as_mut().unwrap().name = "missing".into();
        assert!(super::super::named_scope::materialize(&root, &compiled).is_err());
    }
}
