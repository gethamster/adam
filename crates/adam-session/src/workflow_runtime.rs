//! The runtime ingress (`execution/workflow-runtime.ts`).
//!
//! [`SessionRuntime`] is the one object routes and the subagent tool wrapper talk to. Creating a
//! session starts the entry workflow; every command is a hook resume into the session's inbox;
//! the event stream is the run's own append-only stream.
//!
//! New runs derive terminal payload retention from the initialized capture decision: both content
//! directions use the backend default, otherwise payloads expire when the session ends. Authored
//! `experimental.workflow.retention` overrides this choice (`"default"` preserves completed
//! history independently of tracing). Existing runs keep their stored retention; active history
//! remains available under either policy.

use std::sync::Arc;

use adam_channel::BoxError;
use adam_channel::runtime::{EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime};
use adam_context::{ContextReaderExt, serialize_context};
use adam_protocol::stable_workflow_names::workflow_entry_workflow_id;
use adam_protocol::{
    CancelTurnResult, GetEventStreamOptions, JsonValue, ResetSessionResult, SessionCommand,
    SessionCommandResult, SessionMaintenanceResult, SessionSendCommandResult,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::attributes::EveAttributeValue;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_workflow::{
    Engine, HookPurpose, RunReadableOptions, StartHook, StartOptions, WorkflowError, WorldError,
};

use crate::error::{SessionError, SessionResult};
use crate::eve_workflow_attributes::{
    SessionIdentitySummary, SubagentRootAttributesInput, build_session_attributes,
    build_subagent_root_attributes, read_parent_lineage,
};
use crate::ndjson_stream::{parse_ndjson_event_stream, snapshot_ndjson_events};
use crate::runtime_context::build_run_context;
use crate::session::entry_input::{
    ActivityCollectorStart, SessionStartClaim, WorkflowEntryInput, WorkflowEntryMessage,
};
use crate::session::timeout::DEFAULT_SESSION_TIMEOUT_MS;
use crate::session_inbox::address::{session_command_hook_token, session_inbox_hook_token};
use crate::session_inbox::resume::{
    SessionAddress, SessionInboxOwner, resolve_session_inbox, resolve_session_inbox_owner,
    resume_session_inbox_owner, validate_session_inbox_owner, wait_for_hook_release,
    wait_for_run_settled,
};

/// Captured only at creation, before on_message's dispatch identity can become session auth.
fn session_owner_attributes(
    audience_auth: &Option<Option<adam_protocol::SessionAuthContext>>,
) -> std::collections::BTreeMap<String, EveAttributeValue> {
    match audience_auth.as_ref().and_then(Option::as_ref) {
        Some(auth) if auth.principal_type != "anonymous" && !auth.principal_id.is_empty() => {
            std::collections::BTreeMap::from([(
                adam_channel::invocation::SESSION_OWNER_ATTRIBUTE.to_string(),
                EveAttributeValue::Text(adam_channel::invocation::invocation_owner_key(Some(auth))),
            )])
        }
        _ => Default::default(),
    }
}

/// How long a root session's activity collector lives when the session itself has no deadline
/// (`DEFAULT_ACTIVITY_COLLECTOR_RETENTION_MS`).
pub const DEFAULT_ACTIVITY_COLLECTOR_RETENTION_MS: i64 = 24 * 60 * 60 * 1_000;

/// The origin the activity sink falls back to outside a served deployment with no public URL
/// configured (eve's `http://localhost:3000`).
const DEFAULT_ACTIVITY_SINK_ORIGIN: &str = "http://localhost:3000";

/// The opaque, unguessable token an activity sink URL addresses its collector by: 32 random
/// bytes, base64url without padding (43 characters).
fn random_activity_token() -> String {
    use base64::Engine as _;
    let bytes: [u8; 32] = rand::random();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// How a [`SessionRuntime`] finds the compiled artifacts of the agent it runs.
#[derive(Clone, Debug)]
pub struct SessionRuntimeConfig {
    pub compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    /// Graph node this runtime starts sessions for; `None` for the root agent.
    pub node_id: Option<String>,
    /// Session lifetime in milliseconds; `None` uses the 30-day default, `Some(None)` disables
    /// the deadline entirely.
    pub session_timeout_ms: Option<Option<i64>>,
    /// Model calls one durable step may run before committing.
    pub model_calls_per_step: u32,
}

impl Default for SessionRuntimeConfig {
    fn default() -> Self {
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            node_id: None,
            session_timeout_ms: None,
            model_calls_per_step: 1,
        }
    }
}

const INBOX_OWNER_CACHE_CAPACITY: usize = 10_000;

/// Runtime-local insertion order, not an LRU or a permission/lease cache.
#[derive(Default)]
struct InboxOwners(parking_lot::Mutex<indexmap::IndexMap<String, SessionInboxOwner>>);

impl InboxOwners {
    fn get(&self, token: &str) -> Option<SessionInboxOwner> {
        self.0.lock().get(token).cloned()
    }
    fn remove(&self, token: &str) {
        self.0.lock().shift_remove(token);
    }
    fn insert(&self, token: String, owner: SessionInboxOwner) {
        let mut entries = self.0.lock();
        if !entries.contains_key(&token) && entries.len() == INBOX_OWNER_CACHE_CAPACITY {
            entries.shift_remove_index(0);
        }
        entries.insert(token, owner);
    }
}

/// The workflow-backed runtime: one durable run per session.
pub struct SessionRuntime {
    engine: Arc<Engine>,
    config: SessionRuntimeConfig,
    inbox_owners: InboxOwners,
    /// Dynamic `defineAgent` result every session this runtime starts runs under
    /// (`createWorkflowRuntime({ dynamicSubagentAgentConfig })`). Set only on the child runtime a
    /// dynamic subagent dispatch builds.
    dynamic_subagent_agent_config: Option<adam_context::keys::DynamicSubagentAgentConfig>,
    agent_session_runtime_overrides: Option<adam_context::keys::AgentSessionRuntimeOverrides>,
}

impl std::fmt::Debug for SessionRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionRuntime")
            .field("deployment_id", &self.engine.deployment_id())
            .field("node_id", &self.config.node_id)
            .finish()
    }
}

impl SessionRuntime {
    /// Creates a runtime over `engine`. The caller must have registered the session workflows
    /// (see [`crate::workflow_registry::register_session_workflows`]) on the engine's registry.
    pub fn new(engine: Arc<Engine>, config: SessionRuntimeConfig) -> Arc<Self> {
        Arc::new(SessionRuntime {
            engine,
            config,
            inbox_owners: InboxOwners::default(),
            dynamic_subagent_agent_config: None,
            agent_session_runtime_overrides: None,
        })
    }

    /// The same runtime with a dynamic subagent agent config every session it starts inherits
    /// (`createWorkflowRuntime({ dynamicSubagentAgentConfig })`). The config lands on the child's
    /// durable context under `eve.dynamicSubagentAgentConfig`, where
    /// [`crate::effective_agent_config::resolve_effective_agent_runtime`] reads it.
    pub fn with_dynamic_subagent_agent_config(
        self: &Arc<Self>,
        config: Option<adam_context::keys::DynamicSubagentAgentConfig>,
    ) -> Arc<Self> {
        Arc::new(SessionRuntime {
            engine: self.engine.clone(),
            config: self.config.clone(),
            inbox_owners: InboxOwners::default(),
            dynamic_subagent_agent_config: config,
            agent_session_runtime_overrides: self.agent_session_runtime_overrides.clone(),
        })
    }

    /// Binds a normalized model to every session started by this local child runtime.
    pub fn with_agent_session_runtime_overrides(
        self: &Arc<Self>,
        overrides: Option<adam_context::keys::AgentSessionRuntimeOverrides>,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine: self.engine.clone(),
            config: self.config.clone(),
            inbox_owners: InboxOwners::default(),
            dynamic_subagent_agent_config: self.dynamic_subagent_agent_config.clone(),
            agent_session_runtime_overrides: overrides,
        })
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    pub fn config(&self) -> &SessionRuntimeConfig {
        &self.config
    }

    /// The session timeout a new session arms, in milliseconds (`None` disables it).
    ///
    /// eve reads `resolveEffectiveAgentRuntime(bundle, ctx).limits.sessionTimeoutMs`: a dynamic
    /// subagent selection's own limits, else the bundled agent's authored limits. A dynamic
    /// selection's timeout wins over this runtime's configured one; the configured value (the
    /// host's resolved root limit or its environment override) wins over the bundle.
    fn session_timeout_ms(
        &self,
        bundle: &adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle,
    ) -> Option<i64> {
        let from_limit = |limit: adam_protocol::Limit<u64>| match limit {
            adam_protocol::Limit::Value(value) => Some(value as i64),
            adam_protocol::Limit::Off(_) => None,
        };
        let dynamic = self
            .dynamic_subagent_agent_config
            .as_ref()
            .and_then(|config| config.limits.as_ref())
            .and_then(|limits| limits.session_timeout_ms);
        if let Some(limit) = dynamic {
            return from_limit(limit);
        }
        if let Some(value) = self.config.session_timeout_ms {
            return value;
        }
        let authored = if self.dynamic_subagent_agent_config.is_some() {
            None
        } else {
            bundle
                .resolved_agent()
                .config
                .as_ref()
                .and_then(|config| config.limits.as_ref())
                .and_then(|limits| limits.session_timeout_ms)
        };
        match authored {
            Some(limit) => from_limit(limit),
            None => Some(DEFAULT_SESSION_TIMEOUT_MS),
        }
    }

    async fn assert_history_readable(&self, session_id: &str) -> Result<(), BoxError> {
        let metadata = self.engine.store().get_run_metadata(session_id).await?;
        // `expired_at` is a tombstone marker, not the retention deadline. Another store's
        // clock may be ahead of this engine; a purged run never becomes readable again.
        if metadata.expired_at.is_some() {
            return Err(Box::new(adam_workflow::WorldError::RunExpired(
                session_id.into(),
            )));
        }
        Ok(())
    }

    async fn start_session(
        &self,
        input: RunInput,
        diagnostic_capabilities: &mut Vec<String>,
        modern: bool,
        acceptance: &mut Option<adam_channel::delivery::AcceptedCommand>,
    ) -> SessionResult<String> {
        if !self.engine.store().supports_atomic_start_hook() {
            return Err(WorldError::InvalidRequest(
                "The workflow store does not support atomic start hooks.".into(),
            )
            .into());
        }
        const START_ATTEMPTS: usize = 3;
        for _ in 0..START_ATTEMPTS {
            if let Some(owner) = self
                .start_session_attempt(input.clone(), diagnostic_capabilities, modern, acceptance)
                .await?
            {
                return Ok(owner);
            }
        }
        Err(SessionError::HookNotFound(
            "Session start owner disappeared.".into(),
        ))
    }

    async fn start_session_attempt(
        &self,
        input: RunInput,
        diagnostic_capabilities: &mut Vec<String>,
        modern: bool,
        acceptance: &mut Option<adam_channel::delivery::AcceptedCommand>,
    ) -> SessionResult<Option<String>> {
        adam_protocol::session::validate_delivery_idempotency_key(input.idempotency_key.as_deref())
            .map_err(|error| SessionError::message(error.to_string()))?;
        adam_protocol::validate_session_history(input.input.history.as_deref().unwrap_or_default())
            .map_err(|error| SessionError::message(error.to_string()))?;
        let submission_id = crate::invocation_start::submission_run_id(&input);
        if let (Some(run_id), Some(metadata)) = (&submission_id, &input.external_invocation)
            && let Some(existing) =
                crate::invocation_start::recover_submission(&self.engine, run_id, metadata).await?
        {
            return Ok(Some(existing));
        }
        let bundle = get_compiled_runtime_agent_bundle(
            &self.config.compiled_artifacts_source,
            self.config.node_id.as_deref(),
        )
        .await
        .map_err(SessionError::from_box)?;
        let node_id = bundle
            .node_id
            .clone()
            .unwrap_or_else(|| adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.to_string());
        let session_timeout_ms = self.session_timeout_ms(&bundle);
        let mut ctx = build_run_context(bundle.clone(), &input)?;
        if let Some(config) = &self.dynamic_subagent_agent_config {
            ctx.set(
                &adam_context::keys::DYNAMIC_SUBAGENT_AGENT_CONFIG_KEY,
                config.clone(),
            );
        }
        if let Some(overrides) = &self.agent_session_runtime_overrides {
            ctx.set(
                &adam_context::keys::AGENT_SESSION_RUNTIME_OVERRIDES_KEY,
                overrides.clone(),
            );
        }
        // `initializeSessionInstrumentation({ agentName: effectiveAgent.turnAgent.id, ctx })`:
        // the session's trace seed is allocated at ingress, before anything is serialized.
        let agent_name =
            crate::effective_agent_config::resolve_effective_agent_runtime(&bundle, &ctx)
                .map(|effective| effective.turn_agent.id)
                .unwrap_or_else(|_| bundle.turn_agent().id);
        let trace_decision =
            match crate::session::instrumentation::session_instrumentation_installer() {
                Some(installer) => installer.initialize_session(&agent_name, &mut ctx),
                None => crate::session::instrumentation::initialize_untraced_session(&mut ctx),
            };
        let retention = bundle
            .resolved_agent()
            .config
            .as_ref()
            .and_then(|config| config.experimental.as_ref())
            .and_then(|experimental| experimental.workflow.as_ref())
            .and_then(|workflow| workflow.retention)
            .map(|retention| match retention {
                adam_definitions::agent::WorkflowRetention::Zero => {
                    adam_workflow::RunRetention::Zero
                }
                adam_definitions::agent::WorkflowRetention::Default => {
                    adam_workflow::RunRetention::Default
                }
            })
            .or(match trace_decision {
                adam_protocol::instrumentation::InstrumentationDecision::Record {
                    record_inputs: true,
                    record_outputs: true,
                } => None,
                _ => Some(adam_workflow::RunRetention::Zero),
            });
        let collector_start =
            self.prepare_activity_collector(&input, &mut ctx, session_timeout_ms)?;
        let collector_run_id = collector_start.as_ref().map(|launch| launch.run_id.clone());
        if let Some(observer) = ctx.get(&adam_context::keys::ACTIVITY_OBSERVER_KEY) {
            append_observer_capabilities(diagnostic_capabilities, observer);
        }
        let mut serialized_context = serialize_context(&ctx)?;
        if self.engine.store().supports_atomic_publication() {
            serialized_context.insert(
                crate::session::delivery_publication::PROFILE_KEY.into(),
                serde_json::json!(true),
            );
        }
        let lineage = read_parent_lineage(&serialized_context);
        let run_id = submission_id
            .clone()
            .unwrap_or_else(adam_workflow::create_run_id);
        let mut attributes = match &lineage.session_id {
            None => build_session_attributes(&serialized_context),
            Some(parent_session_id) => {
                build_subagent_root_attributes(SubagentRootAttributesInput {
                    identity: SessionIdentitySummary { node_id },
                    parent_call_id: lineage.call_id.clone(),
                    parent_session_id: parent_session_id.clone(),
                    parent_turn_id: lineage.turn_id.clone(),
                    root_session_id: lineage
                        .root_session_id
                        .clone()
                        .unwrap_or_else(|| parent_session_id.clone()),
                    serialized_context: &serialized_context,
                })
            }
        };
        // eve's `buildInvocationAttributes`: an external invocation (the MCP channel's
        // `agent_start`) binds the run to its continuation token and initiating principal.
        if let Some(invocation) = &input.external_invocation {
            attributes.extend(
                adam_channel::invocation::build_invocation_attributes(invocation)
                    .into_iter()
                    .map(|(key, value)| (key, EveAttributeValue::Text(value))),
            );
        }
        if input.external_invocation.is_none() {
            attributes.extend(session_owner_attributes(&input.audience_auth));
        }
        let attributes = adam_runtime::attributes::normalize_eve_attributes(&attributes);
        let task_id = input
            .task_id
            .clone()
            .or_else(|| input.callback.as_ref().and_then(|c| c.task_id.clone()));
        let has_continuation = input
            .continuation_token
            .as_ref()
            .is_some_and(|token| !token.is_empty());
        let inbox_token = if has_continuation {
            input
                .continuation_token
                .clone()
                .expect("nonempty continuation")
        } else {
            session_command_hook_token(&run_id)
        };
        let claim = StartHook {
            token: session_inbox_hook_token(&inbox_token),
            purpose: HookPurpose::SessionInbox,
            metadata: Some(serde_json::json!({ "sessionId": run_id })),
        };
        let entry_input = WorkflowEntryInput {
            start_claim: Some(if has_continuation {
                SessionStartClaim::Continuation
            } else {
                SessionStartClaim::Inbox
            }),
            activity_collector_start: collector_start,
            idempotency_key: input.idempotency_key.clone(),
            activity_collector_run_id: collector_run_id.clone(),
            continuation_conflict_command: input.continuation_conflict_command.clone(),
            input: WorkflowEntryMessage {
                input_text: input.input.input_text.clone(),
                message: input.input.message.clone(),
                context: input.input.context.clone(),
                history: input.input.history.clone(),
                output_schema: input.input.output_schema.clone(),
                client_context: input.input.client_context.clone(),
                state: input.input.state.clone(),
            },
            limits: input.limits,
            owner_deployment_id: self.engine.deployment_id().to_string(),
            session_timeout_ms,
            model_calls_per_step: self.config.model_calls_per_step,
            serialized_context,
            task_id,
        };
        let entry_json = serde_json::to_value(entry_input)?;
        let options = StartOptions {
            attributes,
            allow_reserved_attributes: true,
            retention,
            run_id: Some(run_id.clone()),
            start_hook: Some(claim.clone()),
            ..Default::default()
        };
        let started = if self.engine.store().supports_atomic_publication() {
            let initial = if entry_json
                .get("input")
                .and_then(|input| input.get("message"))
                .is_some_and(|message| !message.is_null())
            {
                vec![crate::session::delivery_state::projection_item(
                    &entry_json,
                    true,
                    0,
                )?]
            } else {
                Vec::new()
            };
            self.engine
                .start_session_publication(
                    &workflow_entry_workflow_id(),
                    entry_json.clone(),
                    options,
                    adam_workflow::SessionPublicationStart {
                        original_input: entry_json.clone(),
                        initial,
                    },
                )
                .await
        } else {
            self.engine
                .start(&workflow_entry_workflow_id(), entry_json.clone(), options)
                .await
        };
        match started {
            Ok(handle) => Ok(Some(handle.run_id().to_string())),
            Err(error) => {
                // A lost acknowledgement is not a clean conflict. Reconcile the pinned identity
                // before joining another owner, and never cancel an adopted run's collector.
                if let (Some(run_id), Some(metadata)) = (&submission_id, &input.external_invocation)
                    && let Some(existing) =
                        crate::invocation_start::recover_submission(&self.engine, run_id, metadata)
                            .await?
                {
                    return Ok(Some(existing));
                }
                match self.engine.store().get_run(&run_id).await {
                    Ok(run) => {
                        let hook = self
                            .engine
                            .store()
                            .get_hook(&adam_workflow::start_hook_id(&run_id))
                            .await?;
                        if run.workflow_name == workflow_entry_workflow_id()
                            && run.deployment_id == self.engine.deployment_id()
                            && run.input == entry_json
                            && hook.run_id == run_id
                            && hook.token == claim.token
                            && hook.purpose == Some(claim.purpose)
                            && hook.metadata == claim.metadata
                            && hook.is_system
                            && !hook.is_webhook
                        {
                            return Ok(Some(run_id));
                        }
                        return Err(SessionError::message(
                            "Session start identity conflicts with the committed run.",
                        ));
                    }
                    Err(WorldError::RunNotFound(_)) => {}
                    Err(error) => return Err(error.into()),
                }
                if let WorkflowError::World(WorldError::StartHookConflict { .. }) = &error
                    && has_continuation
                {
                    let token = input
                        .continuation_token
                        .as_deref()
                        .expect("nonempty continuation");
                    let owner = match resolve_session_inbox(&self.engine, token).await {
                        Ok(owner) => owner,
                        Err(error) if error.is_inactive_command_target() => return Ok(None),
                        Err(error) => return Err(error),
                    };
                    if let Some(metadata) = &input.external_invocation
                        && crate::invocation_start::recover_submission(
                            &self.engine,
                            &owner.session_id,
                            metadata,
                        )
                        .await?
                        .is_none()
                    {
                        return Ok(None);
                    }
                    let run = self.engine.store().get_run(&owner.session_id).await?;
                    if run.is_terminal()
                        || !self.engine.config().claims_deployment(&run.deployment_id)
                    {
                        return Err(SessionError::HookNotFound(claim.token));
                    }
                    if let Some(command) = &input.continuation_conflict_command {
                        let bound = crate::session::delivery_state::DeliveryState::load(
                            self.engine.store(),
                            &owner.session_id,
                        )
                        .await?
                        .is_some();
                        if bound {
                            let accepted = self
                                .dispatch_modern(
                                    SessionAddress::session(&owner.session_id),
                                    adam_channel::delivery::DeliveryCommand::Send(command.clone()),
                                )
                                .await
                                .map_err(SessionError::from_box)?;
                            let session_id = accepted.receipt.session_id.clone();
                            *acceptance = Some(accepted);
                            return Ok(Some(session_id));
                        }
                        if modern {
                            return Err(SessionError::message(
                                "Session has no native delivery publication baseline.",
                            ));
                        }
                        match self
                            .dispatch(
                                SessionAddress::session(&owner.session_id),
                                SessionCommand::Send(command.clone()),
                            )
                            .await?
                        {
                            SessionCommandResult::Send(SessionSendCommandResult::Accepted {
                                session_id,
                                ..
                            }) => return Ok(Some(session_id)),
                            _ => return Ok(None),
                        }
                    }
                    if modern {
                        return Err(SessionError::message(
                            "A continued delivery requires its actual accepted command.",
                        ));
                    }
                    return Ok(Some(owner.session_id));
                }
                Err(error.into())
            }
        }
    }

    /// Starts the activity collector of a root session whose channel renders activity, and
    /// points the session's activity observer at it (`createSession`'s collector launch). A
    /// collector that fails to start leaves the session without activity rather than failing it.
    fn prepare_activity_collector(
        &self,
        input: &RunInput,
        ctx: &mut adam_context::ContextContainer,
        session_timeout_ms: Option<i64>,
    ) -> SessionResult<Option<ActivityCollectorStart>> {
        let renders_activity = input
            .adapter
            .activity_presentation
            .as_ref()
            .is_some_and(|presentation| !presentation.renderers.is_empty());
        if input.parent.is_some() || input.activity_observer.is_some() || !renders_activity {
            return Ok(None);
        }
        let token = random_activity_token();
        let retention_ms = session_timeout_ms.unwrap_or(DEFAULT_ACTIVITY_COLLECTOR_RETENTION_MS);
        let collector_input = crate::activity_collector::ActivityCollectorInput {
            expires_at: self.engine.now() + chrono::Duration::milliseconds(retention_ms),
            serialized_context: serialize_context(ctx)?,
            token: token.clone(),
        };
        let collector_run_id = adam_workflow::create_run_id();
        let base_url = crate::workflow_callback_url::callback_base_url().unwrap_or_else(|| {
            crate::workflow_callback_url::resolve_workflow_callback_base_url(
                DEFAULT_ACTIVITY_SINK_ORIGIN,
            )
        });
        let observer: adam_protocol::ActivityObserverConfig =
            serde_json::from_value(serde_json::json!({
                "sink": {
                    "url": crate::workflow_callback_url::create_workflow_callback_url(
                        &base_url,
                        &adam_protocol::routes::create_eve_activity_route_path(&token),
                    ),
                    "version": 1,
                },
            }))?;
        ctx.set(&adam_context::keys::ACTIVITY_OBSERVER_KEY, observer);
        Ok(Some(ActivityCollectorStart {
            run_id: collector_run_id,
            deployment_id: self.engine.deployment_id().into(),
            input: collector_input,
        }))
    }

    async fn preflight_inbox_owner(
        &self,
        address: &SessionAddress,
        owner: &SessionInboxOwner,
    ) -> SessionResult<()> {
        validate_session_inbox_owner(&self.engine, address, owner).await?;
        let run =
            self.engine
                .store()
                .get_run(&owner.run_id)
                .await
                .map_err(|error| match error {
                    WorldError::RunNotFound(_) | WorldError::RunExpired(_) => {
                        SessionError::HookNotFound(owner.token.clone())
                    }
                    other => other.into(),
                })?;
        if run.is_terminal()
            || run.expired_at.is_some()
            || run.workflow_name != workflow_entry_workflow_id()
            || !self.engine.config().claims_deployment(&run.deployment_id)
        {
            return Err(SessionError::HookNotFound(owner.token.clone()));
        }
        Ok(())
    }

    async fn dispatch_owner(&self, address: &SessionAddress) -> SessionResult<SessionInboxOwner> {
        let key = address.logical_token()?;
        let remembered = self.inbox_owners.get(&key);
        if let Some(owner) = &remembered {
            match self.preflight_inbox_owner(address, owner).await {
                Ok(()) => return Ok(owner.clone()),
                Err(error) => {
                    self.inbox_owners.remove(&key);
                    // Only this read-only, typed stale-route refusal permits another lookup.
                    if !error.is_inactive_command_target() {
                        return Err(error);
                    }
                }
            }
        }
        let owner = resolve_session_inbox_owner(&self.engine, address).await?;
        // A logical token may have a new owner after a definite read-only refusal. Exact
        // Session addresses stay pinned; every freshly resolved owner is preflighted below.
        if matches!(address, SessionAddress::Session(_))
            && remembered
                .as_ref()
                .is_some_and(|prior| prior.session_id != owner.session_id)
        {
            return Err(SessionError::HookNotFound(owner.token));
        }
        self.preflight_inbox_owner(address, &owner).await?;
        self.inbox_owners.insert(key, owner.clone());
        Ok(owner)
    }

    async fn dispatch_modern(
        &self,
        address: SessionAddress,
        command: adam_channel::delivery::DeliveryCommand,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        let key = address.logical_token()?;
        let ends = matches!(
            &command,
            adam_channel::delivery::DeliveryCommand::Control {
                action: adam_channel::delivery::DeliveryControl::End { .. },
                ..
            }
        );
        let result = self.dispatch_modern_owned(address, command).await;
        if result.is_err() || ends {
            self.inbox_owners.remove(&key);
        }
        result
    }

    async fn dispatch_modern_owned(
        &self,
        address: SessionAddress,
        command: adam_channel::delivery::DeliveryCommand,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        use adam_channel::delivery::{
            CancelTarget, DeliveryCommand, DeliveryControl, DeliveryRuntimeError,
        };
        if !self.supports_delivery_publication() {
            return Err(Box::new(DeliveryRuntimeError::UnsupportedProfile));
        }
        if let DeliveryCommand::Send(send) | DeliveryCommand::Respond(send) = &command {
            adam_protocol::validate_session_history(
                send.payload.history.as_deref().unwrap_or_default(),
            )?;
        }
        if matches!(&command,DeliveryCommand::Respond(command) if command.turn_policy.is_some() || command.task_delivery_policy.is_some())
        {
            return Err(Box::new(SessionError::message(
                "Response deliveries cannot change turn or task delivery policy.",
            )));
        }
        let owner = self.dispatch_owner(&address).await?;
        let target = crate::session_inbox::address::SessionInboxAddress {
            session_id: owner.session_id.clone(),
        };
        if address
            .session_id()
            .is_some_and(|id| id != target.session_id)
            || !self
                .has_session_publication_baseline(&target.session_id)
                .await?
        {
            return Err(Box::new(DeliveryRuntimeError::UnsupportedSession));
        }
        let modern_state = crate::session::delivery_state::DeliveryState::load(
            self.engine.store(),
            &target.session_id,
        )
        .await?
        .ok_or(DeliveryRuntimeError::UnsupportedSession)?;
        let payload = match command {
            DeliveryCommand::Send(command) | DeliveryCommand::Respond(command) => {
                serde_json::to_value(SessionCommand::Send(command))?
            }
            DeliveryCommand::Control {
                action,
                auth,
                idempotency_key,
                delivery_id,
                delivery,
            } => {
                let mut value = serde_json::json!({"auth":auth,"idempotencyKey":idempotency_key,"deliveryId":delivery_id,"delivery":delivery});
                match action {
                    DeliveryControl::Cancel {
                        target,
                        tasks,
                        task_id,
                    } => {
                        value["kind"] = serde_json::json!("cancel");
                        if let CancelTarget::Exact(id) = &target {
                            value["nativeTurnId"] = serde_json::json!(id);
                            value["turnId"] = if modern_state
                                .terminal
                                .turns
                                .iter()
                                .any(|turn| turn.turn_id == *id)
                            {
                                let native = modern_state
                                    .steps
                                    .iter()
                                    .find(|step| {
                                        step.step_id == *id
                                            && step.run_id == modern_state.terminal.session_run_id
                                    })
                                    .ok_or_else(|| crate::session::delivery_state::invalid())?;
                                let journal: crate::session::turn_step_types::TurnStepJournalInput =
                                    serde_json::from_value(native.input.clone())?;
                                serde_json::json!(adam_harness::active_turn_id::active_turn_id(
                                    &journal.session_state.emission_state
                                ))
                            } else {
                                JsonValue::Null
                            };
                        } else if target == CancelTarget::NoTurn {
                            value["turnId"] = JsonValue::Null;
                        }
                        if let Some(tasks) = tasks {
                            value["tasks"] = serde_json::json!(tasks);
                        }
                        if let Some(task) = task_id {
                            value["taskId"] = serde_json::json!(task);
                        }
                    }
                    DeliveryControl::Clear => value["kind"] = serde_json::json!("clear"),
                    DeliveryControl::Compact => value["kind"] = serde_json::json!("compact"),
                    DeliveryControl::End { reason } => {
                        value["kind"] = serde_json::json!("reset");
                        if let Some(reason) = reason {
                            value["reason"] = serde_json::json!(reason);
                        }
                    }
                }
                value
            }
        };
        let projection = crate::session::delivery_state::ingress_projection(&payload)?;
        // Only a supplied transport mutation identity, never the public logical delivery ID.
        let resume_id = payload
            .get("deliveryId")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let resumed = resume_session_inbox_owner(
            &self.engine,
            &address,
            &owner,
            payload,
            Some(projection),
            resume_id,
        )
        .await?;
        let acknowledgement = resumed
            .receipt
            .ok_or_else(|| crate::session::delivery_state::invalid())?;
        let state = crate::session::delivery_state::DeliveryState::load(
            self.engine.store(),
            &resumed.session_id,
        )
        .await?
        .ok_or(DeliveryRuntimeError::UnsupportedSession)?;
        let delivery = state.terminal.deliveries.iter().find(|delivery| delivery.sources.iter().any(|source| matches!(source,adam_workflow::store::SessionNativeSource::Inbox {event_id,..} if event_id == &acknowledgement.receipt_id))).ok_or_else(|| crate::session::delivery_state::invalid())?;
        Ok(adam_channel::delivery::AcceptedCommand {
            receipt: adam_protocol::DeliveryReceipt {
                session_id: resumed.session_id,
                delivery_id: delivery.delivery_id.clone(),
            },
            acknowledgement: Some(acknowledgement),
        })
    }

    async fn dispatch(
        &self,
        address: SessionAddress,
        command: SessionCommand,
    ) -> SessionResult<SessionCommandResult> {
        let key = address.logical_token()?;
        if let SessionCommand::Send(send) = &command {
            adam_protocol::validate_session_history(
                send.payload.history.as_deref().unwrap_or_default(),
            )
            .map_err(|error| SessionError::message(error.to_string()))?;
            adam_protocol::session::validate_delivery_idempotency_key(
                send.idempotency_key.as_deref(),
            )
            .map_err(|error| {
                self.inbox_owners.remove(&key);
                SessionError::message(error.to_string())
            })?;
        }
        let owner = match self.dispatch_owner(&address).await {
            Ok(owner) => owner,
            Err(error) => {
                self.inbox_owners.remove(&key);
                return if error.is_inactive_command_target() {
                    Ok(inactive_command_result(&command))
                } else {
                    Err(error)
                };
            }
        };
        let resume_id = match &command {
            SessionCommand::Send(send) => send.delivery_id.clone(),
            _ => None,
        };
        let payload = serde_json::to_value(&command)?;
        match resume_session_inbox_owner(&self.engine, &address, &owner, payload, None, resume_id)
            .await
        {
            Ok(resumed) => {
                if matches!(command, SessionCommand::Reset(_)) {
                    self.inbox_owners.remove(&key);
                    // eve's `dispatchWorkflowCommand`: a reset reports success only after the
                    // retired owner released both its own inbox and the addressed one.
                    let addressed = address.logical_token()?;
                    let mut tokens = vec![session_command_hook_token(&resumed.session_id)];
                    if !tokens.contains(&addressed) {
                        tokens.push(addressed);
                    }
                    if let Some(start_address) = &resumed.start_address
                        && !tokens.contains(start_address)
                    {
                        tokens.push(start_address.clone());
                    }
                    let physical: Vec<String> = tokens
                        .iter()
                        .map(|token| session_inbox_hook_token(token))
                        .collect();
                    futures::future::try_join_all(physical.iter().map(|token| {
                        wait_for_hook_release(&self.engine, token, &resumed.owner_run_id)
                    }))
                    .await?;
                    // adam's terminal path journals its events as separate steps after the inbox
                    // is released, so the retired run can still be `running` here; a send to the
                    // reset session ID would then read the retryable `session_not_ready` instead
                    // of `session_not_active`. Let the run settle first (bounded; best effort).
                    wait_for_run_settled(&self.engine, &resumed.owner_run_id).await;
                }
                Ok(active_command_result(
                    &command,
                    &resumed.session_id,
                    resumed.receipt,
                ))
            }
            Err(error) => {
                self.inbox_owners.remove(&key);
                Err(error)
            }
        }
    }
}

fn run_input_capabilities(input: &RunInput) -> Vec<String> {
    let mut capabilities: Vec<String> = input.continuation_token.iter().cloned().collect();
    if input.adapter.kind == "subagent"
        && let Some(parent) = input
            .adapter
            .state
            .as_ref()
            .and_then(|state| state.get("parentContinuationToken"))
            .and_then(serde_json::Value::as_str)
    {
        capabilities.push(parent.to_string());
    }
    if let Some(observer) = &input.activity_observer {
        append_observer_capabilities(&mut capabilities, observer);
    }
    capabilities
}

fn append_observer_capabilities(
    capabilities: &mut Vec<String>,
    observer: &adam_protocol::ActivityObserverConfig,
) {
    capabilities.push(observer.sink.url.clone());
    if let Ok(url) = url::Url::parse(&observer.sink.url)
        && let Some(token) = adam_channel::activity_sink::read_activity_url_token(&url)
    {
        capabilities.push(token);
    }
}

fn log_capability_failure(
    message: &'static str,
    error: &(dyn std::error::Error + 'static),
    capabilities: &[&str],
    command: Option<&str>,
) {
    let diagnostic = adam_channel::capability_error::format_capability_error(error, capabilities);
    tracing::error!(
        command,
        error_id = %diagnostic.error_id,
        error = %diagnostic.message,
        error_detail = %diagnostic.detail,
        "{message}"
    );
}

fn active_command_result(
    command: &SessionCommand,
    session_id: &str,
    receipt: Option<adam_protocol::AcceptedDeliveryReceipt>,
) -> SessionCommandResult {
    match command {
        SessionCommand::Send(send) => {
            SessionCommandResult::Send(SessionSendCommandResult::Accepted {
                session_id: session_id.to_string(),
                delivery_id: send
                    .delivery
                    .as_ref()
                    .map(|delivery| delivery.delivery_id.clone()),
                receipt: receipt.filter(|receipt| receipt.belongs_to(session_id)),
            })
        }
        SessionCommand::Cancel(_) => SessionCommandResult::Cancel(CancelTurnResult::Accepted {
            session_id: session_id.to_string(),
        }),
        SessionCommand::Compact => {
            SessionCommandResult::Compact(SessionMaintenanceResult::Accepted {
                session_id: session_id.to_string(),
            })
        }
        SessionCommand::Clear => SessionCommandResult::Clear(SessionMaintenanceResult::Accepted {
            session_id: session_id.to_string(),
        }),
        SessionCommand::Reset(_) => SessionCommandResult::Reset(ResetSessionResult::Reset {
            previous_session_id: session_id.to_string(),
        }),
    }
}

fn inactive_command_result(command: &SessionCommand) -> SessionCommandResult {
    match command {
        SessionCommand::Send(_) => {
            SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive {
                retryable: None,
            })
        }
        SessionCommand::Cancel(_) => SessionCommandResult::Cancel(CancelTurnResult::NoActiveTurn),
        SessionCommand::Compact => {
            SessionCommandResult::Compact(SessionMaintenanceResult::NoActiveSession)
        }
        SessionCommand::Clear => {
            SessionCommandResult::Clear(SessionMaintenanceResult::NoActiveSession)
        }
        SessionCommand::Reset(_) => {
            SessionCommandResult::Reset(ResetSessionResult::NoActiveSession)
        }
    }
}

#[async_trait::async_trait]
impl Runtime for SessionRuntime {
    fn supports_delivery_publication(&self) -> bool {
        self.engine.store().supports_atomic_publication()
    }

    async fn has_session_publication_baseline(&self, id: &str) -> Result<bool, BoxError> {
        self.assert_history_readable(id).await?;
        Ok(
            crate::session::delivery_state::DeliveryState::load(self.engine.store(), id)
                .await?
                .is_some(),
        )
    }

    async fn create_delivery(
        &self,
        mut input: RunInput,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        if !self.supports_delivery_publication() {
            return Err(Box::new(
                adam_channel::delivery::DeliveryRuntimeError::UnsupportedProfile,
            ));
        }
        let expected_message = serde_json::to_value(WorkflowEntryMessage {
            input_text: input.input.input_text.clone(),
            message: input.input.message.clone(),
            context: input.input.context.clone(),
            history: input.input.history.clone(),
            output_schema: input.input.output_schema.clone(),
            state: input.input.state.clone(),
            client_context: input.input.client_context.clone(),
        })?;
        let expected_auth = serde_json::to_value(&input.auth)?;
        let expected_delivery = serde_json::to_value(&input.delivery)?;
        if input.continuation_conflict_command.is_none() && input.input.message.is_some() {
            let mut payload = adam_protocol::DeliverPayload {
                message: input.input.message.clone(),
                context: input.input.context.clone(),
                history: input.input.history.clone(),
                output_schema: input.input.output_schema.clone(),
                state: input.input.state.clone(),
                ..Default::default()
            };
            adam_protocol::attach_client_context(
                &mut payload.extra,
                input.input.client_context.as_deref(),
            );
            adam_protocol::attach_input_text(&mut payload.extra, input.input.input_text.as_deref());
            input.continuation_conflict_command = Some(adam_protocol::SendCommand {
                payload,
                auth: Some(input.auth.clone()),
                delivery: input.delivery.clone(),
                request_id: input.request_id.clone(),
                idempotency_key: input.idempotency_key.clone(),
                task_delivery_policy: input.task_delivery_policy,
                title: input.title.clone(),
                ..Default::default()
            });
        }
        let mut diagnostics = run_input_capabilities(&input);
        let mut acceptance = None;
        let id = self
            .start_session(input, &mut diagnostics, true, &mut acceptance)
            .await?;
        if let Some(accepted) = acceptance {
            return Ok(accepted);
        }
        let state = crate::session::delivery_state::DeliveryState::load(self.engine.store(), &id)
            .await?
            .ok_or(adam_channel::delivery::DeliveryRuntimeError::UnsupportedSession)?;
        let created = state
            .events
            .iter()
            .find(|event| event.event_id == state.terminal.run_created_event_id)
            .ok_or_else(|| crate::session::delivery_state::invalid())?;
        let adam_workflow::EventData::RunCreated { input: actual, .. } = &created.data else {
            return Err(Box::new(crate::session::delivery_state::invalid()));
        };
        let actual_auth = actual
            .get("serializedContext")
            .and_then(|context| context.get("eve.auth"))
            .cloned()
            .unwrap_or(JsonValue::Null);
        let actual_delivery = actual
            .get("serializedContext")
            .and_then(|context| context.get("eve.channelDelivery"))
            .cloned()
            .unwrap_or(JsonValue::Null);
        if actual.get("input") != Some(&expected_message)
            || actual_auth != expected_auth
            || actual_delivery != expected_delivery
        {
            return Err(Box::new(crate::session::delivery_state::invalid()));
        }
        let delivery=state.terminal.deliveries.iter().find(|delivery|delivery.sources.iter().any(|source|matches!(source,adam_workflow::store::SessionNativeSource::Initial{event_id,payload_ordinal:0} if event_id==&created.event_id))).ok_or_else(|| crate::session::delivery_state::invalid())?;
        Ok(adam_channel::delivery::AcceptedCommand {
            receipt: adam_protocol::DeliveryReceipt {
                session_id: id,
                delivery_id: delivery.delivery_id.clone(),
            },
            acknowledgement: None,
        })
    }
    async fn dispatch_delivery_session(
        &self,
        id: &str,
        command: adam_channel::delivery::DeliveryCommand,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        self.dispatch_modern(SessionAddress::session(id), command)
            .await
    }
    async fn dispatch_delivery_continuation(
        &self,
        token: &str,
        command: adam_channel::delivery::DeliveryCommand,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        self.dispatch_modern(SessionAddress::Token(token.into()), command)
            .await
    }
    async fn get_session_line_tail(&self, id: &str) -> Result<i64, BoxError> {
        if !self.has_session_publication_baseline(id).await? {
            return Err(Box::new(
                adam_channel::delivery::DeliveryRuntimeError::UnsupportedSession,
            ));
        }
        Ok(self
            .engine
            .store()
            .stream_info(id, adam_workflow::store::SESSION_LINES_STREAM)
            .await?
            .tail_index)
    }
    async fn get_session_lines(
        &self,
        id: &str,
        options: adam_channel::delivery::SessionLineReadOptions,
    ) -> Result<adam_channel::delivery::SessionLineStream, BoxError> {
        if !self.has_session_publication_baseline(id).await? {
            return Err(Box::new(
                adam_channel::delivery::DeliveryRuntimeError::UnsupportedSession,
            ));
        }
        use futures::StreamExt;
        let readable = self.engine.readable(
            id,
            RunReadableOptions {
                namespace: Some(adam_workflow::store::SESSION_LINES_STREAM.into()),
                start_index: options.start_index,
                ..Default::default()
            },
        );
        Ok(Box::pin(readable.map(|read| {
            read.map_err(|error| Box::new(error) as BoxError)
        })))
    }

    async fn get_current_history_snapshot(
        &self,
        id: &str,
        start_index: Option<i64>,
    ) -> Result<adam_channel::runtime::CurrentHistorySnapshot, BoxError> {
        self.assert_history_readable(id).await?;
        crate::ndjson_stream::snapshot_current_history(self.engine.store().clone(), id, start_index)
            .await
    }

    async fn get_current_history_follow(
        &self,
        id: &str,
        start_index: Option<i64>,
    ) -> Result<adam_channel::delivery::SessionLineStream, BoxError> {
        self.assert_history_readable(id).await?;
        if self.has_session_publication_baseline(id).await? {
            return Err(adam_channel::delivery::DeliveryRuntimeError::UnsupportedSession.into());
        }
        crate::ndjson_stream::follow_current_history(self.engine.clone(), id, start_index).await
    }

    async fn get_session_history_record(
        &self,
        id: &str,
        position: u64,
    ) -> Result<Option<adam_protocol::JsonValue>, BoxError> {
        self.assert_history_readable(id).await?;
        if !self.has_session_publication_baseline(id).await? {
            return crate::ndjson_stream::snapshot_history_record(
                self.engine.store().clone(),
                id,
                position,
            )
            .await;
        }
        let name = adam_workflow::store::SESSION_LINES_STREAM;
        let tail = self.engine.store().stream_info(id, name).await?.tail_index;
        if tail < 0 || position > tail as u64 {
            return Ok(None);
        }
        let page = self
            .engine
            .store()
            .stream_chunks(id, name, position, 1)
            .await?;
        if page.start_index != position || page.chunks.len() != 1 {
            return Err("Committed session history slot is unavailable.".into());
        }
        let bytes = &page.chunks[0];
        if bytes.len() > adam_protocol::MAX_SESSION_LINE_BYTES {
            return Err("Committed session history slot exceeds its byte limit.".into());
        }
        Ok(Some(serde_json::from_slice(bytes)?))
    }

    async fn describe_authored_tools(
        &self,
        owner: adam_channel::invoke_tool::AuthoredToolRouteOwner,
    ) -> Result<Vec<adam_channel::invoke_tool::AuthoredToolDescription>, BoxError> {
        let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &self.config.compiled_artifacts_source,
            None,
        )
        .await?;
        let node = adam_runtime::authored_tools::route_node(&bundle, &owner)?;
        Ok(adam_runtime::authored_tools::describe(&node))
    }
    async fn invoke_authored_tool(
        &self,
        owner: adam_channel::invoke_tool::AuthoredToolRouteOwner,
        name: String,
        input: adam_protocol::JsonValue,
        options: adam_channel::invoke_tool::InvokeToolOptions,
    ) -> Result<adam_channel::invoke_tool::InvokeToolResult, BoxError> {
        let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &self.config.compiled_artifacts_source,
            None,
        )
        .await?;
        crate::invoke_tool::invoke(bundle, owner, name, input, options).await
    }

    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        let mut diagnostic_capabilities = run_input_capabilities(&input);
        let mut acceptance = None;
        let session_id = self
            .start_session(input, &mut diagnostic_capabilities, false, &mut acceptance)
            .await
            .map_err(|error| {
                log_capability_failure(
                    "failed to start workflow run",
                    &error,
                    &diagnostic_capabilities
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                    None,
                );
                // Preserve the channel-layer error at the runtime seam. The transparent session
                // wrapper otherwise hides its type from MCP's structured error classification.
                match error {
                    SessionError::Other(error)
                        if error.is::<adam_channel::invocation::InvocationStartError>() =>
                    {
                        error
                    }
                    other => Box::new(other) as BoxError,
                }
            })?;
        let events = parse_ndjson_event_stream(
            self.engine
                .readable(&session_id, RunReadableOptions::default()),
        );
        Ok(RunHandle { session_id, events })
    }

    async fn dispatch_continuation(
        &self,
        continuation_token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        let kind = command.kind();
        self.dispatch(
            SessionAddress::Token(continuation_token.to_string()),
            command,
        )
        .await
        .map_err(|error| {
            let physical = session_inbox_hook_token(continuation_token);
            log_capability_failure(
                "failed to dispatch session command",
                &error,
                &[continuation_token, &physical],
                Some(kind),
            );
            Box::new(error) as BoxError
        })
    }

    async fn dispatch_session(
        &self,
        session_id: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        let kind = command.kind();
        self.dispatch(SessionAddress::session(session_id), command)
            .await
            .map_err(|error| {
                let logical = session_command_hook_token(session_id);
                let physical = session_inbox_hook_token(&logical);
                log_capability_failure(
                    "failed to dispatch session command",
                    &error,
                    &[&logical, &physical],
                    Some(kind),
                );
                Box::new(error) as BoxError
            })
    }

    async fn resolve_continuation(
        &self,
        continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        match resolve_session_inbox(&self.engine, continuation_token).await {
            Ok(address) => Ok(Some(ResolvedContinuation {
                session_id: address.session_id,
            })),
            Err(error) if error.is_inactive_command_target() => Ok(None),
            Err(error) => {
                let physical = session_inbox_hook_token(continuation_token);
                log_capability_failure(
                    "failed to resolve session by continuation token",
                    &error,
                    &[continuation_token, &physical],
                    None,
                );
                Err(Box::new(error))
            }
        }
    }

    async fn get_event_stream(
        &self,
        session_id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.assert_history_readable(session_id).await?;
        Ok(parse_ndjson_event_stream(self.engine.readable(
            session_id,
            RunReadableOptions {
                start_index: options.start_index,
                ..Default::default()
            },
        )))
    }

    async fn get_event_snapshot(
        &self,
        session_id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.assert_history_readable(session_id).await?;
        snapshot_ndjson_events(self.engine.store().clone(), session_id, options).await
    }

    async fn get_stream_tail_index(&self, session_id: &str) -> Result<i64, BoxError> {
        self.assert_history_readable(session_id).await?;
        // The readable is never consumed; its tail index comes straight from the store, so the
        // reader itself is dropped before the await that async_trait boxes.
        let name = adam_workflow::stream_name(None);
        Ok(self
            .engine
            .store()
            .stream_info(session_id, &name)
            .await?
            .tail_index)
    }
}

#[cfg(test)]
mod invocation_attribute_tests {
    use adam_channel::invocation::{
        INVOCATION_OWNER_ATTRIBUTE, INVOCATION_TOKEN_ATTRIBUTE, build_invocation_attributes,
        invocation_owner_key,
    };
    use adam_channel::runtime::ExternalInvocation;
    use adam_protocol::SessionAuthContext;
    use adam_runtime::attributes::{EveAttributeValue, normalize_eve_attributes};

    #[test]
    fn ordinary_session_owner_uses_route_identity_before_dispatch_auth() {
        let caller = SessionAuthContext {
            attributes: Default::default(),
            authenticator: "google-oidc".into(),
            issuer: Some("https://accounts.google.com".into()),
            principal_type: "user".into(),
            principal_id: "owner".into(),
            subject: Some("owner".into()),
        };
        let mut input = adam_channel::route_context::RouteSessionInput {
            audience_auth: Some(Some(caller.clone())),
            auth: Some(SessionAuthContext {
                principal_id: "dispatch".into(),
                ..caller.clone()
            }),
            ..Default::default()
        };
        let attributes = super::session_owner_attributes(&input.audience_auth);
        let normalized = normalize_eve_attributes(&attributes);
        assert_eq!(
            normalized[adam_channel::invocation::SESSION_OWNER_ATTRIBUTE],
            invocation_owner_key(Some(&caller))
        );
        input.auth = None;
        assert_eq!(
            super::session_owner_attributes(&input.audience_auth),
            attributes
        );
        input.audience_auth = None;
        assert!(super::session_owner_attributes(&input.audience_auth).is_empty());
    }

    /// eve `workflow-execution.test.ts` "preserves principal ownership through workflow
    /// attribute normalization": the normalization half (the runtime tier's
    /// `normalizeEveAttributes`), which `adam-channel` cannot reach.
    #[test]
    fn invocation_attributes_survive_normalization() {
        let long_auth = SessionAuthContext {
            attributes: Default::default(),
            authenticator: "jwt-ecdsa".to_string(),
            issuer: Some(format!("https://login.example/{}", "tenant".repeat(64))),
            principal_id: "principal".repeat(64),
            principal_type: "user".to_string(),
            subject: Some("subject".repeat(64)),
        };
        let owner_key = invocation_owner_key(Some(&long_auth));
        let attributes = build_invocation_attributes(&ExternalInvocation {
            request_fingerprint: None,
            continuation_token: "invocation:token".to_string(),
            owner_key: owner_key.clone(),
        })
        .into_iter()
        .map(|(key, value)| (key, EveAttributeValue::Text(value)))
        .collect();
        let normalized = normalize_eve_attributes(&attributes);
        assert_eq!(owner_key.len(), 64);
        assert_eq!(normalized[INVOCATION_OWNER_ATTRIBUTE], owner_key);
        assert_eq!(normalized[INVOCATION_TOKEN_ATTRIBUTE], "invocation:token");
    }
}

#[cfg(test)]
mod inbox_owner_cache_tests {
    use super::*;
    fn owner(id: usize) -> SessionInboxOwner {
        SessionInboxOwner {
            run_id: format!("run-{id}"),
            hook_id: format!("hook-{id}"),
            token: format!("token-{id}"),
            session_id: format!("session-{id}"),
            start_address: None,
        }
    }
    #[test]
    fn cache_bounds_insertion_order_without_refreshing_hits_or_replacements() {
        let cache = InboxOwners::default();
        for id in 0..INBOX_OWNER_CACHE_CAPACITY {
            cache.insert(id.to_string(), owner(id));
        }
        assert_eq!(cache.get("0"), Some(owner(0)));
        cache.insert("1".into(), owner(1));
        cache.insert(
            INBOX_OWNER_CACHE_CAPACITY.to_string(),
            owner(INBOX_OWNER_CACHE_CAPACITY),
        );
        assert!(cache.get("0").is_none());
        assert_eq!(cache.0.lock().len(), INBOX_OWNER_CACHE_CAPACITY);
        assert_eq!(cache.0.lock().get_index(0).unwrap().0, "1");
        cache.remove("1");
        cache.insert("1".into(), owner(1));
        assert_eq!(cache.0.lock().last().unwrap().0, "1");
    }
    #[test]
    fn runtime_and_derived_configuration_instances_never_share_descriptors() {
        let engine = Engine::new(
            Arc::new(adam_workflow::MemoryStore::new()),
            adam_workflow::WorkflowRegistry::new(),
            adam_workflow::EngineConfig::for_deployment("cache-tests"),
        );
        let first = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
        first.inbox_owners.insert("same-token".into(), owner(1));
        assert!(
            SessionRuntime::new(engine, SessionRuntimeConfig::default())
                .inbox_owners
                .get("same-token")
                .is_none()
        );
        assert!(
            first
                .with_dynamic_subagent_agent_config(None)
                .inbox_owners
                .get("same-token")
                .is_none()
        );
        assert!(
            first
                .with_agent_session_runtime_overrides(None)
                .inbox_owners
                .get("same-token")
                .is_none()
        );
        assert_eq!(first.inbox_owners.get("same-token"), Some(owner(1)));
    }
}
