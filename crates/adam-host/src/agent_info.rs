//! Builds the `GET /eve/v1/info` inspection payload (`internal/nitro/routes/info.ts`,
//! `routes/agent-info/build-agent-info-response.ts`).
//!
//! Ports every field computable from the compiled manifest today: `agent` (including the
//! composed `providerOptions` with eve's credential-key redaction), `capabilities`, `channels`,
//! `composition` (shadowed/disabled diagnostics across the root and every statically compiled
//! subagent), `connections`, `diagnostics`, `hooks`, `instructions`, `kernelEffects` (derived from
//! each tool's `CompiledToolBehavior.handling`, matching `projectPreparedKernelEffects`),
//! `memories`, `remoteAgents`, `sandbox`, `schedules`, `skills`, `subagents`, `tools`, `workspace`,
//! plus the `{logicalPath, owner, sourceId, sourceKind, binding?, exportName?}` source projection
//! (`toModuleSource`/`toOwnedSource`) every entry carries in eve.
//!
//! `agent.model.endpoint` is resolved as eve's `resolveModelEndpointStatus` does: under `adam dev`
//! gateway routing consults the development model-auth broker (then the selected connection), and
//! otherwise `AI_GATEWAY_API_KEY` / `VERCEL_OIDC_TOKEN` presence; `codex` routing reports the
//! ChatGPT sign-in state from the dev broker or this process's Codex token broker
//! (`adam_model::model_auth`).
//!
//! A *dynamic* subagent's `configResolver` binding is looked up against that dynamic subagent's
//! own resource tree (`node.resources().bindings`), matching eve's lookup against the subagent
//! node itself rather than the root manifest's bindings.
//!
//! `internal/nitro/routes/agent-info/build-agent-info-response.test.ts` is ported at
//! `adam-host/tests/host.rs`: "never serializes BYOK or credential-shaped providerOptions values"
//! → `redacts_credential_shaped_provider_options`, "projects v4 exclusively from the effective
//! compiled graph" → `agent_info_projects_exclusively_from_the_effective_compiled_graph`,
//! "reports selected memory and provider-tool wrapper provenance" →
//! `agent_info_reports_selected_memory_and_provider_tool_wrapper_provenance`, "derives kernel
//! effects only from active framework-owned canonical slots" →
//! `agent_info_derives_kernel_effects_only_from_active_framework_owned_canonical_slots`, "reports
//! an authored webSearch sentinel as a prepared provider effect" →
//! `agent_info_reports_an_authored_web_search_sentinel_as_a_prepared_provider_effect`. Field names
//! and the `version` number are adam's own (see those tests' doc comments); the underlying
//! invariants eve's cases check all hold.

use adam_compiler::manifest::{
    CompiledAgentManifest, CompiledAgentResources, CompiledSubagentAgent, CompiledToolDefinition,
    ROOT_COMPILED_AGENT_NODE_ID,
};
use adam_compiler::source_graph::{
    AgentSourceComposition, AgentSourceCompositionEntry, AgentSourceOwner, CompiledModuleBinding,
};
use adam_definitions::agent::ModelRouting;
use adam_definitions::tool::{CompiledToolHandling, DispatchAction};
use adam_model::model_auth::broker_client::{
    development_model_broker_available, read_development_model_credential,
};
use adam_model::model_auth::chatgpt::{ChatGptAuthState, default_codex_token_broker};
use adam_model::model_auth::gateway_credential::{
    ModelAuthContext, resolve_gateway_model_credential,
};
use adam_model::model_auth::{
    CredentialKind, DevelopmentModelProvider, GatewayCredentialEvidence, ModelAuthEnv,
    resolve_gateway_credential,
};
use adam_protocol::{JsonObject, JsonValue};
use indexmap::IndexMap;
use serde_json::{Value, json};

use crate::config::HostMode;

type Bindings = IndexMap<String, CompiledModuleBinding>;

fn owner_json(owner: &AgentSourceOwner) -> Value {
    serde_json::to_value(owner).expect("AgentSourceOwner serializes")
}

fn binding_json(binding: &CompiledModuleBinding) -> Value {
    json!({
        "backing": binding.backing,
        "logicalPath": binding.logical_path,
        "owner": binding.owner,
    })
}

/// `toModuleSource`: the binding is expected to exist for a module-backed entry; when it is
/// somehow missing this degrades to an owner-less projection rather than failing the whole
/// response (eve throws — a single malformed entry should not break the inspection route here).
fn module_source(
    bindings: &Bindings,
    source_id: &str,
    logical_path: &str,
    source_kind: &str,
    export_name: Option<&str>,
) -> Value {
    let binding = bindings.get(source_id);
    let mut obj = json!({
        "logicalPath": logical_path,
        "owner": binding.map(|b| owner_json(&b.owner)).unwrap_or(Value::Null),
        "sourceId": source_id,
        "sourceKind": source_kind,
    });
    if let Some(binding) = binding {
        obj["binding"] = binding_json(binding);
    }
    if let Some(export_name) = export_name {
        obj["exportName"] = json!(export_name);
    }
    obj
}

/// `toOwnedSource`: prefers the binding's owner (when the entry happens to be module-backed) and
/// falls back to the entry's own recorded owner (markdown/config-resolver entries without a
/// module binding).
fn owned_source(
    bindings: &Bindings,
    source_id: &str,
    logical_path: &str,
    source_kind: &str,
    owner: Option<&AgentSourceOwner>,
    export_name: Option<&str>,
) -> Value {
    let binding = bindings.get(source_id);
    let resolved_owner = binding.map(|b| &b.owner).or(owner);
    let mut obj = json!({
        "logicalPath": logical_path,
        "owner": resolved_owner.map(owner_json).unwrap_or(Value::Null),
        "sourceId": source_id,
        "sourceKind": source_kind,
    });
    if let Some(binding) = binding {
        obj["binding"] = binding_json(binding);
    }
    if let Some(export_name) = export_name {
        obj["exportName"] = json!(export_name);
    }
    obj
}

/// `renderDynamicResolver`.
fn dynamic_resolver(
    bindings: &Bindings,
    source_id: &str,
    logical_path: &str,
    export_name: Option<&str>,
    event_names: &[String],
    slug: &str,
) -> Value {
    let mut obj = module_source(bindings, source_id, logical_path, "module", export_name);
    obj["eventNames"] = json!(event_names);
    obj["slug"] = json!(slug);
    obj
}

/// eve's `CREDENTIAL_OPTION_KEY` regex, matched as a normalized (case-insensitive, `-`/`_`
/// stripped) exact key match rather than a compiled regex.
fn is_credential_key(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(|c| *c != '-' && *c != '_')
        .collect::<String>()
        .to_lowercase();
    matches!(
        normalized.as_str(),
        "apikey"
            | "accesstoken"
            | "auth"
            | "authorization"
            | "bearer"
            | "clientsecret"
            | "credential"
            | "credentials"
            | "headers"
            | "password"
            | "privatekey"
            | "secret"
            | "token"
    )
}

/// `redactCredentialOptions`.
fn redact_credential_options(value: &JsonValue) -> JsonObject {
    let mut redacted = JsonObject::new();
    let Some(obj) = value.as_object() else {
        return redacted;
    };
    for (key, entry) in obj {
        if key == "byok" {
            // BYOK entries are `{ apiKey }` credential objects; the provider slug is already
            // exposed through `routing.byok`.
            continue;
        }
        if is_credential_key(key) {
            redacted.insert(key.clone(), JsonValue::String("[redacted]".into()));
            continue;
        }
        match entry {
            JsonValue::Array(items) => {
                let mapped: Vec<JsonValue> = items
                    .iter()
                    .map(|item| {
                        if item.is_object() {
                            JsonValue::Object(redact_credential_options(item))
                        } else {
                            item.clone()
                        }
                    })
                    .collect();
                redacted.insert(key.clone(), JsonValue::Array(mapped));
            }
            JsonValue::Object(_) => {
                redacted.insert(
                    key.clone(),
                    JsonValue::Object(redact_credential_options(entry)),
                );
            }
            other => {
                redacted.insert(key.clone(), other.clone());
            }
        }
    }
    redacted
}

/// `sanitizeProviderOptionsForInfo`. `pub` (rather than crate-private) so the redaction contract
/// has its own direct test seam — `tests/host.rs` exercises it without needing to thread
/// credential-shaped provider options through the full memory-compile pipeline.
pub fn sanitize_provider_options(provider_options: &Option<IndexMap<String, JsonObject>>) -> Value {
    match provider_options {
        None => Value::Null,
        Some(provider_options) => {
            let mut sanitized = JsonObject::new();
            for (provider, options) in provider_options {
                sanitized.insert(
                    provider.clone(),
                    JsonValue::Object(redact_credential_options(&JsonValue::Object(
                        options.clone(),
                    ))),
                );
            }
            JsonValue::Object(sanitized)
        }
    }
}

/// `projectPreparedKernelEffects`.
fn kernel_effects(tools: &[CompiledToolDefinition]) -> Vec<Value> {
    let mut effects = Vec::new();
    for tool in tools {
        let Some(behavior) = &tool.behavior else {
            continue;
        };
        let Some(handling) = &behavior.handling else {
            continue;
        };
        let effect = match handling {
            // Inline completion is executor policy, not a separate kernel effect.
            CompiledToolHandling::Inline { .. } => continue,
            CompiledToolHandling::Dispatch { action } => {
                let action_wire = if matches!(action, DispatchAction::SelfAgent) {
                    "subagent-call".to_string()
                } else {
                    serde_json::to_value(action)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_string))
                        .unwrap_or_default()
                };
                json!({
                    "action": action_wire,
                    "audience": behavior.availability,
                    "kind": "dispatch",
                    "sourceId": tool.source_id,
                })
            }
            CompiledToolHandling::ProviderTool { .. } => json!({
                "audience": behavior.availability,
                "kind": "provider-tool",
                "sourceId": tool.source_id,
            }),
            CompiledToolHandling::RequestInput { .. } => json!({
                "audience": behavior.availability,
                "kind": "request-input",
                "sourceId": tool.source_id,
            }),
            CompiledToolHandling::WorkflowTool { .. } => json!({
                "action": "workflow-tool-call",
                "audience": behavior.availability,
                "kind": "dispatch",
                "sourceId": tool.source_id,
            }),
        };
        effects.push(effect);
    }
    effects
}

/// `summarizeNode`.
fn summarize_node(resources: &CompiledAgentResources) -> Value {
    json!({
        "channels": resources.channel_routes.effective.len(),
        "connections": resources.connections.len(),
        "hooks": resources.hooks.len(),
        "instructions": resources.instructions.len(),
        "memories": resources.memories.len(),
        "schedules": resources.schedules.len(),
        "skills": resources.skills.len(),
        "tools": resources.tools.len(),
    })
}

/// `collectCompositionDiagnostics`.
fn composition_diagnostics(all_resources: &[&CompiledAgentResources]) -> Value {
    let mut disabled = Vec::new();
    let mut shadowed = Vec::new();
    for resources in all_resources {
        let AgentSourceComposition { entries } = &resources.source_composition;
        for entry in entries {
            match entry {
                AgentSourceCompositionEntry::Disabled { source } => disabled.push(json!({
                    "kind": "disabled",
                    "logicalPath": source.logical_path,
                    "owner": source.owner,
                    "sourceId": source.source_id,
                })),
                AgentSourceCompositionEntry::Shadowed {
                    source,
                    winner_source_id,
                } => shadowed.push(json!({
                    "kind": "shadowed",
                    "logicalPath": source.logical_path,
                    "owner": source.owner,
                    "sourceId": source.source_id,
                    "winnerSourceId": winner_source_id,
                })),
            }
        }
    }
    json!({ "disabled": disabled, "shadowed": shadowed })
}

/// `collectRemoteAgents`.
fn remote_agents(all_resources: &[&CompiledAgentResources]) -> Vec<Value> {
    let mut out = Vec::new();
    for resources in all_resources {
        for remote in &resources.remote_agents {
            let mut obj = json!({
                "logicalPath": remote.logical_path,
                "owner": remote.owner,
                "sourceId": remote.source_id,
                "sourceKind": "module",
                "binding": binding_json(&remote.binding),
                "description": remote.description,
                "name": remote.name,
                "nodeId": remote.node_id,
                "parentNodeId": remote.parent_node_id,
                "url": remote.url,
            });
            if let Some(export_name) = &remote.export_name {
                obj["exportName"] = json!(export_name);
            }
            out.push(obj);
        }
    }
    out
}

fn remote_agents_section(all_resources: &[&CompiledAgentResources]) -> Value {
    let entries = remote_agents(all_resources);
    json!({ "total": entries.len(), "entries": entries })
}

fn subagents_local(manifest: &CompiledAgentManifest, bindings: &Bindings) -> Value {
    let local: Vec<Value> = manifest
        .subagents
        .iter()
        .map(|node| {
            let description = match &node.agent {
                CompiledSubagentAgent::Static { description, .. } => description.clone(),
                CompiledSubagentAgent::Dynamic { .. } => String::new(),
            };
            let mut obj = owned_source(
                bindings,
                &node.source_id,
                &node.logical_path,
                "module",
                Some(&node.owner),
                node.export_name.as_deref(),
            );
            obj["description"] = json!(description);
            obj["entryPath"] = json!(node.entry_path);
            obj["name"] = json!(node.name);
            obj["nodeId"] = json!(node.node_id);
            obj["parentNodeId"] = json!(node.parent_node_id);
            obj["rootPath"] = json!(node.root_path);
            obj["summary"] = summarize_node(node.resources());
            if let CompiledSubagentAgent::Dynamic {
                config_resolver, ..
            } = &node.agent
            {
                // eve looks this up against the dynamic subagent's own resource tree, not the
                // root manifest's bindings (the config resolver module is compiled as part of
                // that subagent's own resources).
                obj["configResolver"] = dynamic_resolver(
                    &node.resources().bindings,
                    &config_resolver.source_id,
                    &config_resolver.logical_path,
                    config_resolver.export_name.as_deref(),
                    &config_resolver.event_names,
                    "config",
                );
            }
            obj
        })
        .collect();
    json!({ "local": local, "total": manifest.subagents.len() })
}

/// Presence of the two gateway credentials (`GatewayCredentialPresence` in eve's
/// `internal/resolve-model-endpoint-status.ts`). Only meaningful for gateway routing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GatewayCredentialPresence {
    /// `AI_GATEWAY_API_KEY` is set.
    pub api_key: bool,
    /// A Vercel OIDC token is available.
    pub oidc: bool,
    /// A development-broker gateway account (`credential: "oauth"`).
    pub account: bool,
    /// The account's team name, when known.
    pub team: Option<String>,
}

/// The ChatGPT sign-in state projected into `endpoint` (`toChatGptEndpoint`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChatGptEndpoint {
    /// `checking` | `ready` | `signed-out` | `reauth-required` | `unavailable`.
    pub state: String,
    /// Only reported for a `ready` state.
    pub account_label: Option<String>,
}

/// Runtime inputs of eve's `buildAgentInfoResponse` beyond the manifest and mode.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentInfoRuntimeInput {
    /// Gateway credential presence for the static model's routing.
    pub gateway_credentials: GatewayCredentialPresence,
    /// ChatGPT sign-in state, for `codex` routing only.
    pub chatgpt_auth: Option<ChatGptEndpoint>,
}

/// `isChatGptModelRouting` (`shared/chatgpt-model.ts`).
fn is_chatgpt_model_routing(routing: &ModelRouting) -> bool {
    matches!(routing, ModelRouting::External { provider } if provider == "codex")
}

/// `hasEnvValue`.
fn has_env_value(value: Option<String>) -> bool {
    adam_model::model_auth::has_env_value(value.as_deref())
}

/// eve's `resolveGatewayCredentialPresence` (`internal/nitro/routes/info.ts`), outside the dev
/// broker path: `AI_GATEWAY_API_KEY` wins, external routing never probes OIDC, and otherwise an
/// OIDC token must be present. `env` is the process-environment seam.
pub fn resolve_gateway_credential_presence(
    routing: &ModelRouting,
    env: impl Fn(&str) -> Option<String>,
) -> GatewayCredentialPresence {
    let api_key = has_env_value(env("AI_GATEWAY_API_KEY"));
    if matches!(routing, ModelRouting::External { .. }) || api_key {
        return GatewayCredentialPresence {
            api_key,
            ..GatewayCredentialPresence::default()
        };
    }
    GatewayCredentialPresence {
        oidc: has_env_value(env("VERCEL_OIDC_TOKEN")),
        ..GatewayCredentialPresence::default()
    }
}

/// `resolveGatewayCredentialPresence` in full: under `adam dev`, gateway routing reads the
/// development model-auth broker, then the selected connection
/// (`resolveGatewayModelCredential`); a lookup failure reports nothing connected rather than
/// breaking inspection. Everywhere else it is [`resolve_gateway_credential_presence`].
pub async fn resolve_gateway_credential_presence_with(
    routing: &ModelRouting,
    ctx: &ModelAuthContext,
) -> GatewayCredentialPresence {
    if matches!(routing, ModelRouting::Gateway { .. }) && ctx.env.is_dev() {
        let credential = match read_development_model_credential(
            &ctx.env,
            DevelopmentModelProvider::Gateway,
            None,
            None,
        )
        .await
        {
            Ok(Some(credential)) => Ok(credential),
            Ok(None) => resolve_gateway_model_credential(ctx, None).await,
            Err(error) => Err(error),
        };
        return match credential {
            Ok(credential) => GatewayCredentialPresence {
                api_key: credential.kind == CredentialKind::ApiKey,
                oidc: credential.kind == CredentialKind::Oidc,
                account: credential.kind == CredentialKind::Oauth,
                team: credential.team_name,
            },
            Err(_) => GatewayCredentialPresence::default(),
        };
    }
    resolve_gateway_credential_presence(routing, |name| ctx.env.get(name))
}

/// `resolveChatGptAuthState` (`internal/nitro/routes/info.ts`): outside `adam dev` this process's
/// Codex token broker re-probes at this readiness boundary; under `adam dev` the host's broker
/// answers (any failure reads as signed out).
pub async fn resolve_chatgpt_auth_state(env: &ModelAuthEnv) -> ChatGptAuthState {
    if !development_model_broker_available(env) {
        return default_codex_token_broker().refresh_state().await;
    }
    match read_development_model_credential(env, DevelopmentModelProvider::ChatGpt, None, None)
        .await
    {
        Ok(Some(credential)) => ChatGptAuthState::Ready {
            account_label: credential.account_label,
        },
        _ => ChatGptAuthState::SignedOut,
    }
}

/// `toChatGptEndpoint`: the sign-in state projected into the endpoint; only a `ready` state
/// reports its account label.
pub fn chatgpt_endpoint(state: &ChatGptAuthState) -> ChatGptEndpoint {
    ChatGptEndpoint {
        state: state.kind().to_string(),
        account_label: match state {
            ChatGptAuthState::Ready { account_label } => account_label.clone(),
            _ => None,
        },
    }
}

/// eve's `createAgentInfoPayload` runtime inputs for `manifest`'s static model.
pub async fn resolve_agent_info_runtime_input(
    manifest: &CompiledAgentManifest,
    ctx: &ModelAuthContext,
) -> AgentInfoRuntimeInput {
    let routing = match (&manifest.config.dynamic_model, &manifest.config.model) {
        (None, Some(model)) => Some(&model.routing),
        _ => None,
    };
    let Some(routing) = routing else {
        return AgentInfoRuntimeInput::default();
    };
    AgentInfoRuntimeInput {
        gateway_credentials: resolve_gateway_credential_presence_with(routing, ctx).await,
        chatgpt_auth: if is_chatgpt_model_routing(routing) {
            Some(chatgpt_endpoint(
                &resolve_chatgpt_auth_state(&ctx.env).await,
            ))
        } else {
            None
        },
    }
}

/// `resolveModelEndpointStatus`: build-time routing plus runtime credential presence, as the
/// consumer-facing `ModelEndpointStatus`.
pub fn resolve_model_endpoint_status(
    routing: &ModelRouting,
    credentials: &GatewayCredentialPresence,
    chatgpt: Option<&ChatGptEndpoint>,
) -> Value {
    match routing {
        ModelRouting::External { provider } => match chatgpt {
            Some(chatgpt) if is_chatgpt_model_routing(routing) => {
                let mut endpoint = json!({ "kind": "chatgpt", "state": chatgpt.state });
                if let Some(label) = &chatgpt.account_label {
                    endpoint["accountLabel"] = json!(label);
                }
                endpoint
            }
            _ => json!({ "kind": "external", "provider": provider }),
        },
        ModelRouting::Gateway { .. } => {
            if credentials.account {
                let mut endpoint =
                    json!({ "kind": "gateway", "connected": true, "credential": "oauth" });
                if let Some(team) = &credentials.team {
                    endpoint["team"] = json!(team);
                }
                return endpoint;
            }
            match resolve_gateway_credential(&GatewayCredentialEvidence {
                api_key_in_env: credentials.api_key,
                oidc_available: credentials.oidc,
                ..GatewayCredentialEvidence::default()
            }) {
                Some(resolution) => json!({
                    "kind": "gateway",
                    "connected": true,
                    "credential": resolution.credential(),
                }),
                None => json!({ "kind": "gateway", "connected": false }),
            }
        }
    }
}

/// Builds the `/eve/v1/info` JSON body for the root agent, resolving the model endpoint from the
/// process environment, the dev model-auth broker and the Codex token broker (eve's
/// `createAgentInfoPayload`).
pub async fn build_agent_info_response(
    manifest: &CompiledAgentManifest,
    mode: HostMode,
) -> serde_json::Value {
    let input = resolve_agent_info_runtime_input(manifest, &ModelAuthContext::process()).await;
    build_agent_info_response_with(manifest, mode, &input)
}

/// `buildAgentInfoResponse` with explicit runtime inputs.
pub fn build_agent_info_response_with(
    manifest: &CompiledAgentManifest,
    mode: HostMode,
    input: &AgentInfoRuntimeInput,
) -> serde_json::Value {
    let config = &manifest.config;
    let bindings = &manifest.node.resources.bindings;
    let all_resources: Vec<&CompiledAgentResources> = std::iter::once(&manifest.node.resources)
        .chain(manifest.subagents.iter().map(|s| s.resources()))
        .collect();

    let model = if config.dynamic_model.is_none()
        && let Some(model) = &config.model
    {
        // eve's model object is `.strict()` and its optional fields are not nullable, so absent
        // values are omitted (as `JSON.stringify` drops `undefined`).
        let mut obj = json!({
            "endpoint": resolve_model_endpoint_status(
                &model.routing,
                &input.gateway_credentials,
                input.chatgpt_auth.as_ref(),
            ),
            "id": model.id,
            "routing": model.routing,
        });
        if let Some(tokens) = model.context_window_tokens {
            obj["contextWindowTokens"] = json!(tokens);
        }
        if model.provider_options.is_some() {
            obj["providerOptions"] = sanitize_provider_options(&model.provider_options);
        }
        if let Some(reasoning) = &config.reasoning {
            obj["reasoning"] = json!(reasoning);
        }
        if let Some(source) = &model.source {
            obj["source"] = module_source(
                bindings,
                &source.source_id,
                &source.logical_path,
                "module",
                source.export_name.as_deref(),
            );
        }
        obj
    } else if let Some(dynamic) = &config.dynamic_model {
        let resolver = dynamic_resolver(
            bindings,
            &dynamic.source_id,
            &dynamic.logical_path,
            dynamic.export_name.as_deref(),
            &dynamic.event_names,
            "model",
        );
        let mut obj = json!({ "routing": { "kind": "dynamic", "resolver": resolver } });
        if let Some(reasoning) = &config.reasoning {
            obj["reasoning"] = json!(reasoning);
        }
        obj
    } else {
        Value::Null
    };

    let agent_config_source = module_source(
        bindings,
        &config.source.source_id,
        &config.source.logical_path,
        "module",
        config.source.export_name.as_deref(),
    );

    json!({
        "kind": "eve-agent-info",
        "mode": mode.as_wire_str(),
        "version": 4,
        "capabilities": { "devRoutes": mode.is_development() },
        "agent": {
            "agentRoot": manifest.agent_root,
            "appRoot": manifest.app_root,
            "config": agent_config_source,
            "description": config.description,
            "model": model,
            "name": config.name,
            "nodeId": ROOT_COMPILED_AGENT_NODE_ID,
            "outputSchema": config.output_schema,
        },
        "channels": {
            "routes": manifest.channel_routes.effective.iter().map(|route| {
                let mut obj = module_source(
                    bindings,
                    &route.source_id,
                    &route.logical_path,
                    "module",
                    route.export_name.as_deref(),
                );
                obj["adapterKind"] = json!(route.adapter_kind);
                obj["method"] = json!(route.method);
                obj["name"] = json!(route.name);
                obj["urlPath"] = json!(route.url_path);
                obj
            }).collect::<Vec<_>>(),
            "shadowed": manifest.channel_routes.shadowed,
        },
        "composition": composition_diagnostics(&all_resources),
        "connections": manifest.connections.iter().map(|c| {
            let mut obj = module_source(bindings, &c.source_id, &c.logical_path, "module", c.export_name.as_deref());
            obj["connectionName"] = json!(c.connection_name);
            obj["description"] = json!(c.description);
            obj["hasApproval"] = json!(false);
            obj["hasAuthorization"] = json!(c.vercel_connect.is_some());
            obj["hasHeaders"] = json!(false);
            obj["protocol"] = json!(c.protocol);
            obj["url"] = json!(c.url);
            obj
        }).collect::<Vec<_>>(),
        "diagnostics": {
            "discoveryErrors": manifest.diagnostics_summary.errors,
            "discoveryWarnings": manifest.diagnostics_summary.warnings,
        },
        "hooks": manifest.hooks.iter().map(|h| {
            let mut obj = module_source(bindings, &h.source_id, &h.logical_path, "module", h.export_name.as_deref());
            obj["eventNames"] = json!(h.event_names);
            obj["slug"] = json!(h.slug);
            obj
        }).collect::<Vec<_>>(),
        "instructions": {
            "dynamic": manifest.dynamic_instructions.iter().map(|d| {
                dynamic_resolver(bindings, &d.source_id, &d.logical_path, d.export_name.as_deref(), &d.event_names, &d.slug)
            }).collect::<Vec<_>>(),
            "static": manifest.instructions.iter().map(|i| {
                let (owner, source_kind) = match i {
                    adam_compiler::manifest::CompiledInstructionsDefinition::Markdown { owner, .. } => (Some(owner), "markdown"),
                    adam_compiler::manifest::CompiledInstructionsDefinition::Module { .. } => (None, "module"),
                };
                let mut obj = owned_source(bindings, i.source_id(), i.logical_path(), source_kind, owner, None);
                obj["content"] = json!(i.content());
                obj["name"] = json!(i.name());
                obj["role"] = json!(i.role());
                obj
            }).collect::<Vec<_>>(),
        },
        "kernelEffects": kernel_effects(&manifest.tools),
        "memories": manifest.memories.iter().map(|m| {
            let mut obj = module_source(bindings, &m.source_id, &m.logical_path, "module", m.export_name.as_deref());
            obj["description"] = json!(m.description);
            obj["slot"] = json!(m.slot);
            obj["visibility"] = json!(m.visibility);
            obj
        }).collect::<Vec<_>>(),
        "remoteAgents": remote_agents_section(&all_resources),
        "sandbox": {
            "backendKind": manifest.sandbox.backend_name,
            "description": manifest.sandbox.description,
            "hasBootstrap": false,
            "hasOnSession": false,
            "revalidationKey": manifest.sandbox.revalidation_key,
            "sourceHash": manifest.sandbox.source_hash,
            "binding": bindings.get(&manifest.sandbox.source_id).map(binding_json),
            "logicalPath": manifest.sandbox.logical_path,
            "owner": bindings.get(&manifest.sandbox.source_id).map(|b| owner_json(&b.owner)),
            "sourceId": manifest.sandbox.source_id,
            "sourceKind": "module",
        },
        "schedules": manifest.schedules.iter().map(|s| {
            let source_kind = match s.source_kind {
                adam_compiler::manifest::CompiledScheduleSourceKind::Markdown => "markdown",
                adam_compiler::manifest::CompiledScheduleSourceKind::Module => "module",
            };
            let mut obj = owned_source(bindings, &s.source_id, &s.logical_path, source_kind, s.owner.as_ref(), None);
            obj["cron"] = json!(s.cron);
            obj["hasRun"] = json!(s.has_run);
            obj["markdown"] = json!(s.markdown);
            obj["name"] = json!(s.name);
            obj
        }).collect::<Vec<_>>(),
        "skills": {
            "dynamic": manifest.dynamic_skills.iter().map(|d| {
                dynamic_resolver(bindings, &d.source_id, &d.logical_path, d.export_name.as_deref(), &d.event_names, &d.slug)
            }).collect::<Vec<_>>(),
            "static": manifest.skills.iter().map(|s| {
                let source_kind = match s.source_kind {
                    adam_compiler::manifest::CompiledSkillSourceKind::Markdown => "markdown",
                    adam_compiler::manifest::CompiledSkillSourceKind::Module => "module",
                    adam_compiler::manifest::CompiledSkillSourceKind::SkillPackage => "skill-package",
                };
                let mut obj = owned_source(bindings, &s.source_id, &s.logical_path, source_kind, s.owner.as_ref(), s.export_name.as_deref());
                obj["description"] = json!(s.description);
                obj["license"] = json!(s.license);
                obj["markdown"] = json!(s.markdown);
                obj["metadata"] = json!(s.metadata);
                obj["name"] = json!(s.name);
                obj
            }).collect::<Vec<_>>(),
        },
        "subagents": subagents_local(manifest, bindings),
        "tools": {
            "dynamic": manifest.dynamic_tools.iter().map(|d| {
                dynamic_resolver(bindings, &d.source_id, &d.logical_path, d.export_name.as_deref(), &d.event_names, &d.slug)
            }).collect::<Vec<_>>(),
            "static": manifest.tools.iter().map(|t| {
                let mut obj = module_source(bindings, &t.source_id, &t.logical_path, "module", t.export_name.as_deref());
                obj["description"] = json!(t.description);
                obj["hasAuth"] = json!(false);
                obj["hasExecute"] = json!(t.has_execute);
                obj["hasModelOutputProjection"] = json!(t.has_model_output_projection);
                obj["hasOutputSchema"] = json!(t.output_schema.is_some());
                obj["inputSchema"] = json!(t.input_schema);
                obj["name"] = json!(t.name);
                obj["outputSchema"] = json!(t.output_schema);
                obj["requiresApproval"] = json!(t.requires_approval);
                obj
            }).collect::<Vec<_>>(),
        },
        "workspace": {
            "resourceRoot": manifest.workspace_resource_root,
            "rootEntries": manifest.workspace_resource_root.root_entries,
        },
    })
}

/// Ports of eve's `internal/resolve-model-endpoint-status.test.ts` (`resolveModelEndpointStatus`).
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use adam_model::model_auth::ModelAuthResult;
    use adam_model::model_auth::chatgpt::app_server::CodexAppServer;
    use adam_model::model_auth::chatgpt::credential_store::{
        SecretChatGptSessionStorage, SessionChatGptCredentialStore,
    };
    use adam_model::model_auth::chatgpt::{
        ChatGptToken, CodexTokenBroker, install_default_codex_token_broker,
    };
    use adam_model::model_auth::store::{MemoryModelSecretStore, ModelSecrets};

    use super::*;

    fn presence(api_key: bool, oidc: bool) -> GatewayCredentialPresence {
        GatewayCredentialPresence {
            api_key,
            oidc,
            ..GatewayCredentialPresence::default()
        }
    }

    fn gateway() -> ModelRouting {
        ModelRouting::Gateway {
            target: "openai".into(),
            byok: None,
        }
    }

    fn env_of(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name: &str| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_string())
        }
    }

    /// eve `shared/chatgpt-model.test.ts`: "identifies the Codex external route used by ChatGPT
    /// models".
    #[test]
    fn identifies_the_codex_external_route_used_by_chatgpt_models() {
        assert!(is_chatgpt_model_routing(&ModelRouting::External {
            provider: "codex".into(),
        }));
        assert!(!is_chatgpt_model_routing(&ModelRouting::External {
            provider: "openai".into(),
        }));
        assert!(!is_chatgpt_model_routing(&gateway()));
    }

    #[test]
    fn reports_an_external_endpoint_without_a_connectedness_claim() {
        let routing = ModelRouting::External {
            provider: "anthropic".into(),
        };
        assert_eq!(
            resolve_model_endpoint_status(&routing, &presence(false, false), None),
            json!({ "kind": "external", "provider": "anthropic" })
        );
    }

    #[test]
    fn reports_brokered_chatgpt_readiness_for_the_codex_provider() {
        let routing = ModelRouting::External {
            provider: "codex".into(),
        };
        let chatgpt = ChatGptEndpoint {
            state: "reauth-required".into(),
            account_label: None,
        };
        assert_eq!(
            resolve_model_endpoint_status(&routing, &presence(false, false), Some(&chatgpt)),
            json!({ "kind": "chatgpt", "state": "reauth-required" })
        );
    }

    #[test]
    fn reports_gateway_connected_via_api_key_which_outranks_oidc() {
        assert_eq!(
            resolve_model_endpoint_status(&gateway(), &presence(true, true), None),
            json!({ "kind": "gateway", "connected": true, "credential": "api-key" })
        );
    }

    #[test]
    fn reports_gateway_connected_via_oidc_when_only_the_token_is_present() {
        assert_eq!(
            resolve_model_endpoint_status(&gateway(), &presence(false, true), None),
            json!({ "kind": "gateway", "connected": true, "credential": "oidc" })
        );
    }

    #[test]
    fn reports_gateway_not_connected_when_neither_credential_is_present() {
        assert_eq!(
            resolve_model_endpoint_status(&gateway(), &presence(false, false), None),
            json!({ "kind": "gateway", "connected": false })
        );
    }

    #[test]
    fn gateway_presence_reads_the_api_key_then_the_oidc_token() {
        assert_eq!(
            resolve_gateway_credential_presence(
                &gateway(),
                env_of(&[("AI_GATEWAY_API_KEY", "k"), ("VERCEL_OIDC_TOKEN", "t")])
            ),
            presence(true, false)
        );
        assert_eq!(
            resolve_gateway_credential_presence(
                &gateway(),
                env_of(&[("AI_GATEWAY_API_KEY", "  "), ("VERCEL_OIDC_TOKEN", "t")])
            ),
            presence(false, true)
        );
        let external = ModelRouting::External {
            provider: "anthropic".into(),
        };
        assert_eq!(
            resolve_gateway_credential_presence(&external, env_of(&[("VERCEL_OIDC_TOKEN", "t")])),
            presence(false, false)
        );
    }

    fn ctx(env: &[(&str, &str)]) -> (Arc<MemoryModelSecretStore>, ModelAuthContext) {
        let store = Arc::new(MemoryModelSecretStore::new());
        let ctx = ModelAuthContext::new(
            ModelAuthEnv::from_map(env.iter().copied()),
            Arc::new(ModelSecrets::new(store.clone())),
        );
        (store, ctx)
    }

    #[tokio::test]
    async fn development_presence_reads_the_selected_connection() {
        let (store, dev) = ctx(&[("EVE_DEV", "1"), ("EVE_MODEL_CONNECTION", "ai-gateway-key")]);
        store.insert("ai-gateway-key", "saved-key");
        assert_eq!(
            resolve_gateway_credential_presence_with(&gateway(), &dev).await,
            presence(true, false)
        );

        let (_, missing) = ctx(&[("EVE_DEV", "1")]);
        assert_eq!(
            resolve_gateway_credential_presence_with(&gateway(), &missing).await,
            presence(false, false)
        );

        let (_, deployed) = ctx(&[("VERCEL_OIDC_TOKEN", "t")]);
        assert_eq!(
            resolve_gateway_credential_presence_with(&gateway(), &deployed).await,
            presence(false, true)
        );
    }

    #[tokio::test]
    async fn development_presence_reports_a_vercel_account_and_its_team() {
        let (_, dev) = ctx(&[("EVE_DEV", "1"), ("EVE_MODEL_CONNECTION", "vercel")]);
        dev.secrets
            .write_vercel_session(
                &adam_model::model_auth::store::VercelSession {
                    access_token: "account-token".into(),
                    refresh_token: "refresh".into(),
                    expires_at: adam_model::model_auth::vercel::now_ms() + 3_600_000,
                    team_id: "team_a".into(),
                    team_name: "Alice".into(),
                },
                adam_model::model_auth::vercel::VERCEL_MODEL_CLIENT_ID,
            )
            .await
            .unwrap();
        let presence = resolve_gateway_credential_presence_with(&gateway(), &dev).await;
        assert!(presence.account);
        assert_eq!(presence.team.as_deref(), Some("Alice"));
        assert_eq!(
            resolve_model_endpoint_status(&gateway(), &presence, None),
            json!({ "kind": "gateway", "connected": true, "credential": "oauth", "team": "Alice" })
        );
    }

    struct ReadyAppServer;

    impl CodexAppServer for ReadyAppServer {
        fn resolve_token(
            &self,
            _force_refresh: bool,
            _now_ms: u64,
        ) -> adam_definitions::BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
            Box::pin(async {
                Ok(ChatGptToken {
                    account_label: Some("alice@example.com".into()),
                    ..ChatGptToken::new("codex-token")
                })
            })
        }
    }

    /// "preflights ChatGPT auth for Codex-backed models"
    #[tokio::test]
    async fn preflights_chatgpt_auth_for_codex_backed_models() {
        install_default_codex_token_broker(CodexTokenBroker::new(
            Arc::new(ReadyAppServer),
            Arc::new(SessionChatGptCredentialStore::new(Arc::new(
                SecretChatGptSessionStorage::new(Arc::new(ModelSecrets::new(Arc::new(
                    MemoryModelSecretStore::new(),
                )))),
            ))),
            Arc::new(|| 1_800_000_000_000),
        ));
        let state = resolve_chatgpt_auth_state(&ModelAuthEnv::from_map::<&str, &str>([])).await;
        let endpoint = chatgpt_endpoint(&state);
        assert_eq!(endpoint.state, "ready");
        let routing = ModelRouting::External {
            provider: "codex".into(),
        };
        assert_eq!(
            resolve_model_endpoint_status(&routing, &presence(false, false), Some(&endpoint)),
            json!({ "kind": "chatgpt", "state": "ready", "accountLabel": "alice@example.com" })
        );
        assert_eq!(
            chatgpt_endpoint(&ChatGptAuthState::SignedOut),
            ChatGptEndpoint {
                state: "signed-out".into(),
                account_label: None
            }
        );
    }
}
