//! Memory-provider tool advertisement through the dynamic-tool lifecycle
//! (`context/memory-tools.ts`'s `createMemoryToolDynamicDefinition`).
//!
//! eve compiles a synthetic `tools/<slot>.ts` module per memory definition
//! (`framework/sources/modules/memory-wrapper.ts`) whose namespace resolves to
//! `createMemoryToolDynamicDefinition(definition, slot)`: a `turn.started`-only dynamic tool
//! resolver that reads the slot's turn lock out of the ambient context, calls
//! `definition.provider.tools()`, and qualifies each returned tool as `${slot}__${key}`.
//!
//! adam has no dynamically loaded module graph to synthesize a compiled source into, so the
//! equivalent [`ResolvedDynamicToolResolver`] is built directly here from the runtime's resolved
//! memory definitions and appended to the agent's authored dynamic tool resolvers
//! ([`SessionLifecycles::new`](crate::lifecycles::session_lifecycles::SessionLifecycles::new)). The qualification itself (`${slot}__${key}`, collision/slug
//! validation) is handled by the existing dynamic-tool dispatch path via `extension_namespace`,
//! exactly as it is for any other namespaced dynamic tool resolver.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::container::current_context;
use adam_context::keys::TURN_MEMORY_LOCKS_KEY;
use adam_definitions::durable_callbacks::{
    LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::{DynamicDefinition, DynamicResolveContext};
use adam_definitions::memory::{MemoryToolDefinition, MemoryToolsContext};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{DynamicToolResult, ToolDefinition};
use adam_definitions::{BoxError, BoxFuture};
use adam_discover::grammar::TOOL_SLUG_PATTERN;
use adam_harness::dynamic_tools::{
    DurableApprovalRequestCallback, DurableApprovalResponseCallback, DurableExecuteCallback,
    DurableToModelOutputCallback,
};
#[cfg(test)]
use adam_protocol::JsonValue;

use crate::types::{ResolvedDynamicToolResolver, ResolvedMemoryDefinition};

/// Builds the synthetic `turn.started` dynamic tool resolver for one resolved memory definition
/// (`createMemoryToolDynamicDefinition(definition, slot)` plus the `memory-wrapper.ts` module
/// identity that names it in eve).
pub fn create_memory_tool_dynamic_resolver(
    memory: &ResolvedMemoryDefinition,
) -> ResolvedDynamicToolResolver {
    let slot = memory.slot.clone();
    let definition = memory.definition.clone();
    let handler_slot = slot.clone();
    let handler_definition = definition.clone();

    let handler: adam_definitions::dynamic::DynamicResolver<DynamicToolResult> =
        Arc::new(move |resolve: DynamicResolveContext| {
            let slot = handler_slot.clone();
            let definition = handler_definition.clone();
            Box::pin(async move { resolve_memory_tools(&slot, &definition, resolve).await })
        });

    ResolvedDynamicToolResolver {
        slug: format!("memory-tools:{slot}"),
        definition: Arc::new(DynamicDefinition::new(handler).with_callback_rebind()),
        rebind_missing_callbacks: true,
        extension_namespace: Some(slot.clone()),
        source: ModuleSourceRef::new(
            format!(
                "adam:memory-wrapper:tools/{slot}.rs:from:{}",
                memory.source.logical_path
            ),
            format!("tools/{slot}.rs"),
        ),
    }
}

/// `events["turn.started"]` from `createMemoryToolDynamicDefinition`: reads this slot's turn
/// lock (`loadContext().get(TurnMemoryLocksKey)?.[slot]`), asks the provider for its tools, and
/// qualifies/validates each one exactly as eve does.
async fn resolve_memory_tools(
    slot: &str,
    definition: &adam_definitions::memory::MemoryDefinition,
    resolve: DynamicResolveContext,
) -> Result<DynamicToolResult, BoxError> {
    if current_context().is_none() {
        return Ok(DynamicToolResult::None);
    }
    let memo_slot = slot.to_string();
    let key = serde_json::json!([
        "memory-tools",
        slot,
        resolve.turn.as_ref().map(|t| t.id.as_str())
    ]);
    let kept = resolve
        .memo
        .get_or_init(key, move |_| async move {
            let ctx =
                current_context().ok_or("Memory observation needs its owning runtime context.")?;
            let locked = adam_context::ContextReaderExt::get(&*ctx.lock(), &TURN_MEMORY_LOCKS_KEY)
                .and_then(|locks| locks.get(&memo_slot))
                .cloned();
            Ok(serde_json::to_value(locked)?)
        })
        .await?;
    let locked: Option<adam_context::keys::LockedMemorySlot> = serde_json::from_value(kept)?;
    let Some(locked) = locked else {
        return Ok(DynamicToolResult::None);
    };

    let tools_context = MemoryToolsContext {
        resolve,
        scope: locked.scope,
        slot: slot.to_string(),
        turn: locked.turn,
    };
    let Some(tool_set) = definition.provider.tools(tools_context).await? else {
        return Ok(DynamicToolResult::None);
    };

    let mut out = BTreeMap::new();
    for (key, tool) in tool_set {
        let name = format!("{slot}__{key}");
        if !TOOL_SLUG_PATTERN.is_match(&name) {
            return Err(format!(
                "Memory provider tool name \"{name}\" must start with an ASCII letter, contain only letters, digits, underscores, or dashes, and be at most 64 characters."
            )
            .into());
        }
        let description = match &definition.description {
            Some(prefix) => format!("{prefix}\n\n{}", tool.description),
            None => tool.description.clone(),
        };
        out.insert(
            key.clone(),
            Arc::new(build_memory_tool_definition(slot, &key, description, tool)),
        );
    }
    Ok(DynamicToolResult::Map(out))
}

/// Qualifies one provider `MemoryToolDefinition` into a dynamic-tool-lifecycle `ToolDefinition`,
/// stamping every callback the provider populated as a durable dynamic callback
/// (`stampDurableDynamicToolCallbacks`), so it replays exactly like any other dynamic tool.
fn build_memory_tool_definition(
    slot: &str,
    key: &str,
    description: String,
    tool: MemoryToolDefinition,
) -> ToolDefinition {
    let closure = serde_json::json!({ "slot": slot, "key": key })
        .as_object()
        .cloned()
        .unwrap_or_default();

    let mut definition =
        ToolDefinition::new(description, tool.input_schema.clone(), tool.execute.clone());
    definition.output_schema = tool.output_schema.clone();
    definition.approval = tool.approval.clone();
    definition.to_model_output = tool.to_model_output.clone();

    let execute_inner = tool.execute.clone();
    let execute: DurableExecuteCallback = Arc::new(move |_closure, input, ctx| {
        let execute_inner = execute_inner.clone();
        execute_inner(input, ctx)
    });
    let mut durable = LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(execute, closure.clone())),
        ..Default::default()
    };

    if let Some(approval) = &tool.approval {
        let request_policy = approval.request_policy().clone();
        let request: DurableApprovalRequestCallback =
            Arc::new(move |_closure, context| request_policy(context));
        durable.approval_request =
            Some(StampedDurableDynamicCallback::new(request, closure.clone()));
        if let Some(response_policy) = approval.response_policy() {
            let response_policy = response_policy.clone();
            let response: DurableApprovalResponseCallback =
                Arc::new(move |_closure, context| response_policy(context));
            durable.approval_response = Some(StampedDurableDynamicCallback::new(
                response,
                closure.clone(),
            ));
        }
    }

    if let Some(to_model_output) = &tool.to_model_output {
        let to_model_output = to_model_output.clone();
        let callback: DurableToModelOutputCallback = Arc::new(move |_closure, output| {
            let to_model_output = to_model_output.clone();
            let fut: BoxFuture<'static, Result<adam_definitions::tool::ToolModelOutput, BoxError>> =
                Box::pin(async move {
                    to_model_output(output)
                        .await
                        .map_err(|error| Box::new(error) as BoxError)
                });
            fut
        });
        durable.to_model_output = Some(StampedDurableDynamicCallback::new(
            callback,
            closure.clone(),
        ));
    }

    definition.durable_callbacks = Some(durable);
    definition
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::memory::{
        MemoryDefinition, MemoryProvider, MemoryScope, MemoryScopeDefinition, MemoryScopeValue,
        MemoryToolsContext,
    };
    use adam_definitions::tool::ToolOutcome;
    use adam_definitions::{BoxError, BoxFuture};

    struct SavesOneTool;
    impl MemoryProvider for SavesOneTool {
        fn recall_turn_started(
            &self,
            _context: adam_definitions::memory::MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<adam_definitions::memory::MemoryRecallResult, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn tools(
            &self,
            _context: MemoryToolsContext,
        ) -> BoxFuture<'_, Result<Option<adam_definitions::memory::MemoryToolSet>, BoxError>>
        {
            Box::pin(async {
                let mut set = adam_definitions::memory::MemoryToolSet::new();
                set.insert(
                    "save".to_string(),
                    MemoryToolDefinition {
                        approval: None,
                        description: "Save a fact.".to_string(),
                        execute: Arc::new(|_input, _ctx| {
                            Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
                        }),
                        input_schema: serde_json::Map::new(),
                        output_schema: None,
                        to_model_output: None,
                    },
                );
                Ok(Some(set))
            })
        }
        fn has_tools(&self) -> bool {
            true
        }
    }

    fn resolved_memory() -> ResolvedMemoryDefinition {
        ResolvedMemoryDefinition {
            definition: Arc::new(MemoryDefinition {
                description: Some("Manage the profile.".to_string()),
                namespace: None,
                provider: Arc::new(SavesOneTool),
                scope: MemoryScopeDefinition::Static("shared".to_string()),
                visibility: None,
            }),
            description: None,
            slot: "profile".to_string(),
            visibility: adam_definitions::memory::MemoryVisibility::Scope,
            source: ModuleSourceRef::new("app:memory/profile.rs", "memory/profile.rs"),
        }
    }

    #[test]
    fn builds_an_ordinary_resolver_namespaced_by_slot() {
        let resolver = create_memory_tool_dynamic_resolver(&resolved_memory());
        assert_eq!(resolver.extension_namespace.as_deref(), Some("profile"));
        assert!(resolver.rebind_missing_callbacks);
    }

    #[tokio::test]
    async fn resolving_without_a_turn_lock_yields_no_tools() {
        let memory = resolved_memory();
        let ctx = crate::lifecycles::test_support::test_context();
        let resolve =
            crate::lifecycles::resolve_context::build_lifecycle_resolve_context(&ctx, vec![], None)
                .unwrap();
        // No `TURN_MEMORY_LOCKS_KEY` is set and no ambient context is installed, mirroring eve's
        // `loadContext().get(TurnMemoryLocksKey)?.[slot]` reading `undefined`.
        let result = resolve_memory_tools(&memory.slot, &memory.definition, resolve)
            .await
            .unwrap();
        assert!(matches!(result, DynamicToolResult::None));
    }

    #[tokio::test]
    async fn resolving_with_a_turn_lock_qualifies_and_stamps_the_provider_tool() {
        let memory = resolved_memory();
        let ctx = crate::lifecycles::test_support::test_context();
        let turn = adam_definitions::memory::MemoryTurnContext {
            id: "turn_0".to_string(),
            input: vec![],
            sequence: 0,
        };
        let scope = MemoryScope {
            key: "scope_key".into(),
            namespace: "ns".into(),
            value: MemoryScopeValue::One("user_1".into()),
        };
        {
            let mut guard = ctx.lock();
            let mut locks = indexmap::IndexMap::new();
            locks.insert(
                memory.slot.clone(),
                adam_context::keys::LockedMemorySlot {
                    scope,
                    slot: memory.slot.clone(),
                    turn,
                    visibility: memory.visibility,
                },
            );
            guard.set(&TURN_MEMORY_LOCKS_KEY, locks);
        }
        let mut resolve = adam_context::scoped(ctx.clone(), async {
            crate::lifecycles::resolve_context::build_lifecycle_resolve_context(&ctx, vec![], None)
                .unwrap()
        })
        .await;
        let run = adam_context::dynamic_memo::MemoRun::open(
            "memory-test".into(),
            "memory".into(),
            Default::default(),
            adam_context::dynamic_memo::MemoMode::Evaluate,
            Default::default(),
        );
        resolve.memo = run.memo();
        let result = adam_context::scoped(
            ctx.clone(),
            resolve_memory_tools(&memory.slot, &memory.definition, resolve),
        )
        .await
        .unwrap();
        let DynamicToolResult::Map(tools) = result else {
            panic!("expected a tool map, got {result:?}");
        };
        let tool = tools.get("save").expect("provider tool present");
        assert!(tool.description.starts_with("Manage the profile."));
        assert!(tool.durable_callbacks.as_ref().unwrap().execute.is_some());
    }

    fn locked_slot(slot: &str, scope_value: &str) -> adam_context::keys::LockedMemorySlot {
        adam_context::keys::LockedMemorySlot {
            scope: MemoryScope {
                key: format!("memscope1_{scope_value}"),
                namespace: "app".into(),
                value: MemoryScopeValue::One(scope_value.to_string()),
            },
            slot: slot.to_string(),
            turn: adam_definitions::memory::MemoryTurnContext {
                id: "turn_0".to_string(),
                input: vec![],
                sequence: 0,
            },
            visibility: adam_definitions::memory::MemoryVisibility::Scope,
        }
    }

    fn ctx_with_session() -> adam_context::SharedContext {
        use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
        let session_id = crate::lifecycles::test_support::next_session_id();
        let mut container = adam_context::ContextContainer::default();
        container.set(&adam_context::keys::STATIC_MODEL_REFERENCE_KEY, None);
        container.set(&AUTH_KEY, None);
        container.set(&SESSION_ID_KEY, session_id.clone());
        container.set(
            &SESSION_KEY,
            Session {
                auth: Default::default(),
                parent: None,
                session_id,
                turn: adam_protocol::SessionTurn {
                    id: "turn_0".to_string(),
                    sequence: 0,
                },
            },
        );
        adam_context::share(container)
    }

    struct RecallOnlyProvider;
    impl MemoryProvider for RecallOnlyProvider {
        fn recall_turn_started(
            &self,
            _context: adam_definitions::memory::MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<adam_definitions::memory::MemoryRecallResult, BoxError>> {
            Box::pin(async { Ok(None) })
        }
    }

    /// "omits tools when the provider has no tool factory"
    #[tokio::test]
    async fn omits_tools_when_the_provider_has_no_tool_factory() {
        let memory = ResolvedMemoryDefinition {
            definition: Arc::new(MemoryDefinition {
                description: None,
                namespace: None,
                provider: Arc::new(RecallOnlyProvider),
                scope: MemoryScopeDefinition::Static("unused".to_string()),
                visibility: None,
            }),
            description: None,
            slot: "profile".to_string(),
            visibility: adam_definitions::memory::MemoryVisibility::Scope,
            source: ModuleSourceRef::new("app:memory/profile.rs", "memory/profile.rs"),
        };
        let ctx = ctx_with_session();
        {
            let mut guard = ctx.lock();
            let mut locks = indexmap::IndexMap::new();
            locks.insert(memory.slot.clone(), locked_slot(&memory.slot, "user_1"));
            guard.set(&TURN_MEMORY_LOCKS_KEY, locks);
        }
        let resolver = create_memory_tool_dynamic_resolver(&memory);

        adam_context::scoped(
            ctx.clone(),
            crate::lifecycles::evaluate_dynamic_tools(
                crate::lifecycles::EvaluateDynamicToolsInput {
                    ctx: &ctx,
                    resolvers: &[resolver],
                    step: &crate::lifecycles::test_support::step_started_data("turn_0", 0),
                    messages: &[],
                    channel_kind: None,
                },
            ),
        )
        .await
        .unwrap();

        let tools = adam_harness::dynamic_tools::build_dynamic_tools(&*ctx.lock()).unwrap();
        assert!(
            tools.is_empty(),
            "expected no dynamic tools, got {}",
            tools.len()
        );
    }

    /// "qualifies provider tools, prepends the slot description, and rebinds latest code with the
    /// captured scope"
    ///
    /// eve replays a tool's `execute`/`inputSchema` by re-invoking `provider.tools()` on every
    /// call against a `context` snapshot durably captured (serialized to JSON) at the *first*
    /// dispatch, so both stay frozen at that original scope no matter how live context changes
    /// later, while `execute`'s *logic* (whatever the module-scoped `version()` closure now
    /// returns) is always current. adam's memory tool wrapper has no such two-phase
    /// closure-snapshot-plus-replay step (`build_memory_tool_definition` above ignores the durable
    /// closure argument and pins a concrete `Arc<dyn Fn>` built once, at whichever resolution ran
    /// last): a rebind that observes a different live `TURN_MEMORY_LOCKS_KEY` re-invokes
    /// `provider.tools()` and its freshly registered `execute` callback picks up that live scope,
    /// not the originally captured one. Only the persisted *metadata* (name, description,
    /// `input_schema`) stays frozen at the first dispatch's values, because
    /// `to_current_dynamic_tool_metadata` never overwrites already-current metadata — so the
    /// schema, unlike `execute`, does stay pinned to the original scope. Both observed behaviors
    /// are asserted below instead of eve's single frozen-scope value for everything.
    #[tokio::test]
    async fn qualifies_provider_tools_prepends_the_slot_description_and_rebinds_latest_code_with_the_captured_scope()
     {
        struct VersionedSaveProvider {
            version: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl MemoryProvider for VersionedSaveProvider {
            fn recall_turn_started(
                &self,
                _context: adam_definitions::memory::MemoryTurnStartedContext,
            ) -> BoxFuture<'_, Result<adam_definitions::memory::MemoryRecallResult, BoxError>>
            {
                Box::pin(async { Ok(None) })
            }
            fn tools(
                &self,
                context: MemoryToolsContext,
            ) -> BoxFuture<'_, Result<Option<adam_definitions::memory::MemoryToolSet>, BoxError>>
            {
                let version = Arc::clone(&self.version);
                Box::pin(async move {
                    let scope_value = match &context.scope.value {
                        MemoryScopeValue::One(value) => value.clone(),
                        MemoryScopeValue::Many(_) => {
                            unreachable!("test only ever locks a single scope value")
                        }
                    };
                    let execute_scope = scope_value.clone();
                    let execute: adam_definitions::tool::ToolExecuteFn =
                        Arc::new(move |_input, _ctx| {
                            let output = format!(
                                "{}:{execute_scope}",
                                version.load(std::sync::atomic::Ordering::SeqCst)
                            );
                            Box::pin(
                                async move { Ok(ToolOutcome::Value(JsonValue::String(output))) },
                            )
                        });
                    let input_schema = serde_json::from_value(serde_json::json!({
                        "type": "object",
                        "properties": { "scope": { "const": scope_value } },
                        "required": ["scope"],
                    }))
                    .unwrap();

                    let mut set = adam_definitions::memory::MemoryToolSet::new();
                    set.insert(
                        "save".to_string(),
                        MemoryToolDefinition {
                            approval: Some(adam_definitions::approval::Approval::always()),
                            description: "Save a field.".to_string(),
                            execute,
                            input_schema,
                            output_schema: None,
                            to_model_output: None,
                        },
                    );
                    Ok(Some(set))
                })
            }
            fn has_tools(&self) -> bool {
                true
            }
        }

        let deployed_version = Arc::new(std::sync::atomic::AtomicUsize::new(1));
        let memory = ResolvedMemoryDefinition {
            definition: Arc::new(MemoryDefinition {
                description: Some("Manage the profile.".to_string()),
                namespace: None,
                provider: Arc::new(VersionedSaveProvider {
                    version: Arc::clone(&deployed_version),
                }),
                scope: MemoryScopeDefinition::Static("unused".to_string()),
                visibility: None,
            }),
            description: None,
            slot: "profile".to_string(),
            visibility: adam_definitions::memory::MemoryVisibility::Scope,
            source: ModuleSourceRef::new("app:memory/profile.rs", "memory/profile.rs"),
        };
        let ctx = ctx_with_session();
        {
            let mut guard = ctx.lock();
            let mut locks = indexmap::IndexMap::new();
            locks.insert(memory.slot.clone(), locked_slot(&memory.slot, "user_1"));
            guard.set(&TURN_MEMORY_LOCKS_KEY, locks);
        }
        let resolver = create_memory_tool_dynamic_resolver(&memory);

        adam_context::scoped(
            ctx.clone(),
            crate::lifecycles::evaluate_dynamic_tools(
                crate::lifecycles::EvaluateDynamicToolsInput {
                    ctx: &ctx,
                    resolvers: std::slice::from_ref(&resolver),
                    step: &crate::lifecycles::test_support::step_started_data("turn_0", 0),
                    messages: &[],
                    channel_kind: None,
                },
            ),
        )
        .await
        .unwrap();

        let first = adam_harness::dynamic_tools::build_dynamic_tools(&*ctx.lock()).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].name, "profile__save");
        assert_eq!(first[0].description, "Manage the profile.\n\nSave a field.");

        // Simulate a cold start losing the process-wide callback registry, a code deploy bumping
        // the "live" version, and a fresh turn's memory locks resolving to a different scope.
        adam_context::durable_callbacks::clear_durable_dynamic_callbacks(
            &adam_context::ContextReaderExt::get(&*ctx.lock(), &adam_context::keys::SESSION_ID_KEY)
                .cloned()
                .unwrap(),
            None,
        );
        deployed_version.store(2, std::sync::atomic::Ordering::SeqCst);
        {
            let mut guard = ctx.lock();
            let mut locks = indexmap::IndexMap::new();
            locks.insert(memory.slot.clone(), locked_slot(&memory.slot, "user_2"));
            guard.set(&TURN_MEMORY_LOCKS_KEY, locks);
        }

        crate::lifecycles::restore_dynamic_tools(crate::lifecycles::RestoreDynamicToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
        })
        .await
        .unwrap();

        let replayed = adam_harness::dynamic_tools::build_dynamic_tools(&*ctx.lock()).unwrap();
        assert_eq!(replayed.len(), 1);
        let tool = &replayed[0];

        let approval = tool.approval.as_ref().expect("replayed approval");
        let session = adam_context::build_callback_context_from(&*ctx.lock()).unwrap();
        let status = approval.request_policy()(adam_definitions::approval::ApprovalContext {
            evaluation: None,
            session: Arc::new(session),
            abort: Default::default(),
            approved_tools: Default::default(),
            call_id: "call_1".into(),
            tool_input: None,
            tool_name: tool.name.clone(),
        })
        .await
        .unwrap();
        assert_eq!(
            status,
            adam_definitions::approval::ApprovalStatus::UserApproval
        );

        let execute = tool.execute.clone().expect("replayed execute");
        let output = adam_context::scoped(
            ctx.clone(),
            execute(
                serde_json::json!({}),
                adam_harness::execute_tool::ToolExecuteOptions {
                    completion_lease: None,
                    tool_call_id: "call_1".into(),
                    abort: Default::default(),
                    messages: Vec::new(),
                },
            ),
        )
        .await
        .unwrap();
        // The registered `execute` callback was rebuilt during rebind (adam has no durable
        // closure-JSON replay), so it reflects both the latest code (version 2) and the *live*
        // opening scope retained by its memo, even when the live parent lock changed.
        let ToolOutcome::Value(output) = output else {
            panic!("expected a plain value outcome");
        };
        assert_eq!(output, JsonValue::String("2:user_1".to_string()));

        // The persisted metadata (and so `input_schema`) is untouched by rebind
        // (`to_current_dynamic_tool_metadata` returns already-current metadata as-is), so it stays
        // pinned to the scope captured at the *first* dispatch.
        assert!(
            adam_harness::execute_tool::validate_tool_input_schema(
                &tool.name,
                &tool.input_schema,
                &serde_json::json!({ "scope": "user_1" }),
            )
            .is_none()
        );
        assert!(
            adam_harness::execute_tool::validate_tool_input_schema(
                &tool.name,
                &tool.input_schema,
                &serde_json::json!({ "scope": "user_2" }),
            )
            .is_some()
        );
    }
}
