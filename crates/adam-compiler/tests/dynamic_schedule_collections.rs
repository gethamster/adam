//! Source-bound collection compilation; provider methods must never run during compilation.

mod common;

use std::any::Any;
use std::sync::Arc;

use adam_compiler::manifest::{CompiledAgentManifest, ROOT_COMPILED_AGENT_NODE_ID};
use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::namespace::{ModuleNamespace, ModuleValue};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_compiler::testing::{TestEnvironment, object_schema, stub_tool};
use adam_compiler::validate_artifact::{
    validate_compiled_agent_manifest, validate_compiled_module_map,
};
use adam_definitions::schedule::ScheduleDefinition;
use adam_definitions::schedule_collection::{
    DynamicSchedulesDefinition, ScheduleAuthResult, ScheduleToolExposure,
};
use adam_definitions::schedule_provider::{
    ScheduleCreate, ScheduleList, SchedulePage, SchedulePatch, ScheduleProvider,
    ScheduleProviderContext, ScheduleRecord,
};
use adam_definitions::{BoxError, BoxFuture, Export};
use common::{agent, compile, manifest, module, registry};
use indexmap::IndexMap;
use serde_json::json;

struct CompileOnlyProvider;

impl ScheduleProvider for CompileOnlyProvider {
    fn kind(&self) -> &str {
        "compile-test"
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn create(
        &self,
        _: ScheduleProviderContext,
        _: ScheduleCreate,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        panic!("compilation cannot create schedules")
    }
    fn list(
        &self,
        _: ScheduleProviderContext,
        _: ScheduleList,
    ) -> BoxFuture<'_, Result<SchedulePage, BoxError>> {
        panic!("compilation cannot list schedules")
    }
    fn get(
        &self,
        _: ScheduleProviderContext,
        _: String,
    ) -> BoxFuture<'_, Result<Option<ScheduleRecord>, BoxError>> {
        panic!("compilation cannot read schedules")
    }
    fn update(
        &self,
        _: ScheduleProviderContext,
        _: String,
        _: SchedulePatch,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        panic!("compilation cannot update schedules")
    }
    fn enable(
        &self,
        _: ScheduleProviderContext,
        _: String,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        panic!("compilation cannot enable schedules")
    }
    fn disable(
        &self,
        _: ScheduleProviderContext,
        _: String,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        panic!("compilation cannot disable schedules")
    }
    fn invoke(&self, _: ScheduleProviderContext, _: String) -> BoxFuture<'_, Result<(), BoxError>> {
        panic!("compilation cannot invoke schedules")
    }
    fn delete(
        &self,
        _: ScheduleProviderContext,
        _: String,
    ) -> BoxFuture<'_, Result<bool, BoxError>> {
        panic!("compilation cannot delete schedules")
    }
}

fn collection(id: Option<&str>, tool: ScheduleToolExposure) -> Export {
    let mut definition = DynamicSchedulesDefinition::new(
        object_schema(),
        Arc::new(CompileOnlyProvider),
        Arc::new(|_| Box::pin(async { Ok(ScheduleAuthResult::Denied) })),
        Arc::new(|_| Box::pin(async { Ok(()) })),
    );
    definition.id = id.map(str::to_owned);
    definition.description = Some("Creator-owned reminders.".into());
    definition.tool = tool;
    Export::DynamicSchedules(Arc::new(definition))
}

#[test]
fn direct_and_disabled_collections_are_separate_runtime_bound_descriptors() {
    let test = TestEnvironment::eve();
    let named = collection(Some("named/inbox"), ScheduleToolExposure::Disabled);
    let named = ProgrammaticAgentModule::new(
        "schedules/hidden.ts",
        Arc::new(move |_| {
            Ok(ModuleNamespace::new(IndexMap::from([(
                "hidden".into(),
                ModuleValue::value(named.clone()),
            )])))
        }),
    )
    .with_export_name("hidden");
    let source_registry = registry(vec![
        module("agent.ts", agent("openai/gpt-5.4")),
        module(
            "schedules/reminders.ts",
            collection(None, ScheduleToolExposure::Direct),
        ),
        named,
        module(
            "schedules/static.ts",
            Export::Schedule(Arc::new(ScheduleDefinition::markdown(
                "0 9 * * *",
                "Static task.",
            ))),
        ),
    ]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert_eq!(compiled.schedules.len(), 1);
    assert_eq!(compiled.schedules[0].name, "static");
    assert_eq!(compiled.schedule_collections.len(), 2);
    let direct = compiled
        .schedule_collections
        .iter()
        .find(|entry| entry.name == "reminders")
        .unwrap();
    let disabled = compiled
        .schedule_collections
        .iter()
        .find(|entry| entry.name == "named/inbox")
        .unwrap();
    assert_eq!(
        direct.description.as_deref(),
        Some("Creator-owned reminders.")
    );
    assert_eq!(direct.input_schema, object_schema());
    assert_eq!(direct.provider_kind, "compile-test");
    assert_eq!(direct.logical_path, "schedules/reminders.ts");
    assert_eq!(direct.export_name, None);
    assert_eq!(disabled.export_name.as_deref(), Some("hidden"));
    assert!(disabled.generated_tool_names().is_empty());
    assert_eq!(
        direct.generated_tool_names(),
        [
            "create", "get", "list", "update", "enable", "disable", "invoke", "delete"
        ]
        .map(|operation| format!("schedule__reminders__{operation}"))
    );
    for entry in &compiled.schedule_collections {
        let binding = &compiled.bindings[&entry.source_id];
        assert_eq!(binding.logical_path, entry.logical_path);
        assert!(binding.usage.compile && binding.usage.runtime_entry);
    }
    let map = create_programmatic_compiled_module_map(
        &compiled,
        &[&test.framework, &source_registry],
        &test.loader,
    )
    .unwrap();
    validate_compiled_module_map(&compiled, &map).unwrap();
    let mut missing_source = map.clone();
    missing_source
        .nodes
        .get_mut(ROOT_COMPILED_AGENT_NODE_ID)
        .unwrap()
        .modules
        .shift_remove(&disabled.source_id);
    assert!(validate_compiled_module_map(&compiled, &missing_source).is_err());
    let mut wrong_export = compiled.clone();
    wrong_export
        .schedule_collections
        .iter_mut()
        .find(|entry| entry.name == disabled.name)
        .unwrap()
        .export_name = Some("default".into());
    assert!(validate_compiled_module_map(&wrong_export, &map).is_err());
    let mut foreign_source = compiled.clone();
    foreign_source.schedule_collections[0].source_id = "unbound-source".into();
    assert!(validate_compiled_agent_manifest(&foreign_source).is_err());
    let mut wrong_path = compiled.clone();
    wrong_path.schedule_collections[0].logical_path = "schedules/someone-else.ts".into();
    assert!(validate_compiled_agent_manifest(&wrong_path).is_err());
    let mut compile_only = compiled.clone();
    let source = compile_only.schedule_collections[0].source_id.clone();
    compile_only
        .bindings
        .get_mut(&source)
        .unwrap()
        .usage
        .runtime_entry = false;
    assert!(validate_compiled_agent_manifest(&compile_only).is_err());
    let roundtrip: CompiledAgentManifest =
        serde_json::from_value(serde_json::to_value(&compiled).unwrap()).unwrap();
    assert_eq!(roundtrip, compiled);
}

#[test]
fn unsupported_exposure_invalid_ids_and_duplicate_or_generated_names_fail_compilation() {
    let test = TestEnvironment::eve();
    for (modules, reason) in [
        (
            vec![module(
                "schedules/deferred.ts",
                collection(None, ScheduleToolExposure::Deferred),
            )],
            "Deferred",
        ),
        (
            vec![module(
                "schedules/bad.id.ts",
                collection(None, ScheduleToolExposure::Direct),
            )],
            "invalid",
        ),
        (
            vec![
                module(
                    "schedules/one.ts",
                    collection(Some("duplicate"), ScheduleToolExposure::Direct),
                ),
                module(
                    "schedules/two.ts",
                    collection(Some("duplicate"), ScheduleToolExposure::Disabled),
                ),
            ],
            "duplicate",
        ),
        (
            vec![
                module(
                    "schedules/one.ts",
                    collection(Some("a/b"), ScheduleToolExposure::Direct),
                ),
                module(
                    "schedules/two.ts",
                    collection(Some("a-b"), ScheduleToolExposure::Direct),
                ),
            ],
            "schedule__a-b__create",
        ),
        (
            vec![
                module(
                    "schedules/reminders.ts",
                    collection(None, ScheduleToolExposure::Direct),
                ),
                module(
                    "tools/schedule__reminders__delete.ts",
                    Export::Tool(stub_tool("Cannot hide a generated tool.")),
                ),
            ],
            "schedule__reminders__delete",
        ),
    ] {
        let source_registry = registry(modules);
        let error = compile(&test, vec![&source_registry], &manifest()).unwrap_err();
        assert!(
            error.message().contains(reason),
            "expected {reason:?}, got {error}"
        );
    }
}

#[test]
fn generated_names_collide_with_actual_local_and_remote_subagent_public_names() {
    use adam_definitions::agent::AgentDefinition;
    use adam_definitions::subagent::{
        RemoteAgentInput, RemoteAgentUrl, SubagentExport, define_remote_agent,
    };
    use adam_discover::manifest::{
        CreateAgentSourceManifestInput, CreateLocalSubagentSourceRefInput,
        create_agent_source_manifest, create_local_subagent_source_ref, create_module_source_ref,
    };
    for remote in [false, true] {
        let mut test = TestEnvironment::eve();
        let name = "schedule__reminders__invoke";
        let root = format!("/virtual/source-test/agent/subagents/{name}");
        let mut child = create_agent_source_manifest(CreateAgentSourceManifestInput {
            agent_id: Some(name.into()),
            agent_root: root.clone(),
            app_root: "/virtual/source-test".into(),
            ..Default::default()
        });
        child.config_module = Some(create_module_source_ref("agent.ts"));
        let export = if remote {
            Export::Subagent(SubagentExport::Remote(Arc::new(define_remote_agent(
                RemoteAgentInput {
                    description: "Remote reminder owner.".into(),
                    url: Some(RemoteAgentUrl::Static("https://example.invalid".into())),
                    ..Default::default()
                },
            ))))
        } else {
            let mut definition = AgentDefinition::new("openai/gpt-5.4");
            definition.description = Some("Local reminder owner.".into());
            Export::Agent(Arc::new(definition))
        };
        test.loader.insert(
            format!("{root}/agent.ts"),
            ModuleNamespace::default_export(export),
        );
        let mut discovered = manifest();
        discovered.subagents.push(create_local_subagent_source_ref(
            CreateLocalSubagentSourceRefInput {
                entry_path: root.clone(),
                logical_path: format!("subagents/{name}"),
                manifest: child,
                root_path: root,
                source_id: None,
                subagent_id: name.into(),
            },
        ));
        let source_registry = registry(vec![module(
            "schedules/reminders.ts",
            collection(None, ScheduleToolExposure::Direct),
        )]);
        let error = compile(&test, vec![&source_registry], &discovered).unwrap_err();
        assert!(error.message().contains(name), "remote={remote}: {error}");
    }
}

#[test]
fn empty_collections_preserve_static_artifact_bytes_and_old_read_defaults() {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![module(
        "schedules/static.ts",
        Export::Schedule(Arc::new(ScheduleDefinition::markdown(
            "0 9 * * *",
            "Only a cron task.",
        ))),
    )]);
    let compiled = compile(&test, vec![&source_registry], &manifest()).unwrap();
    assert!(compiled.schedule_collections.is_empty());
    let old_bytes = serde_json::to_vec(&compiled).unwrap();
    let old_json: serde_json::Value = serde_json::from_slice(&old_bytes).unwrap();
    assert!(old_json.get("scheduleCollections").is_none());
    let decoded: CompiledAgentManifest = serde_json::from_slice(&old_bytes).unwrap();
    assert!(decoded.schedule_collections.is_empty());
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), old_bytes);
    let mut explicit_empty = old_json;
    explicit_empty
        .as_object_mut()
        .unwrap()
        .insert("scheduleCollections".into(), json!([]));
    let normalized: CompiledAgentManifest = serde_json::from_value(explicit_empty).unwrap();
    assert_eq!(serde_json::to_vec(&normalized).unwrap(), old_bytes);
}
