//! Port of eve's `test/scenarios/schedule-trigger.scenario.test.ts` ("schedule trigger end-to-end
//! (channel-less schedules)"): compile → resolve → dispatch → rehydrate for schedules without a
//! channel, through disk-compiled artifacts ([`common::disk_app`]).
//!
//! eve's capturing runtime is `adam_channel::testing::RecordingRuntime`, which records every
//! started run. eve's `simulateStepBoundary` round-trips the dispatched adapter through the
//! `ChannelKey` codec with the bundle in context; here the real durable-context serialization
//! (`serialize_context` / `deserialize_context`) carries the bundle and the adapter across the
//! boundary.

mod common;

use std::sync::Arc;

use adam_channel::schedule::{
    SCHEDULE_ADAPTER_KIND, ScheduleDispatchInput, ScheduleDispatcher, expect_schedule_run,
};
use adam_channel::testing::RecordingRuntime;
use adam_context::{ContextContainer, deserialize_context, serialize_context};
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::schedule::ScheduleDefinition;
use adam_protocol::UserContent;
use adam_runtime::compiled_agent_cache::{
    CompiledRuntimeAgentBundle, get_compiled_runtime_agent_bundle,
};
use adam_runtime::resolve_helpers::load_resolved_module_export;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_runtime::runtime_session::{get_active_runtime_session, with_runtime_session};
use adam_runtime::schedules::{
    create_schedule_registrations, load_resolved_compiled_schedule_by_task_name,
    load_resolved_compiled_schedules,
};
use adam_runtime::types::ResolvedScheduleDefinition;
use common::disk_app::App;

const PACKAGE_NAME: &str = "schedule-trigger-test-agent";

fn app() -> App {
    App::new(PACKAGE_NAME)
        .module(
            "agent.mjs",
            Export::Agent(Arc::new(AgentDefinition::new("openai/gpt-5.4"))),
        )
        .file("instructions.md", "You are a precise assistant.\n")
}

/// Loads the compiled schedules and resolves the only one by its registered task name, as the
/// host's cron handler does.
fn only_schedule(app: &App) -> ResolvedScheduleDefinition {
    let session = get_active_runtime_session();
    let schedules = load_resolved_compiled_schedules(&session, &app.source()).unwrap();
    assert_eq!(schedules.len(), 1);
    let registrations = create_schedule_registrations(&schedules).unwrap();
    assert_eq!(registrations.len(), 1);
    load_resolved_compiled_schedule_by_task_name(
        &registrations[0].task_name,
        &session,
        &app.source(),
    )
    .unwrap()
}

async fn bundle(app: &App) -> Arc<CompiledRuntimeAgentBundle> {
    get_compiled_runtime_agent_bundle(&app.source(), None)
        .await
        .unwrap()
}

/// eve's `simulateStepBoundary`: the dispatched adapter crosses a workflow step boundary beside
/// the bundle and must rehydrate from the bundle's adapter registry.
async fn simulate_step_boundary(
    adapter: adam_channel::adapter::ChannelAdapter,
    bundle: Arc<CompiledRuntimeAgentBundle>,
) -> adam_channel::adapter::ChannelAdapter {
    let mut container = ContextContainer::default();
    container.set(&BUNDLE_KEY, bundle);
    container.set(&CHANNEL_KEY, adapter);
    let serialized = serialize_context(&container).unwrap();
    let restored = deserialize_context(serialized)
        .await
        .unwrap_or_else(|error| panic!("rehydration failed: {error}"));
    restored
        .get_cloned(&CHANNEL_KEY)
        .expect("the channel adapter")
}

async fn dispatch_markdown_schedule(app: &App) {
    let schedule = only_schedule(app);
    let bundle = bundle(app).await;
    let runtime = Arc::new(RecordingRuntime::default());
    let dispatcher = ScheduleDispatcher::new(runtime.clone(), bundle.graph.root.channels.clone());
    dispatcher
        .trigger(ScheduleDispatchInput {
            schedule_id: schedule.name.clone(),
            run: None,
            markdown: schedule.markdown.clone(),
        })
        .await
        .unwrap();

    let created = runtime.created.lock().clone();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0].input.message,
        schedule.markdown.as_deref().map(UserContent::text)
    );
    assert_eq!(created[0].adapter.kind, SCHEDULE_ADAPTER_KIND);

    let rehydrated = simulate_step_boundary(created[0].adapter.clone(), bundle).await;
    assert_eq!(rehydrated.kind, SCHEDULE_ADAPTER_KIND);
    assert_eq!(
        serde_json::to_value(rehydrated.serialize()).unwrap(),
        serde_json::json!({ "kind": SCHEDULE_ADAPTER_KIND, "state": {} })
    );
}

#[tokio::test]
async fn rehydrates_a_markdown_schedule_s_adapter_after_a_workflow_step_boundary() {
    // Markdown schedules cannot declare a channel.
    let app = app().file(
        "schedules/cleanup.md",
        "---\ncron: \"0 0 * * 0\"\n---\nClean up stale data.\n",
    );
    app.compile();

    with_runtime_session(app.session(), async {
        let schedule = only_schedule(&app);
        assert_eq!(schedule.name, "cleanup");
        assert!(!schedule.is_module);
        assert!(!schedule.has_run);
        assert_eq!(schedule.markdown.as_deref(), Some("Clean up stale data."));
        dispatch_markdown_schedule(&app).await;
    })
    .await;
}

#[tokio::test]
async fn rehydrates_a_typescript_schedule_s_adapter_when_the_schedule_has_no_channel() {
    let app = app().module(
        "schedules/heartbeat.mjs",
        Export::Schedule(Arc::new(ScheduleDefinition::markdown(
            "*/1 * * * *",
            "Heartbeat — no channel.",
        ))),
    );
    app.compile();

    with_runtime_session(app.session(), async {
        let schedule = only_schedule(&app);
        assert_eq!(schedule.name, "heartbeat");
        assert!(schedule.is_module);
        assert!(!schedule.has_run);
        dispatch_markdown_schedule(&app).await;
    })
    .await;
}

#[tokio::test]
async fn loads_the_default_export_of_a_typescript_schedule_with_a_run_handler() {
    let app = app().module(
        "schedules/daily-digest.mjs",
        Export::Schedule(Arc::new(ScheduleDefinition::run(
            "0 9 * * 1-5",
            Arc::new(|args| {
                Box::pin(async move {
                    args.wait_until(Box::pin(async {}));
                    Ok(())
                })
            }),
        ))),
    );
    app.compile();

    with_runtime_session(app.session(), async {
        let schedule = only_schedule(&app);
        assert_eq!(schedule.name, "daily-digest");
        assert!(schedule.is_module);
        assert!(schedule.has_run);

        let bundle = bundle(&app).await;
        let export = load_resolved_module_export(
            &bundle.module_map,
            None,
            &adam_definitions::source_ref::ModuleSourceRef::new(
                schedule.source_id.clone(),
                schedule.logical_path.clone(),
            ),
            "schedule",
        )
        .unwrap();
        let Export::Schedule(definition) = export else {
            panic!("expected a schedule export");
        };
        let run = expect_schedule_run(&definition, &schedule.logical_path, None).unwrap();

        let runtime = Arc::new(RecordingRuntime::default());
        let dispatcher =
            ScheduleDispatcher::new(runtime.clone(), bundle.graph.root.channels.clone());
        let result = dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: schedule.name.clone(),
                run: Some(run),
                markdown: None,
            })
            .await
            .unwrap();

        // `run` only calls `wait_until`: no `receive(...)`, no sessions.
        assert!(runtime.created.lock().is_empty());
        assert!(result.sessions().is_empty());
        assert_eq!(result.wait_until_tasks.len(), 1);
    })
    .await;
}
