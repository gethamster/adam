//! Ports of eve's `test/runtime-schedule-registration.test.ts` ("schedule registration") and
//! `test/runtime-schedule-resolution.test.ts` ("resolveSchedules").

mod common;

use std::sync::Arc;

use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::schedule::ScheduleDefinition;
use adam_runtime::schedules::{
    ScheduleRegistration, create_schedule_registrations, resolve_schedules,
};
use adam_runtime::types::ResolvedScheduleDefinition;

fn schedule(
    name: &str,
    cron: &str,
    logical_path: &str,
    markdown: Option<&str>,
) -> ResolvedScheduleDefinition {
    ResolvedScheduleDefinition {
        cron: cron.into(),
        name: name.into(),
        markdown: markdown.map(str::to_string),
        has_run: markdown.is_none(),
        is_module: markdown.is_none(),
        logical_path: logical_path.into(),
        source_id: logical_path.into(),
    }
}

// --- test/runtime-schedule-registration.test.ts -----------------------------------------------

#[test]
fn creates_stable_nitro_registration_inputs_from_resolved_schedules() {
    let registrations = create_schedule_registrations(&[
        schedule(
            "daily-digest",
            "0 8 * * *",
            "schedules/daily-digest.mjs",
            None,
        ),
        schedule(
            "cleanup",
            "0 0 * * 0",
            "schedules/cleanup.md",
            Some("Clean stale data."),
        ),
    ])
    .unwrap();
    assert_eq!(
        registrations,
        vec![
            ScheduleRegistration {
                cron: "0 0 * * 0".into(),
                description: "Run eve schedule \"cleanup\" from \"schedules/cleanup.md\".".into(),
                logical_path: "schedules/cleanup.md".into(),
                schedule_id: "cleanup".into(),
                source_id: "schedules/cleanup.md".into(),
                task_name: "eve.schedule.c2NoZWR1bGVzL2NsZWFudXAubWQ".into(),
            },
            ScheduleRegistration {
                cron: "0 8 * * *".into(),
                description:
                    "Run eve schedule \"daily-digest\" from \"schedules/daily-digest.mjs\".".into(),
                logical_path: "schedules/daily-digest.mjs".into(),
                schedule_id: "daily-digest".into(),
                source_id: "schedules/daily-digest.mjs".into(),
                task_name: "eve.schedule.c2NoZWR1bGVzL2RhaWx5LWRpZ2VzdC5tanM".into(),
            },
        ]
    );
}

#[test]
fn rejects_duplicate_authored_schedule_ids() {
    let error = create_schedule_registrations(&[
        schedule(
            "daily-digest",
            "0 8 * * *",
            "schedules/daily-digest.mjs",
            None,
        ),
        schedule(
            "daily-digest",
            "0 12 * * *",
            "schedules/noon-digest.mjs",
            None,
        ),
    ])
    .unwrap_err();
    assert_eq!(error.schedule_id.as_deref(), Some("daily-digest"));
    assert!(
        error
            .message
            .contains("Duplicate authored schedule id \"daily-digest\""),
        "{}",
        error.message
    );
}

// --- test/runtime-schedule-resolution.test.ts -------------------------------------------------

#[test]
fn hydrates_effective_compiled_schedules_into_runtime_owned_models() {
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.modules = vec![
        ProgrammaticAgentModule::default_export("schedules/daily-digest.ts", || {
            Ok(Export::Schedule(Arc::new(ScheduleDefinition::run(
                "0 8 * * *",
                Arc::new(|_args| Box::pin(async { Ok(()) })),
            ))))
        }),
        ProgrammaticAgentModule::default_export("schedules/cleanup.ts", || {
            Ok(Export::Schedule(Arc::new(ScheduleDefinition::markdown(
                "0 0 * * 0",
                "Clean stale data.",
            ))))
        }),
    ];
    let compiled = compile_from_memory(
        &common::framework_registry(),
        &BuiltInModelCatalog::new(),
        input,
    )
    .unwrap();

    let schedules = resolve_schedules(&compiled.manifest);
    let summary: Vec<(&str, &str, bool, Option<&str>)> = schedules
        .iter()
        .map(|schedule| {
            (
                schedule.name.as_str(),
                schedule.cron.as_str(),
                schedule.has_run,
                schedule.markdown.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            ("daily-digest", "0 8 * * *", true, None),
            ("cleanup", "0 0 * * 0", false, Some("Clean stale data.")),
        ]
    );
}
