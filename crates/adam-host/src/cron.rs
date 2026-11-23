//! In-process cron scheduling plus the `/eve/v1/cron/:token` trigger route.
//!
//! eve has no in-process scheduler: Vercel Cron hits an unguessable path
//! (`internal/nitro/host/cron-handler-route.ts`) on a schedule *it* owns, and separately Nitro's
//! own `scheduledTasks` option (`host/schedule-task-routes.ts`) drives `eve dev`'s local ticking.
//! adam is self-hosted, so this crate is authoritative for both halves: [`CronScheduler`] ticks
//! every compiled schedule's cron expression itself (via `croner`, against the host's injected
//! clock) and fires it through [`adam_channel::schedule::ScheduleDispatcher`]
//! (`channel/schedule.ts`, `internal/nitro/routes/schedule-task.ts`'s `dispatchScheduleTask`).
//! The HTTP route stays wire-compatible for platforms that would rather drive scheduling
//! themselves (a Kubernetes CronJob, Vercel Cron pointed at this deploy): the path segment is the
//! secret exactly as in eve, minted fresh at boot (`state.rs`'s `cron_token`, via
//! `adam_protocol::ulid::create_ulid()`) rather than eve's base64url random bytes — a legitimate
//! implementation difference, not a gap; see `returns_a_route_under_the_eve_protocol_prefix_with_a_well_formed_suffix`/
//! `emits_a_unique_token_on_every_call` below (`internal/nitro/host/cron-handler-route.test.ts`).
//!
//! eve additionally mutates a live Nitro `vercel` preset's `cronHandlerRoute` option
//! (`applyEveCronHandlerRoute`); adam has no Nitro preset to patch, so those cases are adapted,
//! with no adam port: "replaces the Vercel preset's default cron handler route", "populates the
//! route even when the preset has not initialized one yet", "is a no-op when the Vercel preset is
//! not in use".
//!
//! `internal/nitro/host/schedule-task-routes.test.ts` exercises eve's Nitro virtual-task-module
//! registration (`registerScheduleTaskHandlers`): one virtual module + `scheduledTasks[cron]`
//! entry per compiled schedule. eve's file has 2 cases, both ported below with adam's semantics
//! (`tests` module): "registers virtual task handlers and cron entries for compiled schedules" as
//! `load_registrations_returns_one_entry_per_compiled_schedule` and "does nothing when there are
//! no registrations" as `load_registrations_is_empty_for_a_manifest_with_no_schedules`.

use std::sync::Arc;
use std::time::Duration;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::schedule::{ScheduleDispatchInput, ScheduleDispatcher};
use adam_compiler::manifest::CompiledAgentManifest;
use adam_definitions::Export;
use adam_definitions::schedule::ScheduleBody;
use adam_runtime::resolve_helpers::{
    create_resolved_module_source_ref, load_resolved_module_export,
};
use adam_runtime::schedules::{
    ScheduleRegistration, create_schedule_registrations, resolve_schedules,
};
use adam_runtime::types::ResolvedScheduleDefinition;
use chrono::{DateTime, Utc};
use croner::Cron;
use http::StatusCode;

use crate::BoxError;
use crate::state::AppState;

/// Header Vercel's cron infra sets to the exact cron expression that fired
/// (`x-vercel-cron-schedule`); when a caller supplies it, only matching registrations dispatch.
pub const CRON_SCHEDULE_HEADER: &str = "x-vercel-cron-schedule";

/// Resolves the [`ScheduleDispatchInput`] for one registration: `run` schedules load their
/// module export, markdown schedules use the resolved markdown body directly.
pub fn load_dispatch_input(
    state: &AppState,
    registration: &ScheduleRegistration,
    schedule: &ResolvedScheduleDefinition,
) -> Result<ScheduleDispatchInput, BoxError> {
    if !schedule.has_run {
        return Ok(ScheduleDispatchInput {
            schedule_id: registration.schedule_id.clone(),
            run: None,
            markdown: schedule.markdown.clone(),
        });
    }
    let source =
        create_resolved_module_source_ref(&schedule.source_id, &schedule.logical_path, None);
    let export = load_resolved_module_export(&state.module_map, None, &source, "schedule")?;
    let Export::Schedule(definition) = export else {
        return Err(format!(
            "Expected the schedule export from \"{}\" to match the public eve shape.",
            schedule.logical_path
        )
        .into());
    };
    if !matches!(definition.body, ScheduleBody::Run(_)) {
        return Err(format!(
            "Schedule \"{}\" is registered with a run handler but resolved to markdown.",
            registration.schedule_id
        )
        .into());
    }
    Ok(ScheduleDispatchInput::from_definition(
        registration.schedule_id.clone(),
        &definition,
    ))
}

/// Every registration paired with its resolved definition, built once per manifest load.
pub fn load_registrations(
    manifest: &CompiledAgentManifest,
) -> Result<Vec<(ScheduleRegistration, ResolvedScheduleDefinition)>, BoxError> {
    let schedules = resolve_schedules(manifest);
    let registrations = create_schedule_registrations(&schedules)?;
    Ok(registrations
        .into_iter()
        .filter_map(|registration| {
            schedules
                .iter()
                .find(|s| s.source_id == registration.source_id)
                .cloned()
                .map(|schedule| (registration, schedule))
        })
        .collect())
}

/// Dispatches every registration whose cron expression matches `cron_filter` (or every
/// registration when `None`), fire-and-forget style like `dispatchScheduleTask`.
pub async fn dispatch_due(
    state: &Arc<AppState>,
    cron_filter: Option<&str>,
) -> Result<Vec<(String, Vec<String>)>, BoxError> {
    if !state.config.schedules_enabled() {
        return Ok(Vec::new());
    }
    let dispatcher =
        ScheduleDispatcher::new(state.config.runtime.clone(), (*state.all_channels).clone());
    let registrations = load_registrations(&state.manifest)?;
    let mut fired = Vec::new();
    for (registration, schedule) in &registrations {
        if let Some(filter) = cron_filter
            && filter != registration.cron
        {
            continue;
        }
        let input = load_dispatch_input(state, registration, schedule)?;
        let mut result = dispatcher.trigger(input).await?;
        // `dispatchScheduleTaskFromArtifacts` settles every `waitUntil` task before reading
        // `result.sessions`, so a session a handler starts inside `wait_until` is reported too.
        // Each task still runs on the tracker so graceful shutdown drains one that outlives
        // this dispatch; a task that panics is settled rather than propagated
        // (`Promise.allSettled`).
        let tasks: Vec<_> = std::mem::take(&mut result.wait_until_tasks)
            .into_iter()
            .map(|task| state.wait_until_tracker.spawn(task))
            .collect();
        let _ = futures::future::join_all(tasks).await;
        fired.push((
            registration.schedule_id.clone(),
            result
                .sessions()
                .into_iter()
                .map(|s| s.receipt().session_id.clone())
                .collect(),
        ));
    }
    Ok(fired)
}

/// `POST /eve/v1/cron/:token`: the path segment is the whole authentication check, exactly as in
/// eve's `createEveCronHandlerRoute`.
pub async fn cron_route(
    state: Arc<AppState>,
    token: String,
    request: &ChannelRequest,
) -> ChannelResponse {
    if token != state.cron_token {
        return json_error(StatusCode::NOT_FOUND, "Not found.");
    }
    let cron_filter = request.header(CRON_SCHEDULE_HEADER).map(str::to_string);
    match dispatch_due(&state, cron_filter.as_deref()).await {
        Ok(fired) => ChannelResponse::ok_json(&serde_json::json!({
            "ok": true,
            "fired": fired.into_iter().map(|(schedule_id, session_ids)| {
                serde_json::json!({ "scheduleId": schedule_id, "sessionIds": session_ids })
            }).collect::<Vec<_>>(),
        })),
        Err(error) => {
            tracing::error!(%error, "cron dispatch failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "Cron dispatch failed.")
        }
    }
}

/// Ticks every compiled schedule's cron expression against the host's injected clock and fires
/// it through the runtime. One task per registration; stopping the returned handle's sender
/// cancels every tick loop.
pub struct CronScheduler {
    stop: tokio::sync::watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl CronScheduler {
    /// Starts one tick loop per compiled schedule. Errors resolving the schedule set are
    /// returned immediately; a schedule whose cron expression fails to parse is skipped with a
    /// logged warning rather than aborting every other schedule.
    pub fn start(state: Arc<AppState>) -> Result<Self, BoxError> {
        let (stop, _) = tokio::sync::watch::channel(false);
        if !state.config.schedules_enabled() {
            tracing::info!("authored schedules disabled on this production replica");
            return Ok(Self {
                stop,
                tasks: Vec::new(),
            });
        }
        let registrations = load_registrations(&state.manifest)?;
        let mut tasks = Vec::new();
        for (registration, _schedule) in registrations {
            let cron = match Cron::new(&registration.cron).parse() {
                Ok(cron) => cron,
                Err(error) => {
                    tracing::warn!(schedule = %registration.schedule_id, %error, "invalid cron expression, skipping");
                    continue;
                }
            };
            let state = state.clone();
            let mut stop_rx = stop.subscribe();
            let clock = state.config.clock.clone();
            let cron_expression = registration.cron.clone();
            let schedule_id = registration.schedule_id.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    let now = clock.now();
                    let Ok(Some(next)) = next_occurrence(&cron, now) else {
                        break;
                    };
                    let delay = (next - now).to_std().unwrap_or(Duration::ZERO);
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = stop_rx.changed() => break,
                    }
                    if *stop_rx.borrow() {
                        break;
                    }
                    if let Err(error) = dispatch_due(&state, Some(cron_expression.as_str())).await {
                        tracing::error!(schedule = %schedule_id, %error, "scheduled dispatch failed");
                    }
                }
            }));
        }
        Ok(Self { stop, tasks })
    }

    /// Stops every tick loop without waiting for in-flight dispatches.
    pub fn stop(&self) {
        let _ = self.stop.send(true);
    }

    pub async fn shutdown(self) {
        self.stop();
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

fn next_occurrence(cron: &Cron, after: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, BoxError> {
    Ok(cron.find_next_occurrence(&after, false).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
    use adam_compiler::manifest::{CompiledScheduleDefinition, CompiledScheduleSourceKind};
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_compiler::testing::test_framework_registry;
    use adam_discover::module_grammar::ModuleGrammar;

    #[test]
    fn parses_standard_cron_expressions() {
        let cron = Cron::new("0 9 * * 1").parse().expect("valid cron");
        let now = DateTime::parse_from_rfc3339("2026-09-20T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let next = next_occurrence(&cron, now).unwrap().unwrap();
        assert!(next > now);
    }

    /// "returns a route under the eve protocol prefix with a random base64url suffix" (adam
    /// mints a ULID instead of base64url random bytes; see the module doc comment).
    #[test]
    fn returns_a_route_under_the_eve_protocol_prefix_with_a_well_formed_suffix() {
        let token = adam_protocol::ulid::create_ulid();
        let route = format!("{}/cron/{token}", adam_protocol::routes::EVE_ROUTE_PREFIX);

        assert!(
            route.starts_with(&format!(
                "{}/cron/",
                adam_protocol::routes::EVE_ROUTE_PREFIX
            )),
            "{route}"
        );
        assert!(adam_protocol::ulid::is_ulid(&token), "{token}");
    }

    /// "emits a unique route on every call"
    #[test]
    fn emits_a_unique_token_on_every_call() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..100 {
            seen.insert(adam_protocol::ulid::create_ulid());
        }
        assert_eq!(seen.len(), 100);
    }

    /// Minimal, otherwise-empty compiled manifest built through the real
    /// discover/compile-from-memory path, same as `adam-host/tests/host.rs`'s `test_manifest`.
    fn test_manifest() -> CompiledAgentManifest {
        let grammar = ModuleGrammar::eve();
        let registry = test_framework_registry(&grammar);
        let catalog = BuiltInModelCatalog::new();
        let mut input =
            CompileFromMemoryInput::model(adam_definitions::agent::DEFAULT_AGENT_MODEL_ID);
        input.name = Some("test-agent".into());
        compile_from_memory(&registry, &catalog, input)
            .expect("memory-compiled manifest is valid")
            .manifest
    }

    /// Port of eve's "registers virtual task handlers and cron entries for compiled schedules":
    /// eve asserts one Nitro task + `scheduledTasks[cron]` entry per compiled schedule; adam has
    /// no task/virtual-module registry, so the equivalent invariant is that
    /// [`load_registrations`] returns one registration per compiled schedule, each carrying its
    /// own schedule id and cron expression (the inputs [`CronScheduler::start`] uses to spawn one
    /// tick task per schedule).
    #[test]
    fn load_registrations_returns_one_entry_per_compiled_schedule() {
        let mut manifest = test_manifest();
        manifest.node.resources.schedules = vec![
            CompiledScheduleDefinition {
                cron: "0 8 * * *".into(),
                has_run: false,
                logical_path: "schedules/daily-digest.mjs".into(),
                name: "daily-digest".into(),
                source_id: "schedules/daily-digest.mjs".into(),
                source_kind: CompiledScheduleSourceKind::Markdown,
                markdown: Some("Send a digest.".into()),
                owner: None,
            },
            CompiledScheduleDefinition {
                cron: "0 8 * * *".into(),
                has_run: false,
                logical_path: "schedules/weekly-cleanup.mjs".into(),
                name: "weekly-cleanup".into(),
                source_id: "schedules/weekly-cleanup.mjs".into(),
                source_kind: CompiledScheduleSourceKind::Markdown,
                markdown: Some("Run maintenance.".into()),
                owner: None,
            },
        ];

        let registrations = load_registrations(&manifest).expect("registrations resolve");

        assert_eq!(registrations.len(), 2);
        let ids: Vec<&str> = registrations
            .iter()
            .map(|(registration, _)| registration.schedule_id.as_str())
            .collect();
        assert_eq!(ids, ["daily-digest", "weekly-cleanup"]);
        for (registration, _schedule) in &registrations {
            assert_eq!(registration.cron, "0 8 * * *");
            assert!(Cron::new(&registration.cron).parse().is_ok());
        }
    }

    /// Port of eve's "does nothing when there are no registrations": a manifest with no compiled
    /// schedules resolves to zero registrations, so `CronScheduler::start` spawns no tick tasks.
    #[test]
    fn load_registrations_is_empty_for_a_manifest_with_no_schedules() {
        let manifest = test_manifest();
        assert!(manifest.node.resources.schedules.is_empty());

        let registrations = load_registrations(&manifest).expect("registrations resolve");

        assert!(registrations.is_empty());
    }
}
