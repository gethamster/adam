//! Schedule registrations and resolution (`runtime/schedules/*`).

pub mod collection_client;
pub mod management_tools;
mod named_scope;
pub mod occurrence;
pub mod payload;
pub mod vercel;
pub mod vercel_queue;

use adam_compiler::manifest::{CompiledAgentManifest, CompiledScheduleSourceKind};
use base64::Engine;

use crate::artifacts_source::RuntimeCompiledArtifactsSource;
use crate::loaders::load_compiled_manifest;
use crate::runtime_session::RuntimeSession;
use crate::types::ResolvedScheduleDefinition;

/// Stable task-name prefix for framework-owned authored schedules.
pub const EVE_SCHEDULE_TASK_NAME_PREFIX: &str = "eve.schedule.";

/// One compiled schedule registration consumed by the host's cron wiring.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduleRegistration {
    pub cron: String,
    pub description: String,
    pub logical_path: String,
    pub schedule_id: String,
    pub source_id: String,
    pub task_name: String,
}

/// Error raised when authored schedules cannot be converted into stable registrations.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("{message}")]
pub struct ScheduleRegistrationError {
    pub message: String,
    pub schedule_id: Option<String>,
    pub source_id: Option<String>,
    pub task_name: Option<String>,
}

/// Creates stable registration inputs for the host's task and cron surfaces.
pub fn create_schedule_registrations(
    schedules: &[ResolvedScheduleDefinition],
) -> Result<Vec<ScheduleRegistration>, ScheduleRegistrationError> {
    let mut registrations: Vec<ScheduleRegistration> = schedules
        .iter()
        .map(|schedule| ScheduleRegistration {
            cron: schedule.cron.clone(),
            description: format!(
                "Run eve schedule \"{}\" from \"{}\".",
                schedule.name, schedule.logical_path
            ),
            logical_path: schedule.logical_path.clone(),
            schedule_id: schedule.name.clone(),
            source_id: schedule.source_id.clone(),
            task_name: create_schedule_task_name(&schedule.source_id),
        })
        .collect();
    registrations.sort_by(|left, right| {
        adam_discover::collate::locale_compare(&left.source_id, &right.source_id)
    });
    let mut seen: std::collections::HashMap<&str, &ScheduleRegistration> =
        std::collections::HashMap::new();
    for registration in &registrations {
        if let Some(previous) = seen.get(registration.schedule_id.as_str()) {
            return Err(ScheduleRegistrationError {
                message: format!(
                    "Duplicate authored schedule id \"{}\" found in \"{}\" and \"{}\".",
                    registration.schedule_id, previous.logical_path, registration.logical_path
                ),
                schedule_id: Some(registration.schedule_id.clone()),
                source_id: Some(registration.source_id.clone()),
                task_name: Some(registration.task_name.clone()),
            });
        }
        seen.insert(&registration.schedule_id, registration);
    }
    Ok(registrations)
}

fn create_schedule_task_name(source_id: &str) -> String {
    format!(
        "{EVE_SCHEDULE_TASK_NAME_PREFIX}{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(source_id.as_bytes())
    )
}

/// Resolves runtime-owned schedules from the compiled manifest.
pub fn resolve_schedules(manifest: &CompiledAgentManifest) -> Vec<ResolvedScheduleDefinition> {
    manifest
        .schedules
        .iter()
        .map(|schedule| ResolvedScheduleDefinition {
            cron: schedule.cron.clone(),
            name: schedule.name.clone(),
            markdown: schedule.markdown.clone(),
            has_run: schedule.has_run,
            is_module: schedule.source_kind == CompiledScheduleSourceKind::Module,
            logical_path: schedule.logical_path.clone(),
            source_id: schedule.source_id.clone(),
        })
        .collect()
}

/// Loads the compiled manifest, then resolves authored schedules.
pub fn load_resolved_compiled_schedules(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> Result<Vec<ResolvedScheduleDefinition>, crate::BoxError> {
    let manifest = load_compiled_manifest(session, source)?;
    Ok(resolve_schedules(&manifest))
}

/// Loads one compiled authored schedule by its registered task name.
pub fn load_resolved_compiled_schedule_by_task_name(
    task_name: &str,
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> Result<ResolvedScheduleDefinition, crate::BoxError> {
    let schedules = load_resolved_compiled_schedules(session, source)?;
    for registration in create_schedule_registrations(&schedules)? {
        if registration.task_name == task_name
            && let Some(schedule) = schedules
                .iter()
                .find(|s| s.source_id == registration.source_id)
        {
            return Ok(schedule.clone());
        }
    }
    Err(
        format!("No compiled authored schedule is registered for Nitro task \"{task_name}\".")
            .into(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schedule(name: &str, source_id: &str) -> ResolvedScheduleDefinition {
        ResolvedScheduleDefinition {
            cron: "0 9 * * 1".into(),
            name: name.into(),
            markdown: Some("Run".into()),
            has_run: false,
            is_module: false,
            logical_path: format!("schedules/{name}.md"),
            source_id: source_id.into(),
        }
    }

    #[test]
    fn registers_schedules_with_stable_task_names() {
        let registrations =
            create_schedule_registrations(&[schedule("weekly", "b"), schedule("daily", "a")])
                .unwrap();
        assert_eq!(registrations[0].schedule_id, "daily");
        assert_eq!(registrations[0].task_name, "eve.schedule.YQ");
        assert_eq!(
            registrations[0].description,
            "Run eve schedule \"daily\" from \"schedules/daily.md\"."
        );
        let error =
            create_schedule_registrations(&[schedule("weekly", "a"), schedule("weekly", "b")])
                .unwrap_err();
        assert!(
            error
                .message
                .starts_with("Duplicate authored schedule id \"weekly\"")
        );
    }
}
