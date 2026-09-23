//! File-memory integration setup (eve `setup/integrations/file-memory/setup.ts`).
//!
//! eve derives the Blob store's name from the *linked Vercel project's* `id`/`name` (fetched live
//! from the Vercel API in `vercel.ts`'s `prepareFileMemoryBlob`). adam has no such live project
//! record — [`crate::deploy::DeployResolution`] carries only the target's `name` — so both the
//! "project name" and "project id" inputs to
//! [`file_memory_store_name`](crate::integrations::file_memory::store::file_memory_store_name)
//! are the resolved deploy target's name here; the effect (a stable, deploy-target-scoped store
//! name) is the same.

use crate::SetupResult;
use crate::integrations::file_memory::store::{
    FileMemoryStoreAction, FileMemoryStorePlan, apply_file_memory_store, prepare_file_memory_store,
};
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::prompter::NoteTone;
use crate::registry_setup::protocol::{RegistrySetupCompletion, RegistrySetupFact};

/// eve `prepareFileMemorySetup`.
pub async fn prepare_file_memory_setup(
    context: &SetupPrepareContext,
) -> SetupResult<FileMemoryStorePlan> {
    let resolution = (context.resolve_deploy_target)("file memory".to_string()).await?;
    let name = resolution.name().unwrap_or("agent").to_string();
    Ok(prepare_file_memory_store(&context.project_root, &name, &name, None).await)
}

/// eve `applyFileMemorySetup`.
pub async fn apply_file_memory_setup(
    plan: FileMemoryStorePlan,
    context: &SetupApplyContext,
) -> SetupResult<RegistrySetupCompletion> {
    let location_summary = match &plan.location {
        crate::integrations::file_memory::store::FileMemoryLocation::Local { directory } => {
            format!("Local directory: {directory}")
        }
        crate::integrations::file_memory::store::FileMemoryLocation::Bucket {
            bucket,
            region,
            prefix,
        } => {
            format!("Bucket: {bucket} (region {region}, prefix {prefix})")
        }
    };
    context.presenter.note(
        &format!("Store: {}\n{location_summary}\nSetup will create or reuse a private file-memory location.", plan.store_name),
        Some("File-memory storage"),
        NoteTone::Success,
    );

    let result = apply_file_memory_store(&context.project_root, &plan).await?;
    let setup_result = match result.action {
        FileMemoryStoreAction::Create => "Created",
        FileMemoryStoreAction::Repair => "Repaired",
        FileMemoryStoreAction::Reuse => "Reused",
    };
    Ok(RegistrySetupCompletion {
        deployment_required: true,
        facts: vec![
            RegistrySetupFact {
                label: "Store".to_string(),
                value: plan.store_name,
                kind: None,
            },
            RegistrySetupFact {
                label: "Location".to_string(),
                value: location_summary,
                kind: None,
            },
            RegistrySetupFact {
                label: "Setup result".to_string(),
                value: setup_result.to_string(),
                kind: None,
            },
        ],
    })
}

/// eve `FILE_MEMORY_SETUP`.
pub fn file_memory_setup() -> SetupIntegration {
    define_setup_integration::<FileMemoryStorePlan, _, _, _, _>(
        "file-memory",
        "File memory",
        Some("Store durable facts in a self-hosted file-memory location"),
        None,
        |context| async move { prepare_file_memory_setup(&context).await },
        |plan, context| async move { apply_file_memory_setup(plan, &context).await },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::headless_asker;
    use crate::deploy::DeployResolution;
    use crate::integrations::file_memory::store::file_memory_store_name;
    use crate::integrations::shared::environment::IntegrationSetupEnvironment;
    use crate::integrations::shared::ui::{CreateSetupContextsInput, create_setup_contexts};
    use crate::prompter::PlainPrompter;
    use crate::step::Signal;
    use std::sync::Arc;

    struct Contexts {
        prepare: crate::integrations::types::SetupPrepareContext,
        apply: crate::integrations::types::SetupApplyContext,
        requested: Arc<std::sync::Mutex<Vec<String>>>,
        out: Arc<crate::prompter::plain::RecordingOut>,
    }

    fn contexts(dir: &std::path::Path) -> Contexts {
        let (plain, out) = PlainPrompter::scripted::<_, String>([]);
        let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = requested.clone();
        let contexts = create_setup_contexts(CreateSetupContextsInput {
            app_root: dir.to_path_buf(),
            project_root: None,
            asker: headless_asker(),
            environment: IntegrationSetupEnvironment::available(DeployResolution::Linked {
                target: crate::deploy::DeployTargetKind::Docker,
                name: "acme-agent".to_string(),
            }),
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(move |kind| {
                seen.lock().expect("lock").push(kind);
                Box::pin(async {
                    Ok(DeployResolution::Linked {
                        target: crate::deploy::DeployTargetKind::Docker,
                        name: "acme-agent".to_string(),
                    })
                })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        });
        Contexts {
            prepare: contexts.prepare,
            apply: contexts.apply,
            requested,
            out,
        }
    }

    /// eve: "resolves the Vercel project and remains read-only during
    /// prepare" (adam: the deploy target).
    #[tokio::test]
    async fn prepares_a_plan_named_after_the_deploy_target() {
        let dir = tempfile::tempdir().expect("tempdir");
        let contexts = contexts(dir.path());
        let plan = prepare_file_memory_setup(&contexts.prepare)
            .await
            .expect("prepares");
        assert_eq!(
            plan.store_name,
            file_memory_store_name("acme-agent", "acme-agent")
        );
        assert_eq!(
            contexts.requested.lock().expect("lock").as_slice(),
            ["file memory"]
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).expect("read dir").count(),
            0,
            "prepare must not write"
        );
    }

    /// eve: "prints the mutation details and returns completion facts".
    #[tokio::test]
    async fn applies_and_reports_facts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let contexts = contexts(dir.path());
        let plan = prepare_file_memory_setup(&contexts.prepare)
            .await
            .expect("prepares");
        let store_name = plan.store_name.clone();
        let completion = apply_file_memory_setup(plan, &contexts.apply)
            .await
            .expect("applies");
        assert!(completion.deployment_required);
        let facts: Vec<(&str, &str)> = completion
            .facts
            .iter()
            .map(|fact| (fact.label.as_str(), fact.value.as_str()))
            .collect();
        assert_eq!(
            facts,
            vec![
                ("Store", store_name.as_str()),
                ("Location", "Local directory: .adam/memory"),
                ("Setup result", "Created"),
            ]
        );
        let output = contexts.out.contents();
        assert!(output.contains("File-memory storage"), "{output}");
        assert!(output.contains(&format!("Store: {store_name}")), "{output}");
    }

    #[test]
    fn registers_with_the_expected_kind_and_label() {
        let integration = file_memory_setup();
        assert_eq!(integration.kind, "file-memory");
        assert_eq!(integration.label, "File memory");
    }
}
