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

    fn contexts(dir: &std::path::Path) -> crate::integrations::types::SetupContexts {
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        create_setup_contexts(CreateSetupContextsInput {
            app_root: dir.to_path_buf(),
            project_root: None,
            asker: headless_asker(),
            environment: IntegrationSetupEnvironment::available(DeployResolution::Linked {
                target: crate::deploy::DeployTargetKind::Docker,
                name: "acme-agent".to_string(),
            }),
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(|_kind| {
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
        })
    }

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
    }

    #[tokio::test]
    async fn applies_and_reports_facts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let contexts = contexts(dir.path());
        let plan = prepare_file_memory_setup(&contexts.prepare)
            .await
            .expect("prepares");
        let completion = apply_file_memory_setup(plan, &contexts.apply)
            .await
            .expect("applies");
        assert!(completion.deployment_required);
        assert_eq!(completion.facts.len(), 3);
        assert_eq!(completion.facts[2].value, "Created");
    }

    #[test]
    fn registers_with_the_expected_kind_and_label() {
        let integration = file_memory_setup();
        assert_eq!(integration.kind, "file-memory");
        assert_eq!(integration.label, "File memory");
    }
}
