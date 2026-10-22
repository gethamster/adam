//! Built-in registry setup integrations (eve `setup/integrations/registry.ts`).

use crate::SetupResult;
use crate::error::SetupError;

use super::discord::setup::discord_setup;
use super::file_memory::setup::file_memory_setup;
use super::github::setup::github_setup;
use super::gitlab::setup::gitlab_setup;
use super::linear::setup::linear_setup;
use super::linq::setup::linq_setup;
use super::photon::setup::photon_setup;
use super::self_modification::setup::{
    self_modification_production_setup, self_modification_setup,
};
use super::shopify::setup::shopify_setup;
use super::slack::setup::slack_setup;
use super::teams::setup::teams_setup;
use super::types::SetupIntegration;
use super::web::setup::web_setup;

pub use super::shared::ui::{create_setup_contexts, create_setup_presenter};

/// Built-in registry setup integrations in canonical picker order (eve
/// `SETUP_INTEGRATIONS`).
pub fn setup_integrations() -> Vec<SetupIntegration> {
    vec![
        web_setup(),
        file_memory_setup(),
        slack_setup(),
        discord_setup(),
        github_setup(),
        gitlab_setup(),
        linear_setup(),
        linq_setup(),
        photon_setup(),
        teams_setup(),
        shopify_setup(),
        self_modification_setup(),
        self_modification_production_setup(),
    ]
}

/// Resolves one built-in setup integration by its registry setup name (eve
/// `setupIntegration`).
pub fn setup_integration(kind: &str) -> SetupResult<SetupIntegration> {
    setup_integrations()
        .into_iter()
        .find(|integration| integration.kind == kind)
        .ok_or_else(|| {
            SetupError::message(format!(
                "Integration setup \"{kind}\" is not available in this version of adam. \
                 Upgrade adam and try again."
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::Asker;
    use crate::deploy::DeployResolution;
    use crate::prompter::PlainPrompter;
    use crate::step::Signal;
    use std::sync::Arc;

    use crate::integrations::shared::environment::IntegrationSetupEnvironment;
    use crate::integrations::shared::ui::CreateSetupContextsInput;
    use crate::integrations::types::IntegrationSetupResult;

    #[tokio::test]
    async fn folds_prepare_cancellation() {
        struct CancellingAsker;
        #[async_trait::async_trait]
        impl Asker for CancellingAsker {
            async fn ask(
                &self,
                _question: &crate::ask::Question,
            ) -> SetupResult<serde_json::Value> {
                Err(SetupError::Cancelled)
            }
            async fn ask_editable(
                &self,
                _question: &crate::ask::EditableSelectQuestion,
            ) -> SetupResult<crate::ask::EditableSelectAnswer> {
                Err(SetupError::Cancelled)
            }
            async fn ask_many(
                &self,
                _question: &crate::ask::MultiSelectQuestion,
            ) -> SetupResult<Vec<serde_json::Value>> {
                Err(SetupError::Cancelled)
            }
        }

        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let contexts = create_setup_contexts(CreateSetupContextsInput {
            app_root: "/project".into(),
            project_root: None,
            asker: Arc::new(CancellingAsker),
            environment: IntegrationSetupEnvironment::available(DeployResolution::Unresolved),
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(|_kind| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        });
        let result = setup_integration("slack")
            .expect("slack is registered")
            .run(contexts)
            .await
            .expect("cancellation folds cleanly");
        assert_eq!(result, IntegrationSetupResult::Cancelled);
    }

    #[test]
    fn registers_github_and_file_memory() {
        let github = setup_integration("github").expect("github registered");
        assert_eq!(github.kind, "github");
        assert_eq!(github.label, "GitHub");
        let file_memory = setup_integration("file-memory").expect("file-memory registered");
        assert_eq!(file_memory.kind, "file-memory");
        assert_eq!(file_memory.label, "File memory");
    }

    #[test]
    fn registers_shopify_and_self_modification_variants() {
        let shopify = setup_integration("shopify").expect("shopify registered");
        assert_eq!(shopify.kind, "shopify");
        assert_eq!(shopify.label, "Shopify");
        let self_modification =
            setup_integration("self-modification").expect("self-modification registered");
        assert_eq!(self_modification.kind, "self-modification");
        assert_eq!(self_modification.label, "Self-modification");
        let production = setup_integration("self-modification-production")
            .expect("self-modification-production registered");
        assert_eq!(production.kind, "self-modification-production");
        assert_eq!(production.label, "Self-modification production");
    }

    #[test]
    fn rejects_unknown_integrations() {
        let error = setup_integration("unknown").expect_err("unknown is rejected");
        assert!(
            error
                .to_string()
                .contains("Integration setup \"unknown\" is not available")
        );
    }
}
