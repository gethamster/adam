//! Microsoft Teams integration setup (eve `setup/integrations/teams/setup.ts`).
//!
//! eve provisions a managed Teams bot through Vercel Connect and writes
//! `agent/channels/teams.ts`; adam provisions the credential through the
//! `adam-oauth` broker and writes **`agent/channels/teams.rs`**.

use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{Question, ask_as};
use crate::codegen::{
    ChannelCodegen, WriteOutcome, ensure_provider_dependency, render_channel, write_rendered_file,
};
use crate::connection_connector::{ConnectPrincipalType, ConnectionConnectorDeps};
use crate::integrations::connector::{
    ProvisionConnectorInput, provision_connector, unconfigured_connector_deps,
};
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::registry_setup::protocol::RegistrySetupCompletion;

/// The generated module's path inside the agent crate.
pub const TEAMS_CHANNEL_RELATIVE_PATH: &str = "agent/channels/teams.rs";
/// The provider crate the scaffolded channel module names.
pub const TEAMS_PROVIDER_CRATE: &str = "adam-channel-teams";

/// eve's bot-name question, detected default included.
pub fn teams_bot_name_question() -> Question {
    Question::text("teams.bot-name", "Microsoft Teams bot name")
        .detected("adam agent")
        .required(true)
        .validate(|value| {
            value
                .trim()
                .is_empty()
                .then(|| "A bot name is required.".to_string())
        })
}

/// Renders `agent/channels/teams.rs` (eve `connectTemplate`).
pub fn render_teams_channel(uid: &str) -> SetupResult<String> {
    render_channel(&ChannelCodegen {
        slug: "teams".to_string(),
        provider_crate: "adam_channel_teams".to_string(),
        constructor: "teams_channel".to_string(),
        config_type: "adam_channel_teams::TeamsChannelConfig".to_string(),
        fields: Vec::new(),
        struct_update: true,
        imports: Vec::new(),
        notes: vec![format!(
            "Credentials are read from the environment; `adam integration setup` authorized broker scope {uid:?}."
        )],
    })
    .map_err(|error| crate::SetupError::message(format!("rendering teams channel: {error}")))
}

/// Effects the setup depends on (eve `TeamsSetupDeps`).
#[async_trait]
pub trait TeamsSetupDeps: Send + Sync {
    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps>;
}

/// The default effects.
pub struct DefaultTeamsSetupDeps;

#[async_trait]
impl TeamsSetupDeps for DefaultTeamsSetupDeps {
    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps> {
        unconfigured_connector_deps("Microsoft Teams")
    }
}

/// eve `TeamsSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamsSetupPlan {
    pub name: String,
}

/// eve `prepareTeamsSetup`.
pub async fn prepare_teams_setup(context: &SetupPrepareContext) -> SetupResult<TeamsSetupPlan> {
    let name = ask_as::<String>(context.asker.as_ref(), &teams_bot_name_question()).await?;
    Ok(TeamsSetupPlan {
        name: name.trim().to_string(),
    })
}

/// eve `applyTeamsSetup`.
pub async fn apply_teams_setup(
    plan: TeamsSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn TeamsSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    let connector = provision_connector(
        ProvisionConnectorInput {
            presenter: Arc::clone(&context.presenter),
            project_root: context.project_root.clone(),
            slug: "teams".to_string(),
            service: "Microsoft Teams".to_string(),
            principal_type: ConnectPrincipalType::App,
            signal: context.signal.clone(),
        },
        deps.connector_deps().as_ref(),
    )
    .await?;
    let contents = render_teams_channel(&connector.uid)?;
    let written = write_rendered_file(
        &context.app_root,
        TEAMS_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_provider_dependency(&context.app_root, TEAMS_PROVIDER_CRATE)?;
    if written.action == WriteOutcome::Overwritten {
        report_overwritten_files(
            context.presenter.log(),
            &[written.path.display().to_string()],
        );
    }
    context.presenter.log().success("Scaffolded channel: teams");
    context.presenter.next_steps(&[
        "Deploy the agent.".to_string(),
        format!(
            "Mention {} in a channel, or send it a message in a personal chat.",
            plan.name
        ),
    ]);
    Ok(RegistrySetupCompletion {
        facts: Vec::new(),
        deployment_required: true,
    })
}

/// eve `TEAMS_SETUP`.
pub fn teams_setup() -> SetupIntegration {
    define_setup_integration::<TeamsSetupPlan, _, _, _, _>(
        "teams",
        "Microsoft Teams",
        Some("Managed Teams bot through the adam OAuth broker"),
        None,
        |context| async move { prepare_teams_setup(&context).await },
        |plan, context| async move { apply_teams_setup(plan, &context, &DefaultTeamsSetupDeps).await },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::QuestionKind;

    #[test]
    fn the_bot_name_question_detects_a_default_and_refuses_blank() {
        let question = teams_bot_name_question();
        assert!(question.required);
        assert_eq!(
            question.detected,
            Some(serde_json::Value::String("adam agent".to_string()))
        );
        let QuestionKind::Text { validate, .. } = &question.kind else {
            panic!("expected a text question");
        };
        let validate = validate.as_ref().expect("validator");
        assert!(validate("   ").is_some());
        assert!(validate("agent").is_none());
    }

    #[test]
    fn the_generated_module_is_rust_that_names_the_broker_scope() {
        let rendered = render_teams_channel("teams").expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("adam_channel_teams::teams_channel"));
        assert!(rendered.contains("broker scope \"teams\""));
        assert!(rendered.contains("TeamsChannelConfig::default()"));
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = teams_setup();
        assert_eq!(integration.kind, "teams");
        assert_eq!(integration.label, "Microsoft Teams");
    }
}
