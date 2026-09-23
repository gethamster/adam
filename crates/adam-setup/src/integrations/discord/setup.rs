//! Discord integration setup (eve `setup/integrations/discord/setup.ts`).
//!
//! The Discord flow is the one eve drives against Discord's own API rather
//! than only through Connect: it takes the bot token, registers a slash
//! command, and points the application's interactions endpoint at the deployed
//! agent. adam keeps all of that (`super::api` owns the API calls) and swaps
//! the Connect connector for the `adam-oauth` broker scope, writing
//! **`agent/channels/discord.rs`**.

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
use crate::registry_setup::protocol::{
    RegistrySetupCompletion, RegistrySetupFact, RegistrySetupFactKind,
};

/// The generated module's path inside the agent crate.
pub const DISCORD_CHANNEL_RELATIVE_PATH: &str = "agent/channels/discord.rs";
/// The provider crate the scaffolded channel module names.
pub const DISCORD_PROVIDER_CRATE: &str = "adam-channel-discord";

/// Where the user creates or opens a Discord application.
pub const DISCORD_APPLICATIONS_URL: &str = "https://discord.com/developers/applications";

/// eve `validateCommandName`.
pub fn validate_command_name(value: &str) -> Option<String> {
    let name = value.trim();
    if name.is_empty() {
        return Some("Command name is required.".to_string());
    }
    if name.chars().count() > 32 {
        return Some("Command name must be 32 characters or fewer.".to_string());
    }
    name.chars()
        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' || ch == '_')
        .then_some(())
        .map_or(
            Some("Use lowercase letters, numbers, hyphens, or underscores.".to_string()),
            |()| None,
        )
}

/// eve's command-description validation.
pub fn validate_command_description(value: &str) -> Option<String> {
    let description = value.trim();
    if description.is_empty() {
        return Some("Command description is required.".to_string());
    }
    (description.chars().count() > 100)
        .then(|| "Command description must be 100 characters or fewer.".to_string())
}

/// The bot-token question.
pub fn discord_bot_token_question() -> Question {
    Question::secret(
        "discord-bot-token",
        "Discord bot token",
        "DISCORD_BOT_TOKEN",
    )
    .required(true)
}

/// The command-name question.
pub fn discord_command_name_question() -> Question {
    Question::text("discord-command-name", "Discord command name")
        .detected("ask")
        .required(true)
        .validate(validate_command_name)
}

/// The command-description question.
pub fn discord_command_description_question() -> Question {
    Question::text("discord-command-description", "Discord command description")
        .detected("Ask the adam agent")
        .required(true)
        .validate(validate_command_description)
}

/// Renders `agent/channels/discord.rs` (eve `connectTemplate`).
pub fn render_discord_channel(uid: &str) -> SetupResult<String> {
    render_channel(&ChannelCodegen {
        slug: "discord".to_string(),
        provider_crate: "adam_channel_discord".to_string(),
        constructor: "discord_channel".to_string(),
        config_type: "adam_channel_discord::DiscordChannelConfig".to_string(),
        fields: Vec::new(),
        struct_update: true,
        imports: Vec::new(),
        notes: vec![format!(
            "Credentials are read from the environment; `adam integration setup` authorized broker scope {uid:?}."
        )],
    })
    .map_err(|error| crate::SetupError::message(format!("rendering discord channel: {error}")))
}

/// The install URL shown in the next steps (eve `installUrl`).
pub fn discord_install_url(application_id: &str) -> String {
    format!(
        "https://discord.com/oauth2/authorize?client_id={}&scope=bot%20applications.commands&permissions=3072",
        urlencode(application_id)
    )
}

fn urlencode(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '~') {
                ch.to_string()
            } else {
                format!("%{:02X}", ch as u32)
            }
        })
        .collect()
}

/// One Discord application, as the API reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscordApplication {
    pub id: String,
    pub name: String,
}

/// One slash command to register.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscordCommand {
    pub name: String,
    pub description: String,
}

/// Effects the setup depends on (eve `DiscordSetupDeps`).
#[async_trait]
pub trait DiscordSetupDeps: Send + Sync {
    /// Reads the application the bot token belongs to.
    async fn resolve_application(&self, bot_token: &str) -> SetupResult<DiscordApplication>;
    /// Registers the slash command on the application.
    async fn register_command(
        &self,
        application_id: &str,
        bot_token: &str,
        command: &DiscordCommand,
    ) -> SetupResult<()>;
    /// Points the application's interactions endpoint at the deployed agent.
    async fn configure_endpoint(&self, bot_token: &str, endpoint: &str) -> SetupResult<()>;
    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps>;
}

/// The default effects, delegating to `super::api`.
pub struct DefaultDiscordSetupDeps;

#[async_trait]
impl DiscordSetupDeps for DefaultDiscordSetupDeps {
    async fn resolve_application(&self, bot_token: &str) -> SetupResult<DiscordApplication> {
        super::api::resolve_discord_application(bot_token).await
    }

    async fn register_command(
        &self,
        application_id: &str,
        bot_token: &str,
        command: &DiscordCommand,
    ) -> SetupResult<()> {
        super::api::register_discord_command(application_id, bot_token, command).await
    }

    async fn configure_endpoint(&self, bot_token: &str, endpoint: &str) -> SetupResult<()> {
        super::api::configure_discord_interactions_endpoint(bot_token, endpoint).await
    }

    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps> {
        unconfigured_connector_deps("Discord")
    }
}

/// eve `DiscordSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscordSetupPlan {
    pub bot_token: String,
    pub command_name: String,
    pub command_description: String,
    pub slug: String,
    /// Where the deployed agent serves its Discord route. eve points the
    /// interactions endpoint at a Connect trigger URL; adam has no trigger in
    /// between, so it points Discord at the deployment itself. Absent until the
    /// agent is linked, in which case the endpoint is left for the next steps.
    pub base_url: Option<String>,
}

/// eve `prepareDiscordSetup`.
pub async fn prepare_discord_setup(context: &SetupPrepareContext) -> SetupResult<DiscordSetupPlan> {
    context.presenter.log().info(&format!(
        "Create a Discord application or open an existing one, then go to Bot -> Reset Token and copy the new bot token.\nCreate: {DISCORD_APPLICATIONS_URL}?new_application=true\nExisting applications: {DISCORD_APPLICATIONS_URL}"
    ));
    let bot_token = ask_as::<String>(context.asker.as_ref(), &discord_bot_token_question()).await?;
    let command_name =
        ask_as::<String>(context.asker.as_ref(), &discord_command_name_question()).await?;
    let command_description = ask_as::<String>(
        context.asker.as_ref(),
        &discord_command_description_question(),
    )
    .await?;
    Ok(DiscordSetupPlan {
        bot_token: bot_token.trim().to_string(),
        command_name: command_name.trim().to_string(),
        command_description: command_description.trim().to_string(),
        slug: "discord".to_string(),
        base_url: match &context.environment {
            crate::integrations::shared::environment::IntegrationSetupEnvironment::Available {
                resolution,
            } => crate::deploy::production_url(resolution).map(str::to_string),
            crate::integrations::shared::environment::IntegrationSetupEnvironment::Unavailable {
                ..
            } => None,
        },
    })
}

/// eve `applyDiscordSetup`.
pub async fn apply_discord_setup(
    plan: DiscordSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn DiscordSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    let application = deps.resolve_application(&plan.bot_token).await?;
    let connector = provision_connector(
        ProvisionConnectorInput {
            presenter: Arc::clone(&context.presenter),
            project_root: context.project_root.clone(),
            slug: plan.slug.clone(),
            service: "Discord".to_string(),
            principal_type: ConnectPrincipalType::App,
            signal: context.signal.clone(),
        },
        deps.connector_deps().as_ref(),
    )
    .await?;
    deps.register_command(
        &application.id,
        &plan.bot_token,
        &DiscordCommand {
            name: plan.command_name.clone(),
            description: plan.command_description.clone(),
        },
    )
    .await?;
    match &plan.base_url {
        Some(base_url) => deps.configure_endpoint(&plan.bot_token, base_url).await?,
        // Without a deployment there is no URL Discord could reach, so the
        // endpoint becomes a next step instead of a silent no-op.
        None => context.presenter.next_steps(&[
            "Deploy the agent, then set the Discord application's Interactions Endpoint URL to https://<your-host>/eve/v1/discord.".to_string(),
        ]),
    }

    let contents = render_discord_channel(&connector.uid)?;
    let written = write_rendered_file(
        &context.app_root,
        DISCORD_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_provider_dependency(&context.app_root, DISCORD_PROVIDER_CRATE)?;
    if written.action == WriteOutcome::Overwritten {
        report_overwritten_files(
            context.presenter.log(),
            &[written.path.display().to_string()],
        );
    }
    context.presenter.next_steps(&[format!(
        "Install the Discord application, then try /{}: {}",
        plan.command_name,
        discord_install_url(&application.id)
    )]);
    Ok(RegistrySetupCompletion {
        facts: vec![RegistrySetupFact {
            label: "Discord application dashboard".to_string(),
            value: format!("{DISCORD_APPLICATIONS_URL}/{}/information", application.id),
            kind: Some(RegistrySetupFactKind::Url),
        }],
        deployment_required: true,
    })
}

/// eve `DISCORD_SETUP`.
pub fn discord_setup() -> SetupIntegration {
    define_setup_integration::<DiscordSetupPlan, _, _, _, _>(
        "discord",
        "Discord",
        Some("Slash commands and interactions"),
        None,
        |context| async move { prepare_discord_setup(&context).await },
        |plan, context| async move {
            apply_discord_setup(plan, &context, &DefaultDiscordSetupDeps).await
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_names_follow_discords_rules() {
        assert_eq!(validate_command_name("ask"), None);
        assert_eq!(validate_command_name("ask-the_agent2"), None);
        assert!(validate_command_name("").is_some());
        assert!(validate_command_name("   ").is_some());
        assert!(validate_command_name("Ask").is_some());
        assert!(validate_command_name("ask agent").is_some());
        assert!(validate_command_name(&"a".repeat(33)).is_some());
    }

    #[test]
    fn command_descriptions_are_required_and_bounded() {
        assert_eq!(validate_command_description("Ask the adam agent"), None);
        assert!(validate_command_description("  ").is_some());
        assert!(validate_command_description(&"a".repeat(101)).is_some());
    }

    #[test]
    fn the_bot_token_question_is_sensitive_and_environment_backed() {
        let question = discord_bot_token_question();
        assert!(question.is_sensitive());
        assert_eq!(question.environment(), Some("DISCORD_BOT_TOKEN"));
        assert!(question.required);
    }

    #[test]
    fn the_generated_module_is_rust_that_names_the_broker_scope() {
        let rendered = render_discord_channel("discord").expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("adam_channel_discord::discord_channel"));
        assert!(rendered.contains("broker scope \"discord\""));
        assert!(rendered.contains("DiscordChannelConfig::default()"));
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn the_install_url_carries_the_bot_scopes_and_permissions() {
        let url = discord_install_url("123 456");
        assert!(url.contains("client_id=123%20456"));
        assert!(url.contains("scope=bot%20applications.commands"));
        assert!(url.contains("permissions=3072"));
    }

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = discord_setup();
        assert_eq!(integration.kind, "discord");
        assert_eq!(integration.label, "Discord");
        assert_eq!(integration.hint, Some("Slash commands and interactions"));
    }
}
