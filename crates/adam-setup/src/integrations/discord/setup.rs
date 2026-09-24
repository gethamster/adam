//! Discord integration setup (eve `setup/integrations/discord/setup.ts`).
//!
//! The Discord flow is the one eve drives against Discord's own API rather
//! than only through Connect: it takes the bot token, registers a slash
//! command, and points the application's interactions endpoint at the deployed
//! agent. adam keeps all of that (`super::api` owns the API calls). Where eve
//! hands the bot token to a Vercel Connect connector, adam's authorize step stores
//! the bot token, application id and interactions public key in the agent's
//! encrypted vault (`crate::integrations::shared::channel_credentials`), and
//! **`agent/channels/discord.rs`** reads them back through
//! `adam::channels::credential("discord")`.

use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{Question, ask_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, WriteOutcome, ensure_channel_feature, render_channel,
    write_rendered_file,
};
use crate::env::SystemEnv;
use crate::integrations::shared::channel_credentials::{
    ChannelCredentialStore, VaultChannelCredentialStore, channel_credentials,
    credential_secret_expr, skip_credential_validation, store_channel_credentials,
    stored_credentials_note, warn_validation_skipped,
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
/// The `adam` facade feature that builds this channel (`adam::channels::discord`).
pub const DISCORD_CHANNEL_FEATURE: &str = "channel-discord";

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

/// The provider name the credentials are stored under (`adam::channels::credential("discord")`).
pub const DISCORD_CREDENTIAL_PROVIDER: &str = "discord";
/// The bot-token variable (the channel's own fallback).
pub const DISCORD_BOT_TOKEN_ENV: &str = "DISCORD_BOT_TOKEN";
/// The application-id variable.
pub const DISCORD_APPLICATION_ID_ENV: &str = "DISCORD_APPLICATION_ID";
/// The interactions public-key variable.
pub const DISCORD_PUBLIC_KEY_ENV: &str = "DISCORD_PUBLIC_KEY";

/// Renders `agent/channels/discord.rs` (eve `connectTemplate`): the channel reads the bot token,
/// application id and public key the setup stored (eve `connectDiscordCredentials(uid)`).
pub fn render_discord_channel() -> SetupResult<String> {
    let read = |env: &str| credential_secret_expr(DISCORD_CREDENTIAL_PROVIDER, env);
    render_channel(&ChannelCodegen {
        slug: "discord".to_string(),
        provider_path: "adam::channels::discord".to_string(),
        constructor: "discord_channel".to_string(),
        config_type: "adam::channels::discord::DiscordChannelConfig".to_string(),
        fields: vec![ChannelField::new(
            "credentials",
            format!(
                "Some(adam::channels::discord::DiscordChannelCredentials {{
        application_id: {},
        bot_token: {},
        public_key: {},
        webhook_verifier: None,
    }})",
                read(DISCORD_APPLICATION_ID_ENV),
                read(DISCORD_BOT_TOKEN_ENV),
                read(DISCORD_PUBLIC_KEY_ENV),
            ),
        )],
        struct_update: true,
        imports: Vec::new(),
        notes: vec![stored_credentials_note(DISCORD_CREDENTIAL_PROVIDER)],
    })
    .map_err(|error| crate::SetupError::message(format!("rendering discord channel: {error}")))
}

/// The application id a Discord bot token encodes: its first segment is the base64 of the bot
/// user's id, which is the application id. Used only when validation is skipped, so the setup can
/// still print an install URL without calling Discord.
pub fn application_id_from_bot_token(bot_token: &str) -> Option<String> {
    use base64::Engine as _;
    let segment = bot_token.trim().split('.').next()?;
    let engine = base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
    );
    let decoded = engine
        .decode(segment)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(segment))
        .ok()?;
    let id = String::from_utf8(decoded).ok()?;
    (!id.is_empty() && id.chars().all(|ch| ch.is_ascii_digit())).then_some(id)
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
    /// The Ed25519 key Discord signs interactions with (`verify_key`).
    pub public_key: String,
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
    /// Where the authorize step stores the credentials (eve `provisionConnector`).
    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore>;
    /// Whether provider calls are skipped (`ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION`).
    fn skip_validation(&self) -> bool;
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

    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
        Arc::new(VaultChannelCredentialStore::default())
    }

    fn skip_validation(&self) -> bool {
        skip_credential_validation(&SystemEnv)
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
    /// The deploy target this setup was resolved against (eve
    /// `prepareDiscordSetup`'s `context.resolveVercelProject("Discord")`,
    /// stored on the plan as `project`).
    pub resolution: crate::deploy::DeployResolution,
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
    let resolution = (context.resolve_deploy_target)("Discord".to_string()).await?;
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
        resolution,
    })
}

/// eve `applyDiscordSetup`.
pub async fn apply_discord_setup(
    plan: DiscordSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn DiscordSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    let skip = deps.skip_validation();
    let application = if skip {
        warn_validation_skipped(context.presenter.as_ref(), "Discord");
        DiscordApplication {
            id: application_id_from_bot_token(&plan.bot_token).unwrap_or_default(),
            name: String::new(),
            public_key: String::new(),
        }
    } else {
        deps.resolve_application(&plan.bot_token).await?
    };
    store_channel_credentials(
        deps.credential_store().as_ref(),
        context.presenter.as_ref(),
        &context.app_root,
        DISCORD_CREDENTIAL_PROVIDER,
        "Discord",
        &channel_credentials([
            (DISCORD_BOT_TOKEN_ENV, plan.bot_token.as_str()),
            (DISCORD_APPLICATION_ID_ENV, application.id.as_str()),
            (DISCORD_PUBLIC_KEY_ENV, application.public_key.as_str()),
        ]),
    )
    .await?;
    context.signal.throw_if_aborted()?;
    let endpoint_step = "Deploy the agent, then set the Discord application's Interactions Endpoint URL to https://<your-host>/eve/v1/discord.".to_string();
    if skip {
        context.presenter.next_steps(&[
            format!(
                "Register the /{} command and the interactions endpoint once the bot token is real (setup skipped every Discord call).",
                plan.command_name
            ),
            endpoint_step,
        ]);
    } else {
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
            None => context.presenter.next_steps(&[endpoint_step]),
        }
    }

    let contents = render_discord_channel()?;
    let written = write_rendered_file(
        &context.app_root,
        DISCORD_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_channel_feature(&context.app_root, DISCORD_CHANNEL_FEATURE)?;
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
    use crate::env::MapEnv;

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
    fn the_generated_module_reads_the_stored_credentials() {
        let rendered = render_discord_channel().expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("adam::channels::discord::discord_channel"));
        for variable in [
            DISCORD_BOT_TOKEN_ENV,
            DISCORD_APPLICATION_ID_ENV,
            DISCORD_PUBLIC_KEY_ENV,
        ] {
            assert!(rendered.contains(&format!(
                "adam::channels::credential(\"discord\").secret(\"{variable}\").map(Into::into)"
            )));
        }
        assert!(rendered.contains("..Default::default()"));
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn a_bot_token_encodes_its_application_id() {
        // base64("123456789012345678") as Discord prints it: unpadded.
        assert_eq!(
            application_id_from_bot_token("MTIzNDU2Nzg5MDEyMzQ1Njc4.GhIjKl.signature").as_deref(),
            Some("123456789012345678")
        );
        assert_eq!(application_id_from_bot_token("not-a-token"), None);
        assert_eq!(application_id_from_bot_token(""), None);
    }

    // ---- eve `discord/setup.test.ts` -------------------------------------------------------

    use crate::integrations::shared::channel_credentials::{
        MemoryChannelCredentialStore, test_contexts,
    };
    use crate::integrations::shared::environment::IntegrationSetupEnvironment;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeDeps {
        calls: Mutex<Vec<String>>,
        store: Arc<MemoryChannelCredentialStore>,
        skip: bool,
    }

    impl FakeDeps {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
        fn record(&self, call: String) {
            self.calls.lock().unwrap().push(call);
        }
    }

    #[async_trait]
    impl DiscordSetupDeps for FakeDeps {
        async fn resolve_application(&self, bot_token: &str) -> SetupResult<DiscordApplication> {
            self.record(format!("resolve {bot_token}"));
            Ok(DiscordApplication {
                id: "app".to_string(),
                name: "Agent".to_string(),
                public_key: "key".to_string(),
            })
        }
        async fn register_command(
            &self,
            application_id: &str,
            bot_token: &str,
            command: &DiscordCommand,
        ) -> SetupResult<()> {
            self.record(format!(
                "register {application_id} {bot_token} /{}",
                command.name
            ));
            Ok(())
        }
        async fn configure_endpoint(&self, bot_token: &str, endpoint: &str) -> SetupResult<()> {
            self.record(format!("endpoint {bot_token} {endpoint}"));
            Ok(())
        }
        fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
            self.store.clone()
        }
        fn skip_validation(&self) -> bool {
            self.skip
        }
    }

    fn answers() -> Vec<(&'static str, serde_json::Value)> {
        vec![
            ("discord-bot-token", serde_json::json!(" bot-token ")),
            ("discord-command-name", serde_json::json!("ask")),
            (
                "discord-command-description",
                serde_json::json!("Ask the adam agent"),
            ),
        ]
    }

    fn unresolved() -> IntegrationSetupEnvironment {
        IntegrationSetupEnvironment::available(crate::deploy::DeployResolution::Unresolved)
    }

    /// Like [`test_contexts`], but with an injectable `resolve_deploy_target`
    /// (eve's `resolveVercelProject` mock), for the two cases below.
    fn contexts_with_resolver(
        answers: &[(&str, serde_json::Value)],
        resolve_deploy_target: crate::integrations::types::ResolveDeployTarget,
    ) -> (
        crate::integrations::types::SetupContexts,
        Arc<crate::prompter::plain::RecordingOut>,
    ) {
        use crate::integrations::shared::ui::{CreateSetupContextsInput, create_setup_contexts};
        let app_root = tempfile::tempdir().expect("tempdir").keep();
        let (plain, out) = crate::prompter::PlainPrompter::scripted::<_, String>([]);
        let answers = answers
            .iter()
            .map(|(key, value)| (key.to_string(), value.clone()))
            .collect();
        let asker = crate::ask::with_answers(
            crate::ask::headless_asker(),
            answers,
            Arc::new(crate::env::MapEnv::new()),
        );
        let contexts = create_setup_contexts(CreateSetupContextsInput {
            app_root,
            project_root: None,
            asker,
            environment: unresolved(),
            prompter: Arc::new(plain),
            resolve_deploy_target,
            signal: crate::step::Signal::none(),
            force: false,
            begin_external_action: None,
        });
        (contexts, out)
    }

    /// eve (`setup/integrations/discord/setup.test.ts`): "requires a linked project".
    #[tokio::test]
    async fn requires_a_linked_project() {
        let resolve_deploy_target: crate::integrations::types::ResolveDeployTarget =
            Arc::new(|_kind| Box::pin(async { Err(crate::SetupError::message("eve link")) }));
        let (contexts, _out) = contexts_with_resolver(&answers(), resolve_deploy_target);
        let error = prepare_discord_setup(&contexts.prepare)
            .await
            .expect_err("missing link");
        assert!(error.to_string().contains("eve link"));
    }

    /// eve (`setup/integrations/discord/setup.test.ts`): "routes logged-out setup through the
    /// project resolver".
    #[tokio::test]
    async fn routes_logged_out_setup_through_the_project_resolver() {
        let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_recorder = Arc::clone(&calls);
        let resolution = crate::deploy::DeployResolution::Linked {
            target: crate::deploy::DeployTargetKind::Docker,
            name: "acme-agent".to_string(),
        };
        let resolved = resolution.clone();
        let resolve_deploy_target: crate::integrations::types::ResolveDeployTarget =
            Arc::new(move |kind| {
                calls_recorder.lock().unwrap().push(kind);
                let resolved = resolved.clone();
                Box::pin(async move { Ok(resolved) })
            });
        let (contexts, _out) = contexts_with_resolver(&answers(), resolve_deploy_target);
        let plan = prepare_discord_setup(&contexts.prepare)
            .await
            .expect("prepare");
        assert_eq!(calls.lock().unwrap().as_slice(), ["Discord".to_string()]);
        assert_eq!(plan.resolution, resolution);
    }

    #[tokio::test]
    async fn prepares_all_input_before_applying() {
        let deps = FakeDeps::default();
        let (contexts, _out) = test_contexts(&answers(), MapEnv::new(), unresolved());
        let plan = prepare_discord_setup(&contexts.prepare)
            .await
            .expect("prepare");
        assert!(deps.calls().is_empty());
        apply_discord_setup(plan, &contexts.apply, &deps)
            .await
            .expect("apply");
        assert_eq!(
            deps.calls(),
            vec![
                "resolve bot-token".to_string(),
                "register app bot-token /ask".to_string()
            ]
        );
        let written =
            std::fs::read_to_string(contexts.apply.app_root.join(DISCORD_CHANNEL_RELATIVE_PATH))
                .expect("module written");
        assert!(written.contains("adam::channels::credential(\"discord\")"));
        assert_eq!(
            deps.store.writes(),
            vec![(
                "discord".to_string(),
                channel_credentials([
                    (DISCORD_BOT_TOKEN_ENV, "bot-token"),
                    (DISCORD_APPLICATION_ID_ENV, "app"),
                    (DISCORD_PUBLIC_KEY_ENV, "key"),
                ])
            )]
        );
    }

    #[tokio::test]
    async fn refuses_missing_input_before_mutation() {
        let deps = FakeDeps::default();
        let (contexts, _out) = test_contexts(&[], MapEnv::new(), unresolved());
        let error = prepare_discord_setup(&contexts.prepare)
            .await
            .expect_err("missing token");
        let crate::SetupError::PrerequisiteRequired(prerequisite) = error else {
            panic!("expected a prerequisite, got {error:?}");
        };
        assert!(matches!(
            *prerequisite,
            crate::error::SetupPrerequisite::Environment { ref variable, .. } if variable == "DISCORD_BOT_TOKEN"
        ));
        assert!(deps.calls().is_empty());
        assert!(deps.store.writes().is_empty());
    }

    #[tokio::test]
    async fn answers_the_bot_token_from_the_environment() {
        let (contexts, _out) = test_contexts(
            &answers()[1..],
            MapEnv::new().with("DISCORD_BOT_TOKEN", "env-token"),
            unresolved(),
        );
        let plan = prepare_discord_setup(&contexts.prepare)
            .await
            .expect("prepare");
        assert_eq!(plan.bot_token, "env-token");
    }

    #[tokio::test]
    async fn configures_the_interactions_endpoint_once_deployed() {
        let deps = FakeDeps::default();
        let (contexts, _out) = test_contexts(&answers(), MapEnv::new(), unresolved());
        let mut plan = prepare_discord_setup(&contexts.prepare)
            .await
            .expect("prepare");
        plan.base_url = Some("https://agent.example".to_string());
        apply_discord_setup(plan, &contexts.apply, &deps)
            .await
            .expect("apply");
        assert!(
            deps.calls()
                .contains(&"endpoint bot-token https://agent.example".to_string())
        );
    }

    #[tokio::test]
    async fn skipping_validation_stores_the_token_without_calling_discord() {
        let deps = FakeDeps {
            skip: true,
            ..FakeDeps::default()
        };
        let (contexts, out) = test_contexts(
            &[
                (
                    "discord-bot-token",
                    serde_json::json!("MTIzNDU2Nzg5MDEyMzQ1Njc4.x.y"),
                ),
                ("discord-command-name", serde_json::json!("ask")),
                ("discord-command-description", serde_json::json!("Ask")),
            ],
            MapEnv::new(),
            unresolved(),
        );
        let plan = prepare_discord_setup(&contexts.prepare)
            .await
            .expect("prepare");
        let completion = apply_discord_setup(plan, &contexts.apply, &deps)
            .await
            .expect("apply");
        assert!(deps.calls().is_empty());
        assert_eq!(
            deps.store.writes()[0]
                .1
                .get(DISCORD_APPLICATION_ID_ENV)
                .map(String::as_str),
            Some("123456789012345678")
        );
        assert!(completion.facts[0].value.contains("123456789012345678"));
        assert!(
            out.contents()
                .contains("ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION")
        );
        assert!(
            contexts
                .apply
                .app_root
                .join(DISCORD_CHANNEL_RELATIVE_PATH)
                .is_file()
        );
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
