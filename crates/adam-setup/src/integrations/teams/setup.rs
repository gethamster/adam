//! Microsoft Teams integration setup (eve `setup/integrations/teams/setup.ts`).
//!
//! eve provisions a managed Teams bot through Vercel Connect and writes
//! `agent/channels/teams.ts` with `connectTeamsCredentials(uid)`. adam has no
//! connector service: its authorize step collects the Azure Bot's Microsoft app
//! id, client secret and (optional) tenant id, stores them in the agent's
//! encrypted vault (`crate::integrations::shared::channel_credentials`), and
//! writes **`agent/channels/teams.rs`**, which reads them back through
//! `adam::channels::credential("teams")`. eve does not validate Teams
//! credentials during setup (Connect creates the bot), so neither does adam.
//!
//! `setup/integrations/teams/setup.test.ts`'s sole case, "delegates setup to
//! the Connect CLI and scaffolds its connector", is **adapted**: it exercises
//! `provisionConnector` and the Vercel Connect CLI mechanism this module
//! deliberately has no counterpart for. This module's own credential-vault
//! flow is covered instead by
//! `prepares_the_bot_name_and_credentials_then_stores_them_and_writes_the_channel`
//! and its sibling tests below.

use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{Question, ask_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, WriteOutcome, ensure_channel_feature, render_channel,
    write_rendered_file,
};
use crate::integrations::shared::channel_credentials::{
    ChannelCredentialStore, VaultChannelCredentialStore, channel_credentials,
    credential_secret_expr, store_channel_credentials, stored_credentials_note,
};
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::registry_setup::protocol::RegistrySetupCompletion;

/// The generated module's path inside the agent crate.
pub const TEAMS_CHANNEL_RELATIVE_PATH: &str = "agent/channels/teams.rs";
/// The `adam` facade feature that builds this channel (`adam::channels::teams`).
pub const TEAMS_CHANNEL_FEATURE: &str = "channel-teams";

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

/// The provider name the credentials are stored under (`adam::channels::credential("teams")`).
pub const TEAMS_CREDENTIAL_PROVIDER: &str = "teams";
/// The Microsoft app id variable (the channel's own fallback).
pub const TEAMS_APP_ID_ENV: &str = "MICROSOFT_APP_ID";
/// The Microsoft app password (client secret) variable.
pub const TEAMS_APP_PASSWORD_ENV: &str = "MICROSOFT_APP_PASSWORD";
/// The Microsoft tenant id variable (single-tenant bots only).
pub const TEAMS_TENANT_ID_ENV: &str = "MICROSOFT_TENANT_ID";

/// The Azure Bot's Microsoft app id.
pub fn teams_app_id_question() -> Question {
    Question::secret("teams.app-id", "Microsoft app ID", TEAMS_APP_ID_ENV).required(true)
}

/// The Azure Bot's client secret.
pub fn teams_app_password_question() -> Question {
    Question::secret(
        "teams.app-password",
        "Microsoft app password (client secret)",
        TEAMS_APP_PASSWORD_ENV,
    )
    .required(true)
}

/// The tenant id, for single-tenant bots; blank keeps the multi-tenant default.
pub fn teams_tenant_id_question() -> Question {
    Question::text(
        "teams.tenant-id",
        "Microsoft tenant ID (blank for multi-tenant)",
    )
    .detected("")
    .required(false)
}

/// Renders `agent/channels/teams.rs` (eve `connectTemplate`): the channel reads the credentials
/// the setup stored (eve `connectTeamsCredentials(uid)`).
pub fn render_teams_channel() -> SetupResult<String> {
    let read = |env: &str| credential_secret_expr(TEAMS_CREDENTIAL_PROVIDER, env);
    render_channel(&ChannelCodegen {
        slug: "teams".to_string(),
        provider_path: "adam::channels::teams".to_string(),
        constructor: "teams_channel".to_string(),
        config_type: "adam::channels::teams::TeamsChannelConfig".to_string(),
        fields: vec![ChannelField::new(
            "credentials",
            format!(
                "Some(adam::channels::teams::TeamsChannelCredentials {{
        app_id: {},
        app_password: {},
        tenant_id: {},
        ..Default::default()
    }})",
                read(TEAMS_APP_ID_ENV),
                read(TEAMS_APP_PASSWORD_ENV),
                read(TEAMS_TENANT_ID_ENV),
            ),
        )],
        struct_update: true,
        imports: Vec::new(),
        notes: vec![stored_credentials_note(TEAMS_CREDENTIAL_PROVIDER)],
    })
    .map_err(|error| crate::SetupError::message(format!("rendering teams channel: {error}")))
}

/// Effects the setup depends on (eve `TeamsSetupDeps`).
#[async_trait]
pub trait TeamsSetupDeps: Send + Sync {
    /// Where the authorize step stores the credentials (eve `provisionConnector`).
    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore>;
}

/// The default effects.
pub struct DefaultTeamsSetupDeps;

#[async_trait]
impl TeamsSetupDeps for DefaultTeamsSetupDeps {
    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
        Arc::new(VaultChannelCredentialStore::default())
    }
}

/// eve `TeamsSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamsSetupPlan {
    pub name: String,
    pub app_id: String,
    pub app_password: String,
    /// Blank for a multi-tenant bot.
    pub tenant_id: String,
}

/// eve `prepareTeamsSetup`.
pub async fn prepare_teams_setup(context: &SetupPrepareContext) -> SetupResult<TeamsSetupPlan> {
    let name = ask_as::<String>(context.asker.as_ref(), &teams_bot_name_question()).await?;
    context.presenter.log().info(
        "Create an Azure Bot (https://portal.azure.com/#create/Microsoft.AzureBot), then copy its Microsoft App ID and a client secret from Configuration -> Manage Password.",
    );
    let app_id = ask_as::<String>(context.asker.as_ref(), &teams_app_id_question()).await?;
    let app_password =
        ask_as::<String>(context.asker.as_ref(), &teams_app_password_question()).await?;
    let tenant_id = ask_as::<String>(context.asker.as_ref(), &teams_tenant_id_question())
        .await
        .unwrap_or_default();
    Ok(TeamsSetupPlan {
        name: name.trim().to_string(),
        app_id: app_id.trim().to_string(),
        app_password: app_password.trim().to_string(),
        tenant_id: tenant_id.trim().to_string(),
    })
}

/// eve `applyTeamsSetup`.
pub async fn apply_teams_setup(
    plan: TeamsSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn TeamsSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    store_channel_credentials(
        deps.credential_store().as_ref(),
        context.presenter.as_ref(),
        &context.app_root,
        TEAMS_CREDENTIAL_PROVIDER,
        "Microsoft Teams",
        &channel_credentials([
            (TEAMS_APP_ID_ENV, plan.app_id.as_str()),
            (TEAMS_APP_PASSWORD_ENV, plan.app_password.as_str()),
            (TEAMS_TENANT_ID_ENV, plan.tenant_id.as_str()),
        ]),
    )
    .await?;
    context.signal.throw_if_aborted()?;
    let contents = render_teams_channel()?;
    let written = write_rendered_file(
        &context.app_root,
        TEAMS_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_channel_feature(&context.app_root, TEAMS_CHANNEL_FEATURE)?;
    if written.action == WriteOutcome::Overwritten {
        report_overwritten_files(
            context.presenter.log(),
            &[written.path.display().to_string()],
        );
    }
    context.presenter.log().success("Scaffolded channel: teams");
    context.presenter.next_steps(&[
        "Deploy the agent, then set the Azure Bot's messaging endpoint to https://<your-host>/eve/v1/teams and enable the Microsoft Teams channel.".to_string(),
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
        Some("Teams bot with credentials in the agent vault"),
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
    fn the_generated_module_reads_the_stored_credentials() {
        let rendered = render_teams_channel().expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("adam::channels::teams::teams_channel"));
        for variable in [
            TEAMS_APP_ID_ENV,
            TEAMS_APP_PASSWORD_ENV,
            TEAMS_TENANT_ID_ENV,
        ] {
            assert!(rendered.contains(&format!(
                "adam::channels::credential(\"teams\").secret(\"{variable}\").map(Into::into)"
            )));
        }
        assert!(!rendered.contains("import "));
    }

    // ---- eve `teams/setup.test.ts` ---------------------------------------------------------

    use crate::env::MapEnv;
    use crate::integrations::shared::channel_credentials::{
        MemoryChannelCredentialStore, test_contexts,
    };
    use crate::integrations::shared::environment::IntegrationSetupEnvironment;

    struct FakeDeps(Arc<MemoryChannelCredentialStore>);

    impl TeamsSetupDeps for FakeDeps {
        fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
            self.0.clone()
        }
    }

    fn answers() -> Vec<(&'static str, serde_json::Value)> {
        vec![
            ("teams.bot-name", serde_json::json!(" Support bot ")),
            ("teams.app-id", serde_json::json!("app-id")),
            ("teams.app-password", serde_json::json!(" secret ")),
        ]
    }

    fn unresolved() -> IntegrationSetupEnvironment {
        IntegrationSetupEnvironment::available(crate::deploy::DeployResolution::Unresolved)
    }

    #[tokio::test]
    async fn prepares_the_bot_name_and_credentials_then_stores_them_and_writes_the_channel() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let (contexts, out) = test_contexts(&answers(), MapEnv::new(), unresolved());
        let plan = prepare_teams_setup(&contexts.prepare)
            .await
            .expect("prepare");
        assert_eq!(plan.name, "Support bot");
        assert_eq!(plan.tenant_id, "");
        assert!(store.writes().is_empty());
        let completion = apply_teams_setup(plan, &contexts.apply, &FakeDeps(store.clone()))
            .await
            .expect("apply");
        assert!(completion.deployment_required);
        assert!(completion.facts.is_empty());
        assert_eq!(
            store.writes(),
            vec![(
                "teams".to_string(),
                channel_credentials([
                    (TEAMS_APP_ID_ENV, "app-id"),
                    (TEAMS_APP_PASSWORD_ENV, "secret"),
                ])
            )]
        );
        let written =
            std::fs::read_to_string(contexts.apply.app_root.join(TEAMS_CHANNEL_RELATIVE_PATH))
                .expect("module written");
        assert!(written.contains("adam::channels::credential(\"teams\")"));
        assert!(out.contents().contains("Scaffolded channel: teams"));
    }

    #[tokio::test]
    async fn stores_a_single_tenant_id_when_given() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let mut answers = answers();
        answers.push(("teams.tenant-id", serde_json::json!("tenant")));
        let (contexts, _out) = test_contexts(&answers, MapEnv::new(), unresolved());
        let plan = prepare_teams_setup(&contexts.prepare)
            .await
            .expect("prepare");
        apply_teams_setup(plan, &contexts.apply, &FakeDeps(store.clone()))
            .await
            .expect("apply");
        assert_eq!(
            store.writes()[0]
                .1
                .get(TEAMS_TENANT_ID_ENV)
                .map(String::as_str),
            Some("tenant")
        );
    }

    #[tokio::test]
    async fn refuses_a_missing_app_password_before_mutation() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let (contexts, _out) = test_contexts(&answers()[..2], MapEnv::new(), unresolved());
        let error = prepare_teams_setup(&contexts.prepare)
            .await
            .expect_err("missing password");
        assert!(matches!(error, crate::SetupError::PrerequisiteRequired(_)));
        assert!(store.writes().is_empty());
    }

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = teams_setup();
        assert_eq!(integration.kind, "teams");
        assert_eq!(integration.label, "Microsoft Teams");
    }
}
