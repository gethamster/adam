//! Linq integration setup (eve `setup/integrations/linq/setup.ts`).
//!
//! The one integration with two credential paths: a **managed** line (eve:
//! Vercel Connect), or **portable** credentials the user pastes and the agent
//! reads from the environment. Both branches, the existing-account
//! phone-number picker and the notes are eve's; the generated module is
//! **`agent/channels/linq.rs`**.
//!
//! adam has no connector service, so its managed branch is an authorize step:
//! the partner API token is validated against Linq (eve `listLinqPhoneNumbers`),
//! the agent's phone numbers are picked, and the token, webhook signing secret
//! and numbers are stored in the agent's encrypted vault
//! ([`crate::integrations::shared::channel_credentials`]); the module reads them
//! back through `adam::channels::credential("linq")`. eve's "new account" path
//! provisions a line through Vercel's Linq partnership, which adam cannot do,
//! so it points the user at Linq's own sign-up and continues with the new
//! account's partner token.
//!
//! `setup.test.ts`'s "prepares a managed Linq account by default" is **adapted**: eve resolves a
//! fully-defaulted plan needing no partner token, because a new Vercel-Connect-provisioned line
//! needs no credentials until Vercel finishes provisioning it; adam's "new account" branch always
//! needs one pasted manually before `prepare` can return a plan, so there is no equivalent
//! zero-input default.

use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{MultiSelectQuestion, Question, SelectOption, ask_as, ask_many_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, WriteOutcome, ensure_channel_feature, render_channel,
    write_rendered_file,
};
use crate::env::SystemEnv;
use crate::env_file::{AppendEnvOptions, append_env};
use crate::integrations::shared::channel_credentials::{
    ChannelCredentialStore, VaultChannelCredentialStore, channel_credentials,
    credential_secret_expr, skip_credential_validation, store_channel_credentials,
    stored_credentials_note, warn_validation_skipped,
};
use crate::integrations::shared::environment::IntegrationSetupEnvironment;
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::prompter::NoteTone;
use crate::registry_setup::protocol::{
    RegistrySetupCompletion, RegistrySetupFact, RegistrySetupFactKind,
};
use crate::step::Signal;

/// The generated module's path inside the agent crate.
pub const LINQ_CHANNEL_RELATIVE_PATH: &str = "agent/channels/linq.rs";
/// The `adam` facade feature that builds this channel (`adam::channels::linq`).
pub const LINQ_CHANNEL_FEATURE: &str = "channel-linq";

/// The API-key environment variable.
pub const LINQ_API_KEY_ENV: &str = "LINQ_API_KEY";
/// The webhook-secret environment variable.
pub const LINQ_WEBHOOK_SECRET_ENV: &str = "LINQ_WEBHOOK_SECRET";
/// The agent phone numbers (comma-separated) a managed setup stored.
pub const LINQ_PHONE_NUMBERS_ENV: &str = "LINQ_PHONE_NUMBERS";
/// The provider name the credentials are stored under (`adam::channels::credential("linq")`).
pub const LINQ_CREDENTIAL_PROVIDER: &str = "linq";
/// Where a new Linq account is created.
pub const LINQ_SIGN_UP_URL: &str = "https://linqapp.com";

/// The credential path chosen in the interview.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinqCredentials {
    /// A managed line provisioned through the broker.
    Managed,
    /// Credentials the user pastes; the agent reads them from the environment.
    Portable,
}

/// The credential question. Managed is recommended only when the agent has a
/// deploy target, because a managed line needs a public webhook URL.
pub fn linq_credentials_question(environment: &IntegrationSetupEnvironment) -> Question {
    let recommended = if matches!(environment, IntegrationSetupEnvironment::Available { .. }) {
        "managed"
    } else {
        "portable"
    };
    Question::select(
        "linq-credentials",
        "How would you like to configure Linq?",
        vec![
            SelectOption::new("managed", "Set up a managed Linq line", "managed")
                .hint("Store the Linq credentials in the agent's encrypted vault"),
            SelectOption::new("portable", "Use portable credentials", "portable")
                .hint("Register the webhook in Linq yourself"),
        ],
    )
    .recommended(recommended)
    .required(true)
}

/// The connector-name question.
pub fn linq_connector_name_question(recommended: &str) -> Question {
    Question::text("linq-connector-name", "Name your Linq agent")
        .recommended(recommended)
        .required(true)
}

/// The account question shown on the managed branch.
pub fn linq_account_question() -> Question {
    Question::select(
        "linq-account",
        "Which Linq account would you like to use?",
        vec![
            SelectOption::new("new", "Create a new Linq account", "new")
                .hint("Provision a new managed Linq line"),
            SelectOption::new("existing", "Use an existing Linq account", "existing")
                .hint("Connect a Linq partner API token and select agent phone numbers"),
        ],
    )
    .recommended("new")
    .required(true)
}

/// The partner-token question for an existing account.
pub fn linq_existing_api_token_question() -> Question {
    Question::secret(
        "linq-existing-api-token",
        "Linq partner API token",
        LINQ_API_KEY_ENV,
    )
    .required(true)
}

/// The phone-number picker for an existing account.
pub fn linq_phone_numbers_question(available: &[String]) -> MultiSelectQuestion {
    let options = available
        .iter()
        .map(|number| SelectOption::new(number.clone(), number.clone(), number.clone()))
        .collect();
    MultiSelectQuestion::new(
        "linq-existing-phone-numbers",
        "Choose your agent's phone numbers",
        options,
    )
    .detected(
        available
            .iter()
            .map(|number| serde_json::Value::String(number.clone()))
            .collect(),
    )
    .require_selection(true)
    .required(true)
}

/// The portable API-key question.
pub fn linq_api_key_question() -> Question {
    Question::secret("linq-api-key", "Linq API key", LINQ_API_KEY_ENV).required(true)
}

/// The portable signing-secret question.
pub fn linq_signing_secret_question() -> Question {
    Question::secret(
        "linq-signing-secret",
        "Linq webhook signing secret",
        LINQ_WEBHOOK_SECRET_ENV,
    )
    .required(true)
}

/// Renders the managed `agent/channels/linq.rs` (eve `connectTemplate`): the channel reads the
/// API key and signing secret the setup stored (eve `connectLinqCredentials(uid)`).
pub fn render_linq_managed_channel() -> SetupResult<String> {
    let read = |env: &str| credential_secret_expr(LINQ_CREDENTIAL_PROVIDER, env);
    render_linq_channel(
        vec![stored_credentials_note(LINQ_CREDENTIAL_PROVIDER)],
        read(LINQ_API_KEY_ENV),
        read(LINQ_WEBHOOK_SECRET_ENV),
    )
}

/// Renders the portable `agent/channels/linq.rs` (eve `portableTemplate`).
pub fn render_linq_portable_channel() -> SetupResult<String> {
    render_linq_channel(
        Vec::new(),
        format!("std::env::var({LINQ_API_KEY_ENV:?}).ok().map(Into::into)"),
        format!("std::env::var({LINQ_WEBHOOK_SECRET_ENV:?}).ok().map(Into::into)"),
    )
}

fn render_linq_channel(
    notes: Vec<String>,
    api_key: String,
    signing_secret: String,
) -> SetupResult<String> {
    render_channel(&ChannelCodegen {
        slug: "linq".to_string(),
        provider_path: "adam::channels::linq".to_string(),
        constructor: "linq_channel".to_string(),
        config_type: "adam::channels::linq::LinqChannelConfig".to_string(),
        fields: vec![ChannelField::new(
            "credentials",
            format!(
                "Some(adam::channels::linq::LinqChannelCredentials {{
        api_key: {api_key},
        signing_secret: {signing_secret},
        webhook_verifier: None,
    }})"
            ),
        )],
        struct_update: true,
        imports: Vec::new(),
        notes,
    })
    .map_err(|error| crate::SetupError::message(format!("rendering linq channel: {error}")))
}

/// An existing Linq account's credentials (eve `LinqExistingAccountCredentials`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinqExistingAccount {
    pub api_token: String,
    pub phone_numbers: Vec<String>,
}

/// Effects the setup depends on (eve `LinqSetupDeps`).
#[async_trait]
pub trait LinqSetupDeps: Send + Sync {
    /// Lists the phone numbers a partner token can use (eve `listPhoneNumbers`).
    async fn list_phone_numbers(
        &self,
        api_token: &str,
        signal: &Signal,
    ) -> SetupResult<Vec<String>>;
    async fn derive_connector_slug(&self, app_root: &std::path::Path) -> String;
    /// Where the authorize step stores the credentials (eve `provisionLinqConnector`).
    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore>;
    /// Whether provider calls are skipped (`ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION`).
    fn skip_validation(&self) -> bool;
}

/// The default effects, delegating to `super::management` for the Linq API.
pub struct DefaultLinqSetupDeps;

#[async_trait]
impl LinqSetupDeps for DefaultLinqSetupDeps {
    async fn list_phone_numbers(
        &self,
        api_token: &str,
        signal: &Signal,
    ) -> SetupResult<Vec<String>> {
        super::management::list_linq_phone_numbers(api_token, signal).await
    }

    async fn derive_connector_slug(&self, app_root: &std::path::Path) -> String {
        app_root
            .file_name()
            .and_then(|name| name.to_str())
            .map(super::super::linear::setup::normalize_connector_slug)
            .filter(|slug| !slug.is_empty())
            .unwrap_or_else(|| "agent".to_string())
    }

    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
        Arc::new(VaultChannelCredentialStore::default())
    }

    fn skip_validation(&self) -> bool {
        skip_credential_validation(&SystemEnv)
    }
}

/// eve `LinqSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinqSetupPlan {
    Managed {
        connector_slug: String,
        /// The partner account whose token and numbers the agent uses.
        account: LinqExistingAccount,
        /// The webhook subscription's signing secret.
        signing_secret: String,
    },
    Portable {
        api_key: String,
        signing_secret: String,
    },
}

/// eve `prepareLinqSetup`.
pub async fn prepare_linq_setup(
    context: &SetupPrepareContext,
    deps: &dyn LinqSetupDeps,
) -> SetupResult<LinqSetupPlan> {
    let credentials = ask_as::<String>(
        context.asker.as_ref(),
        &linq_credentials_question(&context.environment),
    )
    .await?;
    if credentials == "managed" {
        if matches!(
            context.environment,
            IntegrationSetupEnvironment::Unavailable { .. }
        ) {
            return Err(crate::SetupError::message(
                "A managed Linq line needs a deploy target so Linq can reach a public webhook URL. Run `adam link`, then retry Linq setup.",
            ));
        }
        let default_slug = deps.derive_connector_slug(&context.app_root).await;
        let connector_slug = ask_as::<String>(
            context.asker.as_ref(),
            &linq_connector_name_question(&default_slug),
        )
        .await?;
        let account = ask_as::<String>(context.asker.as_ref(), &linq_account_question()).await?;
        if account == "new" {
            context.presenter.log().info(&format!(
                "adam cannot provision a Linq line for you (eve does that through Vercel's Linq partnership). Create a Linq account at {LINQ_SIGN_UP_URL}, then paste its partner API token."
            ));
        }
        let api_token =
            ask_as::<String>(context.asker.as_ref(), &linq_existing_api_token_question()).await?;
        let phone_numbers = if deps.skip_validation() {
            Vec::new()
        } else {
            let available = deps
                .list_phone_numbers(api_token.trim(), &context.signal)
                .await?;
            ask_many_as::<String>(
                context.asker.as_ref(),
                &linq_phone_numbers_question(&available),
            )
            .await?
        };
        let signing_secret =
            ask_as::<String>(context.asker.as_ref(), &linq_signing_secret_question()).await?;
        return Ok(LinqSetupPlan::Managed {
            connector_slug: connector_slug.trim().to_string(),
            account: LinqExistingAccount {
                api_token: api_token.trim().to_string(),
                phone_numbers,
            },
            signing_secret: signing_secret.trim().to_string(),
        });
    }
    let api_key = ask_as::<String>(context.asker.as_ref(), &linq_api_key_question()).await?;
    let signing_secret =
        ask_as::<String>(context.asker.as_ref(), &linq_signing_secret_question()).await?;
    Ok(LinqSetupPlan::Portable {
        api_key: api_key.trim().to_string(),
        signing_secret: signing_secret.trim().to_string(),
    })
}

/// eve `applyLinqSetup`.
pub async fn apply_linq_setup(
    plan: LinqSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn LinqSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    let mut phone_number: Option<String> = None;
    let contents = match &plan {
        LinqSetupPlan::Managed {
            account,
            signing_secret,
            ..
        } => {
            if deps.skip_validation() {
                warn_validation_skipped(context.presenter.as_ref(), "Linq");
            }
            store_channel_credentials(
                deps.credential_store().as_ref(),
                context.presenter.as_ref(),
                &context.app_root,
                LINQ_CREDENTIAL_PROVIDER,
                "Linq",
                &channel_credentials([
                    (LINQ_API_KEY_ENV, account.api_token.clone()),
                    (LINQ_WEBHOOK_SECRET_ENV, signing_secret.clone()),
                    (LINQ_PHONE_NUMBERS_ENV, account.phone_numbers.join(",")),
                ]),
            )
            .await?;
            context.signal.throw_if_aborted()?;
            phone_number = account.phone_numbers.first().cloned();
            if let Some(number) = &phone_number {
                context
                    .presenter
                    .note(number, Some("Text your agent"), NoteTone::Success);
            }
            context.presenter.next_steps(&[
                "Deploy the agent, then create a Linq webhook subscription for https://<your-host>/eve/v1/linq with message.received, reaction.added, and reaction.removed events, using the signing secret you stored.".to_string(),
            ]);
            render_linq_managed_channel()?
        }
        LinqSetupPlan::Portable {
            api_key,
            signing_secret,
        } => {
            append_env(
                &context.project_root.join(".env.local"),
                &[
                    (LINQ_API_KEY_ENV.to_string(), api_key.clone()),
                    (LINQ_WEBHOOK_SECRET_ENV.to_string(), signing_secret.clone()),
                ],
                AppendEnvOptions::default(),
            )
            .await?;
            context.presenter.next_steps(&[
                "Deploy the agent, then create a Linq webhook subscription for https://<your-host>/eve/v1/linq with message.received, reaction.added, and reaction.removed events.".to_string(),
            ]);
            render_linq_portable_channel()?
        }
    };

    let written = write_rendered_file(
        &context.app_root,
        LINQ_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_channel_feature(&context.app_root, LINQ_CHANNEL_FEATURE)?;
    if written.action == WriteOutcome::Overwritten {
        report_overwritten_files(
            context.presenter.log(),
            &[written.path.display().to_string()],
        );
    }
    context.presenter.log().success("Scaffolded channel: linq");
    Ok(RegistrySetupCompletion {
        facts: match phone_number {
            Some(number) => vec![RegistrySetupFact {
                label: "Agent phone number".to_string(),
                value: number,
                kind: Some(RegistrySetupFactKind::Phone),
            }],
            None => Vec::new(),
        },
        deployment_required: true,
    })
}

/// eve `LINQ_SETUP`.
pub fn linq_setup() -> SetupIntegration {
    define_setup_integration::<LinqSetupPlan, _, _, _, _>(
        "linq",
        "Linq",
        Some("iMessage and SMS through Linq"),
        None,
        |context| async move { prepare_linq_setup(&context, &DefaultLinqSetupDeps).await },
        |plan, context| async move { apply_linq_setup(plan, &context, &DefaultLinqSetupDeps).await },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::{DeployResolution, DeployTargetKind};

    fn available() -> IntegrationSetupEnvironment {
        IntegrationSetupEnvironment::Available {
            resolution: DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
        }
    }

    #[test]
    fn a_deploy_target_recommends_the_managed_line() {
        let question = linq_credentials_question(&available());
        assert_eq!(
            question.recommended,
            Some(serde_json::Value::String("managed".to_string()))
        );
    }

    #[test]
    fn the_phone_number_picker_pre_marks_every_available_number() {
        let numbers = vec!["+15551234567".to_string(), "+15557654321".to_string()];
        let question = linq_phone_numbers_question(&numbers);
        assert_eq!(question.options.len(), 2);
        assert!(question.require_selection);
        assert_eq!(question.detected.expect("detected").len(), 2);
    }

    #[test]
    fn both_secret_questions_are_environment_backed() {
        assert_eq!(
            linq_api_key_question().environment(),
            Some(LINQ_API_KEY_ENV)
        );
        assert_eq!(
            linq_signing_secret_question().environment(),
            Some(LINQ_WEBHOOK_SECRET_ENV)
        );
        assert!(linq_existing_api_token_question().is_sensitive());
    }

    #[test]
    fn the_managed_module_reads_the_stored_credentials() {
        let rendered = render_linq_managed_channel().expect("render");
        assert!(rendered.contains("adam::export!"));
        for variable in [LINQ_API_KEY_ENV, LINQ_WEBHOOK_SECRET_ENV] {
            assert!(rendered.contains(&format!(
                "adam::channels::credential(\"linq\").secret(\"{variable}\").map(Into::into)"
            )));
        }
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn the_portable_module_reads_both_environment_variables() {
        let rendered = render_linq_portable_channel().expect("render");
        assert!(rendered.contains("LINQ_API_KEY"));
        assert!(rendered.contains("LINQ_WEBHOOK_SECRET"));
        assert!(!rendered.contains("process.env"));
    }

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = linq_setup();
        assert_eq!(integration.kind, "linq");
        assert_eq!(integration.label, "Linq");
        assert_eq!(integration.hint, Some("iMessage and SMS through Linq"));
    }

    // ---- eve `linq/setup.test.ts` ----------------------------------------------------------

    use crate::env::MapEnv;
    use crate::integrations::shared::channel_credentials::{
        MemoryChannelCredentialStore, test_contexts,
    };
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeDeps {
        store: Arc<MemoryChannelCredentialStore>,
        listed: Mutex<Vec<String>>,
        skip: bool,
    }

    #[async_trait]
    impl LinqSetupDeps for FakeDeps {
        async fn list_phone_numbers(
            &self,
            api_token: &str,
            _signal: &Signal,
        ) -> SetupResult<Vec<String>> {
            self.listed.lock().unwrap().push(api_token.to_string());
            Ok(vec!["+15550001".to_string(), "+15550002".to_string()])
        }
        async fn derive_connector_slug(&self, _app_root: &std::path::Path) -> String {
            "agent".to_string()
        }
        fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
            self.store.clone()
        }
        fn skip_validation(&self) -> bool {
            self.skip
        }
    }

    fn managed_answers() -> Vec<(&'static str, serde_json::Value)> {
        vec![
            ("linq-credentials", serde_json::json!("managed")),
            ("linq-connector-name", serde_json::json!("agent")),
            ("linq-account", serde_json::json!("existing")),
            ("linq-existing-api-token", serde_json::json!(" partner ")),
            (
                "linq-existing-phone-numbers",
                serde_json::json!(["+15550002"]),
            ),
            ("linq-signing-secret", serde_json::json!("whsec")),
        ]
    }

    /// eve: "fetches an existing Linq account's agent phone numbers" (this test's prepare half —
    /// `deps.list_phone_numbers` is called with the trimmed token, and the account it returns is
    /// what apply below stores).
    #[tokio::test]
    async fn validates_the_partner_token_then_stores_the_account_and_writes_the_channel() {
        let deps = FakeDeps::default();
        let (contexts, out) = test_contexts(&managed_answers(), MapEnv::new(), available());
        let plan = prepare_linq_setup(&contexts.prepare, &deps)
            .await
            .expect("prepare");
        assert_eq!(*deps.listed.lock().unwrap(), vec!["partner".to_string()]);
        assert!(deps.store.writes().is_empty());
        let completion = apply_linq_setup(plan, &contexts.apply, &deps)
            .await
            .expect("apply");
        assert_eq!(
            deps.store.writes(),
            vec![(
                "linq".to_string(),
                channel_credentials([
                    (LINQ_API_KEY_ENV, "partner"),
                    (LINQ_WEBHOOK_SECRET_ENV, "whsec"),
                    (LINQ_PHONE_NUMBERS_ENV, "+15550002"),
                ])
            )]
        );
        assert_eq!(completion.facts[0].value, "+15550002");
        assert_eq!(completion.facts[0].kind, Some(RegistrySetupFactKind::Phone));
        let written =
            std::fs::read_to_string(contexts.apply.app_root.join(LINQ_CHANNEL_RELATIVE_PATH))
                .expect("module written");
        assert!(written.contains("adam::channels::credential(\"linq\")"));
        assert!(out.contents().contains("Scaffolded channel: linq"));
    }

    #[tokio::test]
    async fn a_new_account_continues_with_its_partner_token() {
        let deps = FakeDeps::default();
        let mut answers = managed_answers();
        answers[2] = ("linq-account", serde_json::json!("new"));
        let (contexts, out) = test_contexts(&answers, MapEnv::new(), available());
        let plan = prepare_linq_setup(&contexts.prepare, &deps)
            .await
            .expect("prepare");
        assert!(matches!(plan, LinqSetupPlan::Managed { .. }));
        assert!(out.contents().contains(LINQ_SIGN_UP_URL));
    }

    #[tokio::test]
    async fn skipping_validation_never_lists_phone_numbers() {
        let deps = FakeDeps {
            skip: true,
            ..FakeDeps::default()
        };
        let (contexts, out) = test_contexts(&managed_answers(), MapEnv::new(), available());
        let plan = prepare_linq_setup(&contexts.prepare, &deps)
            .await
            .expect("prepare");
        assert!(deps.listed.lock().unwrap().is_empty());
        let completion = apply_linq_setup(plan, &contexts.apply, &deps)
            .await
            .expect("apply");
        assert!(completion.facts.is_empty());
        assert!(
            out.contents()
                .contains("ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION")
        );
    }

    #[tokio::test]
    async fn the_managed_path_needs_a_deploy_target() {
        let deps = FakeDeps::default();
        let (contexts, _out) = test_contexts(
            &managed_answers(),
            MapEnv::new(),
            IntegrationSetupEnvironment::Unavailable {
                reason:
                    crate::integrations::shared::environment::DeployUnavailableReason::ForeignLink,
            },
        );
        let error = prepare_linq_setup(&contexts.prepare, &deps)
            .await
            .expect_err("unavailable");
        assert!(error.to_string().contains("adam link"));
        assert!(deps.listed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn portable_credentials_go_to_the_env_file_not_the_vault() {
        let deps = FakeDeps::default();
        let (contexts, _out) = test_contexts(
            &[
                ("linq-credentials", serde_json::json!("portable")),
                ("linq-api-key", serde_json::json!("key")),
                ("linq-signing-secret", serde_json::json!("secret")),
            ],
            MapEnv::new(),
            available(),
        );
        let plan = prepare_linq_setup(&contexts.prepare, &deps)
            .await
            .expect("prepare");
        apply_linq_setup(plan, &contexts.apply, &deps)
            .await
            .expect("apply");
        assert!(deps.store.writes().is_empty());
        let env = std::fs::read_to_string(contexts.apply.project_root.join(".env.local"))
            .expect("env file");
        assert!(env.contains("LINQ_API_KEY=key"));
        assert!(env.contains("LINQ_WEBHOOK_SECRET=secret"));
    }
}
