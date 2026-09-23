//! Linq integration setup (eve `setup/integrations/linq/setup.ts`).
//!
//! The one integration with two credential paths: a **managed** line
//! provisioned through the broker (eve: Vercel Connect), or **portable**
//! credentials the user pastes and the agent reads from the environment. Both
//! branches, the existing-account phone-number picker and the notes are eve's;
//! the generated module is **`agent/channels/linq.rs`**.

use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{MultiSelectQuestion, Question, SelectOption, ask_as, ask_many_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, WriteOutcome, ensure_provider_dependency, render_channel,
    write_rendered_file,
};
use crate::connection_connector::{ConnectPrincipalType, ConnectionConnectorDeps};
use crate::env_file::{AppendEnvOptions, append_env};
use crate::integrations::connector::{
    ProvisionConnectorInput, provision_connector, unconfigured_connector_deps,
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
/// The provider crate the scaffolded channel module names.
pub const LINQ_PROVIDER_CRATE: &str = "adam-channel-linq";

/// The API-key environment variable.
pub const LINQ_API_KEY_ENV: &str = "LINQ_API_KEY";
/// The webhook-secret environment variable.
pub const LINQ_WEBHOOK_SECRET_ENV: &str = "LINQ_WEBHOOK_SECRET";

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
                .hint("Provision a managed Linq line through the adam OAuth broker"),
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

/// Renders the managed `agent/channels/linq.rs` (eve `connectTemplate`).
///
/// adam has no connector-backed Linq credential, so the module reads the same environment
/// variables as the portable one and names the broker scope the setup authorized.
pub fn render_linq_managed_channel(uid: &str) -> SetupResult<String> {
    render_linq_channel(vec![format!(
        "Credentials are read from the environment; `adam integration setup` authorized broker scope {uid:?}."
    )])
}

/// Renders the portable `agent/channels/linq.rs` (eve `portableTemplate`).
pub fn render_linq_portable_channel() -> SetupResult<String> {
    render_linq_channel(Vec::new())
}

fn render_linq_channel(notes: Vec<String>) -> SetupResult<String> {
    render_channel(&ChannelCodegen {
        slug: "linq".to_string(),
        provider_crate: "adam_channel_linq".to_string(),
        constructor: "linq_channel".to_string(),
        config_type: "adam_channel_linq::LinqChannelConfig".to_string(),
        fields: vec![ChannelField::new(
            "credentials",
            format!(
                "Some(adam_channel_linq::LinqChannelCredentials {{
        api_key: std::env::var({LINQ_API_KEY_ENV:?}).ok().map(Into::into),
        signing_secret: std::env::var({LINQ_WEBHOOK_SECRET_ENV:?}).ok().map(Into::into),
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
    /// The phone number a provisioned managed line serves, once it has one.
    async fn provisioned_phone_number(&self, slug: &str) -> SetupResult<Option<String>>;
    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps>;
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

    async fn provisioned_phone_number(&self, _slug: &str) -> SetupResult<Option<String>> {
        // The managed line's number is reported by the broker-backed
        // provisioning in `super::connect`; without it there is no number to
        // claim, and the caller simply omits the fact.
        Ok(None)
    }

    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps> {
        unconfigured_connector_deps("Linq")
    }
}

/// eve `LinqSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinqSetupPlan {
    Managed {
        connector_slug: String,
        existing_account: Option<LinqExistingAccount>,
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
            return Ok(LinqSetupPlan::Managed {
                connector_slug: connector_slug.trim().to_string(),
                existing_account: None,
            });
        }
        let api_token =
            ask_as::<String>(context.asker.as_ref(), &linq_existing_api_token_question()).await?;
        let available = deps
            .list_phone_numbers(api_token.trim(), &context.signal)
            .await?;
        let phone_numbers = ask_many_as::<String>(
            context.asker.as_ref(),
            &linq_phone_numbers_question(&available),
        )
        .await?;
        return Ok(LinqSetupPlan::Managed {
            connector_slug: connector_slug.trim().to_string(),
            existing_account: Some(LinqExistingAccount {
                api_token: api_token.trim().to_string(),
                phone_numbers,
            }),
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
        LinqSetupPlan::Managed { connector_slug, .. } => {
            let connector = provision_connector(
                ProvisionConnectorInput {
                    presenter: Arc::clone(&context.presenter),
                    project_root: context.project_root.clone(),
                    slug: connector_slug.clone(),
                    service: "Linq".to_string(),
                    principal_type: ConnectPrincipalType::App,
                    signal: context.signal.clone(),
                },
                deps.connector_deps().as_ref(),
            )
            .await?;
            phone_number = deps.provisioned_phone_number(&connector.uid).await?;
            if let Some(number) = &phone_number {
                context
                    .presenter
                    .note(number, Some("Text your agent"), NoteTone::Success);
            }
            render_linq_managed_channel(&connector.uid)?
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
    ensure_provider_dependency(&context.app_root, LINQ_PROVIDER_CRATE)?;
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
    fn the_managed_module_names_the_broker_scope() {
        let rendered = render_linq_managed_channel("linq").expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("broker scope \"linq\""));
        assert!(rendered.contains("LINQ_API_KEY"));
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
}
