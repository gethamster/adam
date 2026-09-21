//! Linear Agent integration setup (eve `setup/integrations/linear/setup.ts`).
//!
//! eve names the connector, checks whether one already exists, and offers
//! reuse / create-another / exit before writing `agent/channels/linear.ts`.
//! adam keeps that whole decision tree and swaps Vercel Connect for the
//! `adam-oauth` broker.
//!
//! **Divergence from eve, deliberate:** `adam_catalog` classifies `linear` as a
//! *connection*, not a channel, so the generated module is
//! **`agent/connections/linear.rs`** rendered by
//! [`crate::codegen::render_connection`]. eve's own file writes a channel; the
//! catalog is the single source of truth for adam per the plan.

use std::sync::Arc;

use async_trait::async_trait;

use crate::SetupResult;
use crate::ask::{Question, SelectOption, ask_as};
use crate::codegen::{
    ConnectionAuthCodegen, ConnectionCodegen, WriteOutcome, render_connection, write_rendered_file,
};
use crate::connection_connector::{ConnectPrincipalType, ConnectionConnectorDeps};
use crate::error::SetupError;
use crate::integrations::connector::{
    ProvisionConnectorInput, provision_connector, unconfigured_connector_deps,
};
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::registry_setup::protocol::RegistrySetupCompletion;

/// The generated module's path inside the agent crate.
pub const LINEAR_CONNECTION_RELATIVE_PATH: &str = "agent/connections/linear.rs";

/// Normalizes a connector slug the way eve's `normalizeSlackConnectorSlug`
/// does: lowercase, non-alphanumerics collapsed to single hyphens, trimmed.
pub fn normalize_connector_slug(value: &str) -> String {
    let lowered: String = value
        .trim()
        .to_lowercase()
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '-' })
        .collect();
    let mut out = String::with_capacity(lowered.len());
    let mut previous_hyphen = false;
    for ch in lowered.chars() {
        if ch == '-' {
            if !previous_hyphen && !out.is_empty() {
                out.push('-');
            }
            previous_hyphen = true;
        } else {
            out.push(ch);
            previous_hyphen = false;
        }
    }
    out.trim_matches('-').to_string()
}

/// eve `linearSafeConnectorSlug`: strips "linear" out of the derived slug so
/// the connector is not named `linear-linear`.
pub fn linear_safe_connector_slug(slug: &str) -> String {
    let mut without_linear = slug.to_lowercase().replace("linear", "");
    while without_linear.contains("--") || without_linear.contains("__") {
        without_linear = without_linear.replace("--", "-").replace("__", "-");
    }
    let normalized = normalize_connector_slug(&without_linear);
    if normalized.is_empty() {
        "agent".to_string()
    } else {
        normalized
    }
}

/// The connector-name question.
pub fn linear_connector_name_question(recommended: &str) -> Question {
    Question::text("linear.connector-name", "Name your Linear agent")
        .recommended(recommended)
        .validate(|value| {
            value
                .trim()
                .is_empty()
                .then(|| "A Linear agent name is required.".to_string())
        })
}

/// The new-connector-name question shown after choosing "create another".
pub fn linear_new_connector_name_question(recommended: &str) -> Question {
    Question::text("linear.new-connector-name", "Name the new Linear agent")
        .recommended(recommended)
        .validate(|value| {
            value
                .trim()
                .is_empty()
                .then(|| "A Linear agent name is required.".to_string())
        })
}

/// The existing-connector question.
pub fn linear_existing_connector_question(slug: &str) -> Question {
    Question::select(
        "linear.existing-connector",
        format!("A Linear connector named \"{slug}\" already exists. What would you like to do?"),
        vec![
            SelectOption::new("reuse", "Reuse existing connector", "reuse"),
            SelectOption::new("new", "Create a new connector", "new"),
            SelectOption::new("exit", "Exit setup", "exit"),
        ],
    )
    .recommended("reuse")
}

/// What the interview decided (eve `ConnectorPlan`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinearConnectorPlan {
    Reuse { slug: String },
    Create { slug: String },
}

impl LinearConnectorPlan {
    pub fn slug(&self) -> &str {
        match self {
            Self::Reuse { slug } | Self::Create { slug } => slug,
        }
    }
}

/// Renders `agent/connections/linear.rs`.
pub fn render_linear_connection(uid: &str) -> SetupResult<String> {
    let entry = adam_catalog::get_integration_entry("linear");
    let identity = entry.and_then(|entry| entry.connection.as_ref());
    let description = identity
        .map(|identity| identity.description.clone())
        .unwrap_or_else(|| "Linear issues, comments and agent sessions.".to_string());
    let mcp_url = identity
        .and_then(|identity| identity.mcp.as_ref())
        .map(|mcp| mcp.url.clone())
        .unwrap_or_else(|| "https://mcp.linear.app/mcp".to_string());
    render_connection(&ConnectionCodegen {
        slug: "linear".to_string(),
        protocol: adam_catalog::ConnectionProtocol::Mcp,
        description,
        mcp_url: Some(mcp_url),
        openapi_spec: None,
        openapi_base_url: None,
        headers: Vec::new(),
        // The broker holds the credential under the connector's scope; the
        // generated module resolves it at runtime.
        auth: ConnectionAuthCodegen::Broker {
            expression: format!("adam::connections::broker_authorization({uid:?})"),
        },
    })
    .map_err(|error| SetupError::message(format!("rendering linear connection: {error}")))
}

/// Effects the setup depends on (eve `LinearSetupDeps`).
#[async_trait]
pub trait LinearSetupDeps: Send + Sync {
    async fn derive_connector_slug(&self, app_root: &std::path::Path) -> String;
    /// Whether a connector with this slug already exists (eve `findConnector`).
    async fn find_connector(&self, slug: &str) -> SetupResult<bool>;
    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps>;
}

/// The default effects.
pub struct DefaultLinearSetupDeps;

#[async_trait]
impl LinearSetupDeps for DefaultLinearSetupDeps {
    async fn derive_connector_slug(&self, app_root: &std::path::Path) -> String {
        app_root
            .file_name()
            .and_then(|name| name.to_str())
            .map(normalize_connector_slug)
            .filter(|slug| !slug.is_empty())
            .unwrap_or_else(|| "agent".to_string())
    }

    async fn find_connector(&self, _slug: &str) -> SetupResult<bool> {
        // `super::connect` owns the broker-backed lookup; with nothing wired,
        // the honest answer is "no existing connector", which sends the flow
        // down the create branch rather than silently reusing one.
        Ok(false)
    }

    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps> {
        unconfigured_connector_deps("Linear")
    }
}

/// eve `LinearSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinearSetupPlan {
    pub connector: LinearConnectorPlan,
}

/// eve `prepareLinearSetup`.
pub async fn prepare_linear_setup(
    context: &SetupPrepareContext,
    deps: &dyn LinearSetupDeps,
) -> SetupResult<LinearSetupPlan> {
    let default_slug =
        linear_safe_connector_slug(&deps.derive_connector_slug(&context.app_root).await);
    let named = ask_as::<String>(
        context.asker.as_ref(),
        &linear_connector_name_question(&default_slug),
    )
    .await?;
    let slug = linear_safe_connector_slug(&named);
    if !deps.find_connector(&slug).await? {
        return Ok(LinearSetupPlan {
            connector: LinearConnectorPlan::Create { slug },
        });
    }
    let choice = ask_as::<String>(
        context.asker.as_ref(),
        &linear_existing_connector_question(&slug),
    )
    .await?;
    match choice.as_str() {
        "exit" => Err(SetupError::Cancelled),
        "reuse" => Ok(LinearSetupPlan {
            connector: LinearConnectorPlan::Reuse { slug },
        }),
        _ => {
            let new_named = ask_as::<String>(
                context.asker.as_ref(),
                &linear_new_connector_name_question(&format!("{slug}-2")),
            )
            .await?;
            Ok(LinearSetupPlan {
                connector: LinearConnectorPlan::Create {
                    slug: linear_safe_connector_slug(&new_named),
                },
            })
        }
    }
}

/// eve `applyLinearSetup`.
pub async fn apply_linear_setup(
    plan: LinearSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn LinearSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    let connector = provision_connector(
        ProvisionConnectorInput {
            presenter: Arc::clone(&context.presenter),
            project_root: context.project_root.clone(),
            slug: plan.connector.slug().to_string(),
            service: "Linear".to_string(),
            principal_type: ConnectPrincipalType::App,
            signal: context.signal.clone(),
        },
        deps.connector_deps().as_ref(),
    )
    .await?;
    let contents = render_linear_connection(&connector.uid)?;
    let written = write_rendered_file(
        &context.app_root,
        LINEAR_CONNECTION_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    if written.action == WriteOutcome::Overwritten {
        report_overwritten_files(
            context.presenter.log(),
            &[written.path.display().to_string()],
        );
    }
    context.presenter.next_steps(&[
        "Deploy the agent, then install the Linear app in the workspace where you want to delegate issues and comments.".to_string(),
        "Delegate an issue or mention the agent in an Agent Session to start a conversation.".to_string(),
    ]);
    Ok(RegistrySetupCompletion {
        facts: Vec::new(),
        deployment_required: true,
    })
}

/// eve `LINEAR_SETUP`.
pub fn linear_setup() -> SetupIntegration {
    define_setup_integration::<LinearSetupPlan, _, _, _, _>(
        "linear",
        "Linear Agent",
        Some("Delegate Linear issues and comments"),
        None,
        |context| async move { prepare_linear_setup(&context, &DefaultLinearSetupDeps).await },
        |plan, context| async move { apply_linear_setup(plan, &context, &DefaultLinearSetupDeps).await },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_a_connector_slug() {
        assert_eq!(normalize_connector_slug("My Agent!"), "my-agent");
        assert_eq!(normalize_connector_slug("  a__b  "), "a-b");
        assert_eq!(normalize_connector_slug("---"), "");
    }

    #[test]
    fn strips_linear_out_of_the_derived_slug() {
        assert_eq!(linear_safe_connector_slug("linear-agent"), "agent");
        assert_eq!(linear_safe_connector_slug("my-linear-bot"), "my-bot");
        assert_eq!(linear_safe_connector_slug("Linear"), "agent");
        assert_eq!(linear_safe_connector_slug(""), "agent");
    }

    #[test]
    fn the_existing_connector_question_offers_reuse_new_and_exit() {
        let question = linear_existing_connector_question("agent");
        let ids: Vec<&str> = question
            .options()
            .iter()
            .map(|option| option.id.as_str())
            .collect();
        assert_eq!(ids, vec!["reuse", "new", "exit"]);
        assert!(question.message.contains("\"agent\""));
        assert_eq!(
            question.recommended,
            Some(serde_json::Value::String("reuse".to_string()))
        );
    }

    #[test]
    fn the_generated_module_is_a_rust_connection_naming_the_broker_scope() {
        let rendered = render_linear_connection("agent").expect("render");
        assert!(rendered.contains("adam::connection!"));
        assert!(rendered.contains("McpClientConnectionDefinition"));
        assert!(rendered.contains("agent"));
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = linear_setup();
        assert_eq!(integration.kind, "linear");
        assert_eq!(integration.label, "Linear Agent");
        assert_eq!(
            integration.hint,
            Some("Delegate Linear issues and comments")
        );
    }

    #[tokio::test]
    async fn the_default_slug_comes_from_the_agent_directory() {
        let slug = DefaultLinearSetupDeps
            .derive_connector_slug(std::path::Path::new("/tmp/My Agent"))
            .await;
        assert_eq!(slug, "my-agent");
    }
}
