//! GitHub App integration setup (eve `setup/integrations/github/setup.ts`).
//!
//! eve provisions a GitHub App through Vercel Connect and writes
//! `agent/channels/github.ts`. adam provisions the same credential through the
//! `adam-oauth` broker ([`crate::integrations::connector`]) and writes
//! **`agent/channels/github.rs`** through [`crate::codegen`]. The event picker,
//! the per-event handler wiring and the next steps are eve's, unchanged.

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::SetupResult;
use crate::ask::{MultiSelectQuestion, SelectOption, ask_many_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, ensure_provider_dependency, render_channel, write_rendered_file,
};
use crate::connection_connector::{ConnectPrincipalType, ConnectionConnectorDeps};
use crate::integrations::connector::{
    ConnectorRef, ProvisionConnectorInput, provision_connector, unconfigured_connector_deps,
};
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::registry_setup::protocol::RegistrySetupCompletion;

/// The generated module's path inside the agent crate.
pub const GITHUB_CHANNEL_RELATIVE_PATH: &str = "agent/channels/github.rs";
/// The provider crate the scaffolded channel module names.
pub const GITHUB_PROVIDER_CRATE: &str = "adam-channel-github";

/// The webhook events the picker offers (eve `GITHUB_EVENT_OPTIONS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitHubWebhookEvent {
    IssueComment,
    PullRequestReviewComment,
    Issues,
    PullRequest,
}

impl GitHubWebhookEvent {
    pub fn id(self) -> &'static str {
        match self {
            Self::IssueComment => "issue_comment",
            Self::PullRequestReviewComment => "pull_request_review_comment",
            Self::Issues => "issues",
            Self::PullRequest => "pull_request",
        }
    }
}

/// eve `DEFAULT_GITHUB_EVENTS`.
pub const DEFAULT_GITHUB_EVENTS: &[GitHubWebhookEvent] = &[
    GitHubWebhookEvent::IssueComment,
    GitHubWebhookEvent::PullRequestReviewComment,
];

/// eve `githubEventsQuestion`.
pub fn github_events_question() -> MultiSelectQuestion {
    let options = vec![
        SelectOption::new(
            "issue_comment",
            "New issue and PR comments",
            GitHubWebhookEvent::IssueComment,
        )
        .hint("Reply when a new timeline comment includes `@<bot-name>`."),
        SelectOption::new(
            "pull_request_review_comment",
            "New inline PR review comments",
            GitHubWebhookEvent::PullRequestReviewComment,
        )
        .hint("Reply when a new inline review comment includes `@<bot-name>`."),
        SelectOption::new("issues", "New issues", GitHubWebhookEvent::Issues)
            .hint("Add comments to new issues."),
        SelectOption::new("pull_request", "New PRs", GitHubWebhookEvent::PullRequest)
            .hint("Add comments to new pull requests."),
    ];
    MultiSelectQuestion::new(
        "github-events",
        "What should this GitHub App respond to?",
        options,
    )
    .recommended(
        DEFAULT_GITHUB_EVENTS
            .iter()
            .map(|event| serde_json::to_value(event).unwrap_or_default())
            .collect(),
    )
    .required(true)
    .require_selection(true)
}

/// Renders `agent/channels/github.rs` (eve `connectTemplate`).
pub fn render_github_channel(
    uid: &str,
    bot_name: &str,
    events: &[GitHubWebhookEvent],
) -> SetupResult<String> {
    let mut fields = vec![ChannelField::new(
        "bot_name",
        format!("Some({bot_name:?}.into())"),
    )];
    // eve emits an opt-in handler for each selected `issues` / `pull_request` event that
    // dispatches newly opened items; comment events run through the channel's defaults.
    let opened_handler = |event_type: &str| {
        format!(
            "Some(std::sync::Arc::new(|ctx, event: adam_channel_github::{event_type}| {{
        Box::pin(async move {{
            if event.action != \"opened\" {{
                return Ok(None);
            }}
            Ok(Some(adam_channel_github::GitHubInboundResult {{
                auth: Some(adam_channel_github::default_github_auth(&ctx)),
                context: None,
                title: None,
            }}))
        }}) as adam_channel_github::GitHubInboundResultFuture
    }}))"
        )
    };
    if events.contains(&GitHubWebhookEvent::Issues) {
        fields.push(ChannelField::new(
            "on_issue",
            opened_handler("GitHubIssueEvent"),
        ));
    }
    if events.contains(&GitHubWebhookEvent::PullRequest) {
        fields.push(ChannelField::new(
            "on_pull_request",
            opened_handler("GitHubPullRequestEvent"),
        ));
    }
    render_channel(&ChannelCodegen {
        slug: "github".to_string(),
        provider_crate: "adam_channel_github".to_string(),
        constructor: "github_channel".to_string(),
        config_type: "adam_channel_github::GitHubChannelConfig".to_string(),
        fields,
        struct_update: true,
        imports: Vec::new(),
        notes: vec![format!(
            "Credentials are read from the environment; `adam integration setup` authorized broker scope {uid:?}."
        )],
    })
    .map_err(|error| crate::SetupError::message(format!("rendering github channel: {error}")))
}

/// Effects the setup depends on (eve `GitHubSetupDeps`).
#[async_trait]
pub trait GitHubSetupDeps: Send + Sync {
    /// The connector slug the generated module references.
    async fn derive_connector_slug(&self, app_root: &std::path::Path) -> String;
    /// The broker-backed credential step.
    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps>;
}

/// The default effects.
pub struct DefaultGitHubSetupDeps;

#[async_trait]
impl GitHubSetupDeps for DefaultGitHubSetupDeps {
    async fn derive_connector_slug(&self, _app_root: &std::path::Path) -> String {
        "github".to_string()
    }

    fn connector_deps(&self) -> Arc<dyn ConnectionConnectorDeps> {
        // `super::connect` owns the real broker wiring; until a caller injects
        // it, authorizing fails loudly instead of reporting a credential that
        // does not exist.
        unconfigured_connector_deps("GitHub")
    }
}

/// eve `GitHubSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHubSetupPlan {
    pub events: Vec<GitHubWebhookEvent>,
    pub slug: String,
}

/// eve `prepareGitHubSetup`.
pub async fn prepare_github_setup(
    context: &SetupPrepareContext,
    deps: &dyn GitHubSetupDeps,
) -> SetupResult<GitHubSetupPlan> {
    let events =
        ask_many_as::<GitHubWebhookEvent>(context.asker.as_ref(), &github_events_question())
            .await?;
    Ok(GitHubSetupPlan {
        events,
        slug: deps.derive_connector_slug(&context.app_root).await,
    })
}

/// eve `applyGitHubSetup`.
pub async fn apply_github_setup(
    plan: GitHubSetupPlan,
    context: &SetupApplyContext,
    deps: &dyn GitHubSetupDeps,
) -> SetupResult<RegistrySetupCompletion> {
    context.presenter.log().info("GitHub App");
    context.presenter.log().info(
        "The adam OAuth broker holds the GitHub App credential and routes verified webhooks to your deployed agent.",
    );
    let connector: ConnectorRef = provision_connector(
        ProvisionConnectorInput {
            presenter: Arc::clone(&context.presenter),
            project_root: context.project_root.clone(),
            slug: plan.slug.clone(),
            service: "GitHub".to_string(),
            principal_type: ConnectPrincipalType::App,
            signal: context.signal.clone(),
        },
        deps.connector_deps().as_ref(),
    )
    .await?;

    let contents = render_github_channel(&connector.uid, &plan.slug, &plan.events)?;
    let written = write_rendered_file(
        &context.app_root,
        GITHUB_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_provider_dependency(&context.app_root, GITHUB_PROVIDER_CRATE)?;
    report_overwritten_files(
        context.presenter.log(),
        &match written.action {
            crate::codegen::WriteOutcome::Overwritten => {
                vec![written.path.display().to_string()]
            }
            _ => Vec::new(),
        },
    );
    context.presenter.next_steps(&[
        "Deploy the agent, then install the GitHub App in the organization or account where you want to use it.".to_string(),
        format!(
            "Mention @{} in a new issue, pull request, or review comment to invoke the agent. GitHub may not autocomplete or render the token as a linked mention.",
            plan.slug
        ),
    ]);
    Ok(RegistrySetupCompletion {
        facts: Vec::new(),
        deployment_required: true,
    })
}

/// eve `GITHUB_SETUP`.
pub fn github_setup() -> SetupIntegration {
    define_setup_integration::<GitHubSetupPlan, _, _, _, _>(
        "github",
        "GitHub",
        Some("Respond to issues, pull requests, and comments"),
        None,
        |context| async move { prepare_github_setup(&context, &DefaultGitHubSetupDeps).await },
        |plan, context| async move { apply_github_setup(plan, &context, &DefaultGitHubSetupDeps).await },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_event_picker_offers_every_event_and_recommends_the_comment_events() {
        let question = github_events_question();
        let ids: Vec<&str> = question
            .options
            .iter()
            .map(|option| option.id.as_str())
            .collect();
        assert_eq!(
            ids,
            vec![
                "issue_comment",
                "pull_request_review_comment",
                "issues",
                "pull_request"
            ]
        );
        assert!(question.required);
        assert!(question.require_selection);
        assert_eq!(
            question.recommended.expect("recommended").len(),
            DEFAULT_GITHUB_EVENTS.len()
        );
    }

    #[test]
    fn the_generated_module_is_rust_that_names_the_broker_scope() {
        let rendered = render_github_channel(
            "github",
            "my-agent",
            &[GitHubWebhookEvent::IssueComment, GitHubWebhookEvent::Issues],
        )
        .expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("adam_channel_github::github_channel"));
        assert!(rendered.contains("broker scope \"github\""));
        assert!(rendered.contains("bot_name: Some(\"my-agent\".into()),"));
        assert!(rendered.contains("on_issue: Some("));
        assert!(!rendered.contains("on_pull_request"));
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn only_the_selected_events_reach_the_generated_module() {
        let rendered = render_github_channel("github", "a", &[GitHubWebhookEvent::PullRequest])
            .expect("render");
        assert!(rendered.contains("on_pull_request: Some("));
        assert!(rendered.contains("GitHubPullRequestEvent"));
        assert!(!rendered.contains("on_issue"));
    }

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = github_setup();
        assert_eq!(integration.kind, "github");
        assert_eq!(integration.label, "GitHub");
        assert_eq!(
            integration.hint,
            Some("Respond to issues, pull requests, and comments")
        );
    }

    #[tokio::test]
    async fn an_unwired_broker_fails_the_apply_instead_of_writing_a_module() {
        let deps = DefaultGitHubSetupDeps;
        assert!(
            deps.connector_deps()
                .authorize(
                    &crate::connection_connector::SetupConnectionConnectorOptions {
                        presenter: Arc::new(
                            crate::integrations::shared::ui::SetupPresenterImpl::new(
                                Arc::new(crate::prompter::HeadlessPrompter::stdout()),
                                None
                            )
                        ),
                        project_root: std::path::PathBuf::from("."),
                        slug: "github".to_string(),
                        service: "GitHub".to_string(),
                        principal_type: ConnectPrincipalType::App,
                        signal: crate::step::Signal::none(),
                    }
                )
                .await
                .is_err()
        );
    }
}
