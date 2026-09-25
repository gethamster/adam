//! GitHub App integration setup (eve `setup/integrations/github/setup.ts`).
//!
//! eve provisions a GitHub App through Vercel Connect and writes
//! `agent/channels/github.ts` with `connectGitHubCredentials(uid)`. adam has no
//! connector service: its authorize step collects the GitHub App's id, slug,
//! private key and webhook secret, stores them in the agent's encrypted vault
//! ([`crate::integrations::shared::channel_credentials`]), and writes
//! **`agent/channels/github.rs`** through [`crate::codegen`], which reads them
//! back through `adam::channels::credential("github")`. eve does not validate
//! the App during setup (Connect creates it), so neither does adam. The event
//! picker, the per-event handler wiring and the next steps are eve's.

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::SetupResult;
use crate::ask::{MultiSelectQuestion, Question, SelectOption, ask_as, ask_many_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, ensure_channel_feature, render_channel, write_rendered_file,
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
pub const GITHUB_CHANNEL_RELATIVE_PATH: &str = "agent/channels/github.rs";
/// The `adam` facade feature that builds this channel (`adam::channels::github`).
pub const GITHUB_CHANNEL_FEATURE: &str = "channel-github";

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

/// The provider name the credentials are stored under (`adam::channels::credential("github")`).
pub const GITHUB_CREDENTIAL_PROVIDER: &str = "github";
/// The App id variable (the channel's own fallback).
pub const GITHUB_APP_ID_ENV: &str = "GITHUB_APP_ID";
/// The App private-key (PEM) variable.
pub const GITHUB_APP_PRIVATE_KEY_ENV: &str = "GITHUB_APP_PRIVATE_KEY";
/// The webhook-secret variable.
pub const GITHUB_WEBHOOK_SECRET_ENV: &str = "GITHUB_WEBHOOK_SECRET";
/// The App slug variable (its `@mention` handle).
pub const GITHUB_APP_SLUG_ENV: &str = "GITHUB_APP_SLUG";
/// Where the user creates a GitHub App.
pub const GITHUB_NEW_APP_URL: &str = "https://github.com/settings/apps/new";

/// The App slug (its `@mention` handle), defaulting to the agent's derived slug.
pub fn github_app_slug_question(detected: &str) -> Question {
    Question::text("github-app-slug", "GitHub App slug (its @mention handle)")
        .detected(detected)
        .required(true)
        .validate(|value| {
            value
                .trim()
                .is_empty()
                .then(|| "A GitHub App slug is required.".to_string())
        })
}

/// The App id.
pub fn github_app_id_question() -> Question {
    Question::secret("github-app-id", "GitHub App ID", GITHUB_APP_ID_ENV).required(true)
}

/// The App private key (the downloaded `.pem`'s contents).
pub fn github_app_private_key_question() -> Question {
    Question::secret(
        "github-app-private-key",
        "GitHub App private key (PEM)",
        GITHUB_APP_PRIVATE_KEY_ENV,
    )
    .required(true)
}

/// The App's webhook secret.
pub fn github_webhook_secret_question() -> Question {
    Question::secret(
        "github-webhook-secret",
        "GitHub App webhook secret",
        GITHUB_WEBHOOK_SECRET_ENV,
    )
    .required(true)
}

/// Renders `agent/channels/github.rs` (eve `connectTemplate`): the channel reads the App
/// credentials the setup stored (eve `connectGitHubCredentials(uid)`).
pub fn render_github_channel(bot_name: &str, events: &[GitHubWebhookEvent]) -> SetupResult<String> {
    let read = |env: &str| credential_secret_expr(GITHUB_CREDENTIAL_PROVIDER, env);
    let mut fields = vec![
        ChannelField::new("bot_name", format!("Some({bot_name:?}.into())")),
        ChannelField::new(
            "credentials",
            format!(
                "Some(adam::channels::github::GitHubChannelCredentials {{
        app_id: {},
        private_key: {},
        webhook_secret: {},
        app_slug: {},
        ..Default::default()
    }})",
                read(GITHUB_APP_ID_ENV),
                read(GITHUB_APP_PRIVATE_KEY_ENV),
                read(GITHUB_WEBHOOK_SECRET_ENV),
                read(GITHUB_APP_SLUG_ENV),
            ),
        ),
    ];
    // eve emits an opt-in handler for each selected `issues` / `pull_request` event that
    // dispatches newly opened items; comment events run through the channel's defaults.
    let opened_handler = |event_type: &str| {
        format!(
            "Some(std::sync::Arc::new(|ctx, event: adam::channels::github::{event_type}| {{
        Box::pin(async move {{
            if event.action != \"opened\" {{
                return Ok(None);
            }}
            Ok(Some(adam::channels::github::GitHubInboundResult {{
                auth: Some(adam::channels::github::default_github_auth(&ctx)),
                context: None,
                title: None,
            }}))
        }}) as adam::channels::github::GitHubInboundResultFuture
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
        provider_path: "adam::channels::github".to_string(),
        constructor: "github_channel".to_string(),
        config_type: "adam::channels::github::GitHubChannelConfig".to_string(),
        fields,
        struct_update: true,
        imports: Vec::new(),
        notes: vec![stored_credentials_note(GITHUB_CREDENTIAL_PROVIDER)],
    })
    .map_err(|error| crate::SetupError::message(format!("rendering github channel: {error}")))
}

/// Effects the setup depends on (eve `GitHubSetupDeps`).
#[async_trait]
pub trait GitHubSetupDeps: Send + Sync {
    /// The connector slug the generated module references.
    async fn derive_connector_slug(&self, app_root: &std::path::Path) -> String;
    /// Where the authorize step stores the credentials (eve `provisionConnector`).
    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore>;
}

/// The default effects.
pub struct DefaultGitHubSetupDeps;

#[async_trait]
impl GitHubSetupDeps for DefaultGitHubSetupDeps {
    async fn derive_connector_slug(&self, _app_root: &std::path::Path) -> String {
        "github".to_string()
    }

    fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
        Arc::new(VaultChannelCredentialStore::default())
    }
}

/// eve `GitHubSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHubSetupPlan {
    pub events: Vec<GitHubWebhookEvent>,
    /// The App slug: the bot's `@mention` handle.
    pub slug: String,
    pub app_id: String,
    pub private_key: String,
    pub webhook_secret: String,
    /// The deploy target this setup was resolved against (eve
    /// `prepareGitHubSetup`'s `context.resolveVercelProject("GitHub")`,
    /// stored on the plan as `project`).
    pub resolution: crate::deploy::DeployResolution,
}

/// eve `prepareGitHubSetup`.
pub async fn prepare_github_setup(
    context: &SetupPrepareContext,
    deps: &dyn GitHubSetupDeps,
) -> SetupResult<GitHubSetupPlan> {
    let events =
        ask_many_as::<GitHubWebhookEvent>(context.asker.as_ref(), &github_events_question())
            .await?;
    context.presenter.log().info(&format!(
        "Create a GitHub App ({GITHUB_NEW_APP_URL}) with a webhook secret, subscribe it to the events above, then generate a private key."
    ));
    let derived = deps.derive_connector_slug(&context.app_root).await;
    let slug =
        ask_as::<String>(context.asker.as_ref(), &github_app_slug_question(&derived)).await?;
    let app_id = ask_as::<String>(context.asker.as_ref(), &github_app_id_question()).await?;
    let private_key =
        ask_as::<String>(context.asker.as_ref(), &github_app_private_key_question()).await?;
    let webhook_secret =
        ask_as::<String>(context.asker.as_ref(), &github_webhook_secret_question()).await?;
    let resolution = (context.resolve_deploy_target)("GitHub".to_string()).await?;
    Ok(GitHubSetupPlan {
        events,
        slug: slug.trim().to_string(),
        app_id: app_id.trim().to_string(),
        // A PEM keeps its line breaks; only surrounding whitespace goes.
        private_key: private_key.trim().to_string(),
        webhook_secret: webhook_secret.trim().to_string(),
        resolution,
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
        "The agent's encrypted vault holds the GitHub App credentials; the deployed agent verifies webhooks with the App's webhook secret.",
    );
    store_channel_credentials(
        deps.credential_store().as_ref(),
        context.presenter.as_ref(),
        &context.app_root,
        GITHUB_CREDENTIAL_PROVIDER,
        "GitHub",
        &channel_credentials([
            (GITHUB_APP_ID_ENV, plan.app_id.as_str()),
            (GITHUB_APP_PRIVATE_KEY_ENV, plan.private_key.as_str()),
            (GITHUB_WEBHOOK_SECRET_ENV, plan.webhook_secret.as_str()),
            (GITHUB_APP_SLUG_ENV, plan.slug.as_str()),
        ]),
    )
    .await?;
    context.signal.throw_if_aborted()?;

    let contents = render_github_channel(&plan.slug, &plan.events)?;
    let written = write_rendered_file(
        &context.app_root,
        GITHUB_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_channel_feature(&context.app_root, GITHUB_CHANNEL_FEATURE)?;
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
        "Deploy the agent, set the GitHub App's webhook URL to https://<your-host>/eve/v1/github, then install the App in the organization or account where you want to use it.".to_string(),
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
    fn the_generated_module_reads_the_stored_app_credentials() {
        let rendered = render_github_channel(
            "my-agent",
            &[GitHubWebhookEvent::IssueComment, GitHubWebhookEvent::Issues],
        )
        .expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("adam::channels::github::github_channel"));
        for variable in [
            GITHUB_APP_ID_ENV,
            GITHUB_APP_PRIVATE_KEY_ENV,
            GITHUB_WEBHOOK_SECRET_ENV,
            GITHUB_APP_SLUG_ENV,
        ] {
            assert!(rendered.contains(&format!(
                "adam::channels::credential(\"github\").secret(\"{variable}\").map(Into::into)"
            )));
        }
        assert!(rendered.contains("bot_name: Some(\"my-agent\".into()),"));
        assert!(rendered.contains("on_issue: Some("));
        assert!(!rendered.contains("on_pull_request"));
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn only_the_selected_events_reach_the_generated_module() {
        let rendered =
            render_github_channel("a", &[GitHubWebhookEvent::PullRequest]).expect("render");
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

    // ---- eve `github/setup.test.ts` --------------------------------------------------------

    use crate::env::MapEnv;
    use crate::integrations::shared::channel_credentials::{
        MemoryChannelCredentialStore, test_contexts,
    };
    use crate::integrations::shared::environment::IntegrationSetupEnvironment;

    struct FakeDeps(Arc<MemoryChannelCredentialStore>);

    #[async_trait]
    impl GitHubSetupDeps for FakeDeps {
        async fn derive_connector_slug(&self, _app_root: &std::path::Path) -> String {
            "agent".to_string()
        }
        fn credential_store(&self) -> Arc<dyn ChannelCredentialStore> {
            self.0.clone()
        }
    }

    fn unresolved() -> IntegrationSetupEnvironment {
        IntegrationSetupEnvironment::available(crate::deploy::DeployResolution::Unresolved)
    }

    fn answers() -> Vec<(&'static str, serde_json::Value)> {
        vec![
            (
                "github-events",
                serde_json::json!(["issue_comment", "issues"]),
            ),
            ("github-app-slug", serde_json::json!("agent")),
            ("github-app-id", serde_json::json!("123")),
            (
                "github-app-private-key",
                serde_json::json!(
                    "-----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY-----\n"
                ),
            ),
            ("github-webhook-secret", serde_json::json!("whsec")),
        ]
    }

    #[tokio::test]
    async fn prepares_before_provisioning_and_scaffolding() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let deps = FakeDeps(store.clone());
        let (contexts, _out) = test_contexts(&answers(), MapEnv::new(), unresolved());
        let plan = prepare_github_setup(&contexts.prepare, &deps)
            .await
            .expect("prepare");
        assert_eq!(plan.slug, "agent");
        assert!(store.writes().is_empty());
        let completion = apply_github_setup(plan, &contexts.apply, &deps)
            .await
            .expect("apply");
        assert!(completion.deployment_required);
        let written =
            std::fs::read_to_string(contexts.apply.app_root.join(GITHUB_CHANNEL_RELATIVE_PATH))
                .expect("module written");
        assert!(written.contains("on_issue: Some("));
        assert!(written.contains("bot_name: Some(\"agent\".into()),"));
        let (provider, stored) = &store.writes()[0];
        assert_eq!(provider, "github");
        assert_eq!(
            stored.get(GITHUB_APP_ID_ENV).map(String::as_str),
            Some("123")
        );
        assert_eq!(
            stored.get(GITHUB_APP_SLUG_ENV).map(String::as_str),
            Some("agent")
        );
        assert!(stored[GITHUB_APP_PRIVATE_KEY_ENV].contains("\nabc\n"));
        assert_eq!(
            stored.get(GITHUB_WEBHOOK_SECRET_ENV).map(String::as_str),
            Some("whsec")
        );
    }

    #[tokio::test]
    async fn refuses_missing_input_before_discovery() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let (contexts, _out) = test_contexts(&[], MapEnv::new(), unresolved());
        let error = prepare_github_setup(&contexts.prepare, &FakeDeps(store.clone()))
            .await
            .expect_err("missing events");
        assert!(matches!(error, crate::SetupError::InteractionRequired(_)));
        assert!(store.writes().is_empty());
    }

    #[tokio::test]
    async fn the_answered_slug_becomes_the_bot_name() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let mut answers = answers();
        answers[1] = ("github-app-slug", serde_json::json!("support-bot"));
        let (contexts, _out) = test_contexts(&answers, MapEnv::new(), unresolved());
        let plan = prepare_github_setup(&contexts.prepare, &FakeDeps(store))
            .await
            .expect("prepare");
        assert_eq!(plan.slug, "support-bot");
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
            Arc::new(MapEnv::new()),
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

    /// eve (`setup/integrations/github/setup.test.ts`): "requires a linked project".
    #[tokio::test]
    async fn requires_a_linked_project() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let resolve_deploy_target: crate::integrations::types::ResolveDeployTarget =
            Arc::new(|_kind| Box::pin(async { Err(crate::SetupError::message("eve link")) }));
        let (contexts, _out) = contexts_with_resolver(&answers(), resolve_deploy_target);
        let error = prepare_github_setup(&contexts.prepare, &FakeDeps(store))
            .await
            .expect_err("missing link");
        assert!(error.to_string().contains("eve link"));
    }

    /// eve (`setup/integrations/github/setup.test.ts`): "routes logged-out setup through the
    /// project resolver".
    #[tokio::test]
    async fn routes_logged_out_setup_through_the_project_resolver() {
        let store = Arc::new(MemoryChannelCredentialStore::default());
        let calls: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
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
        let plan = prepare_github_setup(&contexts.prepare, &FakeDeps(store))
            .await
            .expect("prepare");
        assert_eq!(calls.lock().unwrap().as_slice(), ["GitHub".to_string()]);
        assert_eq!(plan.resolution, resolution);
    }
}
