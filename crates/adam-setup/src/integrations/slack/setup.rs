//! Slack integration setup (eve `setup/integrations/slack/setup.ts`).
//!
//! eve offers "Vercel Connect" or "portable credentials", because Vercel Connect is eve's only
//! way to provision a managed Slack app. adam's replacement broker
//! ([`crate::slack::slackbot::provision_slackbot`]) *is* the managed path — it creates the app
//! from a manifest and drives the workspace-install poll directly against Slack — so this module
//! offers the same choice with the managed path renamed "Create a managed Slack app" and reached
//! through `provision_slackbot` instead of `vercel connect create slack`.
//!
//! eve's `ensureChannel` (Next.js/JS scaffolding, `setup/scaffold/update/channels.ts`) has no
//! adam equivalent in this module group (see `web/setup.rs`'s module doc for why); this module
//! writes `agent/channels/slack.rs` itself through [`crate::codegen`], calling the real
//! `adam_channel_slack::slack_channel(SlackChannelConfig::default())` entry point, whose
//! `SlackChannelCredentials` already falls back to the `SLACK_BOT_TOKEN`/`SLACK_SIGNING_SECRET`
//! environment variables — so the "portable credentials" path needs nothing more from this
//! module than telling the user to set them.
//!
//! eve's `chooseConnector` inspects Vercel Connect's account-wide connector directory during
//! `prepare` and bakes the answer into the plan, so `apply`'s `selectConnector` callback just
//! replays it (`async () => plan.connector`) instead of asking again. `choose_slack_app` is
//! that same choice, ported onto adam's local vault record
//! ([`crate::slack::connect_lifecycle::find_slack_app`], per `slack/slackbot.rs`'s module doc);
//! [`prepare_slack_setup`] runs it when given a vault (a caller with broker access, the same one
//! [`apply_managed_slack_setup`] needs) and stores the answer on [`SlackSetupPlan::Managed`],
//! which [`apply_managed_slack_setup`] threads into [`crate::slack::ProvisionSlackbotOptions::select_app`]
//! as a callback that only ever replays it — never asks interactively during `apply`, exactly
//! mirroring eve's split. The registry-driven [`slack_setup`] path has no vault to give
//! `prepare_slack_setup` (see its own doc), so it leaves `app_choice` `None`, which preserves
//! `provision_slackbot`'s own auto-selection of the preferred (or first) locally-tracked app —
//! unchanged from before this choice existed.

use std::sync::Arc;

use adam_oauth::TokenVault;
use futures::future::BoxFuture;

use crate::SetupResult;
use crate::ask::{Asker, Question, SelectOption, ask_as};
use crate::codegen::{WriteOutcome, ensure_provider_dependency, write_rendered_file};
use crate::connect_provisioning::webhook_trigger_url;
use crate::deploy::DeployResolution;
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{
    SetupApplyContext, SetupIntegration, SetupPrepareContext, define_setup_integration,
};
use crate::registry_setup::protocol::{
    RegistrySetupCompletion, RegistrySetupFact, RegistrySetupFactKind,
};
use crate::slack::{
    ProvisionSlackbotOptions, ProvisionSlackbotResult, SlackAppLookup, SlackAppRef,
    SlackAppSelection, SlackbotProvisionDeps, find_slack_app,
};

pub const SLACK_CHANNEL_RELATIVE_PATH: &str = "agent/channels/slack.rs";
/// The provider crate the scaffolded channel module names.
pub const SLACK_PROVIDER_CRATE: &str = "adam-channel-slack";
const SLACK_TRIGGER_PATH: &str = "/eve/v1/slack";
const CREATE_SLACK_APP_OPTION_ID: &str = "create";

/// eve `SlackSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlackSetupPlan {
    /// eve `{ credentials: "environment" }`.
    Environment { slug: String },
    /// eve `{ credentials: "vercel-connect" }`, renamed: adam provisions a managed app directly.
    Managed {
        slug: String,
        /// `choose_slack_app`'s answer, pre-resolved during `prepare` (eve `plan.connector`);
        /// `None` when `prepare` had no vault to inspect for existing apps.
        app_choice: Option<SlackAppSelection>,
    },
}

fn default_slug(resolution: &DeployResolution) -> String {
    resolution.name().unwrap_or("agent").to_string()
}

/// Lets the user pick among locally-tracked Slack apps for this slug, or force a fresh one
/// (eve `chooseConnector`). An empty `apps` always answers `Create` without asking, exactly as
/// eve returns `"create"` without a prompt when Vercel Connect lists no connectors.
async fn choose_slack_app(
    asker: &dyn Asker,
    apps: &[SlackAppRef],
    preferred: Option<&SlackAppRef>,
) -> SetupResult<SlackAppSelection> {
    if apps.is_empty() {
        return Ok(SlackAppSelection::Create);
    }
    let mut options: Vec<SelectOption> = apps
        .iter()
        .map(|app| {
            let option = SelectOption::id_valued(&app.app_id, format!("Use {}", app.app_id));
            if preferred.is_some_and(|preferred| preferred.app_id == app.app_id) {
                option.hint("Matches this agent")
            } else {
                option
            }
        })
        .collect();
    options.push(SelectOption::id_valued(
        CREATE_SLACK_APP_OPTION_ID,
        "Create a new Slack app",
    ));
    let recommended = preferred
        .or_else(|| apps.first())
        .map(|app| app.app_id.clone())
        .unwrap_or_else(|| CREATE_SLACK_APP_OPTION_ID.to_string());

    let choice = ask_as::<String>(
        asker,
        &Question::select(
            "slack-app",
            "Which Slack app would you like to use?",
            options,
        )
        .recommended(serde_json::json!(recommended))
        .required(true),
    )
    .await?;

    Ok(if choice == CREATE_SLACK_APP_OPTION_ID {
        SlackAppSelection::Create
    } else {
        apps.iter()
            .find(|app| app.app_id == choice)
            .cloned()
            .map(SlackAppSelection::Use)
            .unwrap_or(SlackAppSelection::Create)
    })
}

/// eve `prepareSlackSetup`. `vault` is `Some` only for a caller that also owns the
/// [`SlackbotProvisionDeps`] `apply_managed_slack_setup` will need — the same requirement that
/// module's doc already states; the registry-driven [`slack_setup`] path passes `None`.
pub async fn prepare_slack_setup(
    context: &SetupPrepareContext,
    vault: Option<&Arc<TokenVault>>,
) -> SetupResult<SlackSetupPlan> {
    let credentials = ask_as::<String>(
        &*context.asker,
        &Question::select(
            "slack-credentials",
            "How would you like to configure Slack?",
            vec![
                SelectOption::new("managed", "Create a managed Slack app", "managed"),
                SelectOption::new("environment", "Use portable credentials", "environment"),
            ],
        )
        .recommended(serde_json::json!("managed")),
    )
    .await?;

    let resolution = (context.resolve_deploy_target)("Slack".to_string()).await?;
    let slug = default_slug(&resolution);
    if credentials == "environment" {
        return Ok(SlackSetupPlan::Environment { slug });
    }

    let app_choice = match vault {
        None => None,
        Some(vault) => {
            let expected_app_id = format!("slack/{slug}");
            match find_slack_app(vault, &slug, Some(&expected_app_id)).await? {
                SlackAppLookup::NotFound => Some(SlackAppSelection::Create),
                SlackAppLookup::Found { apps, preferred } => {
                    Some(choose_slack_app(&*context.asker, &apps, preferred.as_ref()).await?)
                }
            }
        }
    };
    Ok(SlackSetupPlan::Managed { slug, app_choice })
}

/// Renders `agent/channels/slack.rs`.
pub fn render_slack_channel() -> String {
    "//! Channel: slack.\n//!\n\
     //! Generated by `adam-setup`'s Slack integration setup\n\
     //! (`crates/adam-setup/src/integrations/slack/setup.rs`, porting eve's\n\
     //! `setup/integrations/slack/setup.ts`). Edit freely; this file is only ever regenerated on\n\
     //! request.\n\
     adam::export!(adam_channel_slack::slack_channel::slack_channel(\n    \
     adam_channel_slack::slack_channel::SlackChannelConfig::default(),\n\
     )\n\
     .into_export());\n"
        .to_string()
}

fn write_slack_channel(project_root: &std::path::Path, force: bool) -> SetupResult<Vec<String>> {
    let written = write_rendered_file(
        project_root,
        SLACK_CHANNEL_RELATIVE_PATH,
        &render_slack_channel(),
        force,
    )?;
    ensure_provider_dependency(project_root, SLACK_PROVIDER_CRATE)?;
    Ok(match written.action {
        WriteOutcome::Overwritten => vec![written.path.display().to_string()],
        _ => Vec::new(),
    })
}

/// eve `applySlackSetup`'s `credentials: "environment"` branch.
fn apply_environment_slack_setup(
    context: &SetupApplyContext,
) -> SetupResult<RegistrySetupCompletion> {
    let overwritten = write_slack_channel(&context.app_root, context.force)?;
    report_overwritten_files(context.presenter.log(), &overwritten);
    context.presenter.log().success("Scaffolded channel: slack");
    context.presenter.next_steps(&[
        "Set SLACK_BOT_TOKEN and SLACK_SIGNING_SECRET in .env.local.".to_string(),
        format!("Configure your Slack app to send events to {SLACK_TRIGGER_PATH} on your public agent URL."),
    ]);
    Ok(RegistrySetupCompletion {
        facts: Vec::new(),
        deployment_required: true,
    })
}

/// eve `applySlackSetup`'s `credentials: "vercel-connect"` branch. `app_choice` is
/// [`SlackSetupPlan::Managed::app_choice`], threaded into [`ProvisionSlackbotOptions::select_app`]
/// as a callback that only ever replays it (eve `selectConnector: async () => plan.connector`) —
/// `apply` never asks interactively; [`prepare_slack_setup`] already did, or there was no vault
/// to ask about, in which case `provision_slackbot` falls back to its own auto-selection.
pub async fn apply_managed_slack_setup(
    slug: &str,
    app_choice: Option<SlackAppSelection>,
    context: &SetupApplyContext,
    deps: &Arc<SlackbotProvisionDeps>,
) -> SetupResult<RegistrySetupCompletion> {
    let resolution = crate::project_resolution::detect_deploy_resolution(
        &context.project_root,
        &crate::project_resolution::DeployOperationOptions {
            signal: context.signal.clone(),
            ..Default::default()
        },
    )
    .await?;

    let select_app: Option<crate::slack::SelectAppFn> = app_choice.map(|choice| {
        Arc::new(
            move |_apps: Vec<SlackAppRef>, _preferred: Option<SlackAppRef>| {
                let choice = choice.clone();
                Box::pin(async move { Ok(choice) })
                    as BoxFuture<'static, SetupResult<SlackAppSelection>>
            },
        ) as crate::slack::SelectAppFn
    });

    let result = crate::slack::provision_slackbot(
        context.presenter.log(),
        slug,
        &resolution,
        deps,
        ProvisionSlackbotOptions {
            signal: context.signal.clone(),
            select_app,
            ..Default::default()
        },
    )
    .await?;
    context.signal.throw_if_aborted()?;

    let ProvisionSlackbotResult::Attached {
        app_id, chat_url, ..
    } = result
    else {
        return Err(crate::error::SetupError::message(format!(
            "Slack app could not be attached ({result:?}). Slack channel was not added."
        )));
    };

    let overwritten = write_slack_channel(&context.app_root, context.force)?;
    report_overwritten_files(context.presenter.log(), &overwritten);
    context.presenter.log().success("Scaffolded channel: slack");

    let _ = webhook_trigger_url(&resolution, SLACK_TRIGGER_PATH);
    let facts = match chat_url {
        Some(url) => vec![RegistrySetupFact {
            label: "Agent Slack DM".to_string(),
            value: url,
            kind: Some(RegistrySetupFactKind::Url),
        }],
        None => Vec::new(),
    };
    let _ = app_id;
    Ok(RegistrySetupCompletion {
        facts,
        deployment_required: true,
    })
}

/// eve `SLACK_SETUP`. The managed path needs a caller-supplied
/// [`SlackbotProvisionDeps`] (the Slack app manifest and configuration token are secrets this
/// crate does not own); [`slack_setup`] wires the portable-credentials path, which needs none.
pub fn slack_setup() -> SetupIntegration {
    define_setup_integration::<SlackSetupPlan, _, _, _, _>(
        "slack",
        "Slack",
        Some("Slack app mentions and DMs"),
        None,
        |context| async move { prepare_slack_setup(&context, None).await },
        |plan, context| async move {
            match plan {
                SlackSetupPlan::Environment { .. } => apply_environment_slack_setup(&context),
                SlackSetupPlan::Managed { .. } => Err(crate::error::SetupError::message(
                    "Slack managed-app setup needs a broker-backed SlackbotProvisionDeps; call \
                     `apply_managed_slack_setup` directly with one instead of the registry default.",
                )),
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::{headless_asker, with_answers};
    use crate::env::MapEnv;
    use crate::integrations::shared::environment::IntegrationSetupEnvironment;
    use crate::integrations::shared::ui::{CreateSetupContextsInput, create_setup_contexts};
    use crate::prompter::PlainPrompter;
    use crate::step::Signal;
    use std::collections::BTreeMap;

    fn contexts(
        answers: BTreeMap<String, serde_json::Value>,
    ) -> crate::integrations::types::SetupContexts {
        let dir = tempfile::tempdir().expect("tempdir");
        let app_root = dir.keep();
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let asker = with_answers(headless_asker(), answers, Arc::new(MapEnv::new()));
        create_setup_contexts(CreateSetupContextsInput {
            app_root,
            project_root: None,
            asker,
            environment: IntegrationSetupEnvironment::available(DeployResolution::Linked {
                target: crate::deploy::DeployTargetKind::Docker,
                name: "acme-agent".to_string(),
            }),
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(|_kind| {
                Box::pin(async {
                    Ok(DeployResolution::Linked {
                        target: crate::deploy::DeployTargetKind::Docker,
                        name: "acme-agent".to_string(),
                    })
                })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        })
    }

    #[tokio::test]
    async fn prepares_an_environment_plan_when_chosen() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "slack-credentials".to_string(),
            serde_json::json!("environment"),
        );
        let contexts = contexts(answers);
        let plan = prepare_slack_setup(&contexts.prepare, None)
            .await
            .expect("prepares");
        assert_eq!(
            plan,
            SlackSetupPlan::Environment {
                slug: "acme-agent".to_string()
            }
        );
    }

    #[tokio::test]
    async fn prepares_a_managed_plan_by_default() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "slack-credentials".to_string(),
            serde_json::json!("managed"),
        );
        let contexts = contexts(answers);
        let plan = prepare_slack_setup(&contexts.prepare, None)
            .await
            .expect("prepares");
        assert_eq!(
            plan,
            SlackSetupPlan::Managed {
                slug: "acme-agent".to_string(),
                app_choice: None,
            }
        );
    }

    #[tokio::test]
    async fn applies_the_environment_plan_by_writing_the_channel_file() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "slack-credentials".to_string(),
            serde_json::json!("environment"),
        );
        let contexts = contexts(answers);
        let plan = prepare_slack_setup(&contexts.prepare, None)
            .await
            .expect("prepares");
        let completion = apply_environment_slack_setup(&contexts.apply).expect("applies");
        assert!(completion.deployment_required);
        assert!(
            contexts
                .apply
                .app_root
                .join(SLACK_CHANNEL_RELATIVE_PATH)
                .exists()
        );
        let _ = plan;
    }

    #[test]
    fn registers_with_the_expected_kind_and_label() {
        let integration = slack_setup();
        assert_eq!(integration.kind, "slack");
        assert_eq!(integration.label, "Slack");
    }

    async fn vault() -> Arc<TokenVault> {
        use adam_oauth::VaultKey;
        Arc::new(TokenVault::new(
            adam_oauth::open_in_memory().await.expect("db"),
            VaultKey::derive("test-secret"),
        ))
    }

    #[tokio::test]
    async fn prepare_skips_the_app_choice_without_a_vault() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "slack-credentials".to_string(),
            serde_json::json!("managed"),
        );
        let contexts = contexts(answers);
        let plan = prepare_slack_setup(&contexts.prepare, None)
            .await
            .expect("prepares");
        assert_eq!(
            plan,
            SlackSetupPlan::Managed {
                slug: "acme-agent".to_string(),
                app_choice: None,
            }
        );
    }

    #[tokio::test]
    async fn prepare_auto_creates_when_the_vault_has_no_tracked_app() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "slack-credentials".to_string(),
            serde_json::json!("managed"),
        );
        let contexts = contexts(answers);
        let vault = vault().await;
        let plan = prepare_slack_setup(&contexts.prepare, Some(&vault))
            .await
            .expect("prepares");
        assert_eq!(
            plan,
            SlackSetupPlan::Managed {
                slug: "acme-agent".to_string(),
                app_choice: Some(SlackAppSelection::Create),
            }
        );
    }

    #[tokio::test]
    async fn prepare_asks_which_tracked_app_to_use_and_records_the_choice() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "slack-credentials".to_string(),
            serde_json::json!("managed"),
        );
        answers.insert(
            "slack-app".to_string(),
            serde_json::json!("slack/acme-agent"),
        );
        let contexts = contexts(answers);
        let vault = vault().await;
        crate::slack::connect_lifecycle::remember_local_slack_app(
            &vault,
            "acme-agent",
            &SlackAppRef::new("slack/acme-agent", 1),
            0,
        )
        .await
        .expect("stored");

        let plan = prepare_slack_setup(&contexts.prepare, Some(&vault))
            .await
            .expect("prepares");
        assert_eq!(
            plan,
            SlackSetupPlan::Managed {
                slug: "acme-agent".to_string(),
                app_choice: Some(SlackAppSelection::Use(SlackAppRef::new(
                    "slack/acme-agent",
                    1
                ))),
            }
        );
    }

    #[tokio::test]
    async fn prepare_honors_a_forced_create_over_a_tracked_app() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "slack-credentials".to_string(),
            serde_json::json!("managed"),
        );
        answers.insert(
            "slack-app".to_string(),
            serde_json::json!(CREATE_SLACK_APP_OPTION_ID),
        );
        let contexts = contexts(answers);
        let vault = vault().await;
        crate::slack::connect_lifecycle::remember_local_slack_app(
            &vault,
            "acme-agent",
            &SlackAppRef::new("slack/acme-agent", 1),
            0,
        )
        .await
        .expect("stored");

        let plan = prepare_slack_setup(&contexts.prepare, Some(&vault))
            .await
            .expect("prepares");
        assert_eq!(
            plan,
            SlackSetupPlan::Managed {
                slug: "acme-agent".to_string(),
                app_choice: Some(SlackAppSelection::Create),
            }
        );
    }

    #[tokio::test]
    async fn apply_managed_replays_the_prepared_app_choice_without_asking() {
        // `apply`'s `select_app` callback must answer with `app_choice` alone, never touch the
        // asker: build it exactly as `apply_managed_slack_setup` does and call it directly with
        // arguments a real lookup would never actually return, to prove it ignores them.
        let choice = SlackAppSelection::Use(SlackAppRef::new("slack/from-prepare", 7));
        let select_app: crate::slack::SelectAppFn = Arc::new(
            move |_apps: Vec<SlackAppRef>, _preferred: Option<SlackAppRef>| {
                let choice = choice.clone();
                Box::pin(async move { Ok(choice) })
                    as BoxFuture<'static, SetupResult<SlackAppSelection>>
            },
        );
        let answered = select_app(Vec::new(), None).await.expect("replays");
        assert_eq!(
            answered,
            SlackAppSelection::Use(SlackAppRef::new("slack/from-prepare", 7))
        );
    }
}
