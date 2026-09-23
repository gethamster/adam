//! Creates or reuses a Slack app and wires it to this agent (eve `setup/slackbot.ts`).
//!
//! eve's version races a `vercel connect create slack` subprocess (and its
//! own connector-detail polling) against an interactive prompt, because a
//! parked CLI subprocess is the thing an interactive "Cancel"/"Try again"
//! must interrupt. adam has no subprocess: [`crate::slack::connect_create`]
//! creates the app with one synchronous HTTP call, so the only work worth
//! racing an interactive choice against is the workspace-install poll below,
//! which this module still runs with eve's exact five-minute deadline and
//! three-second interval.
//!
//! eve interrupts a parked subprocess by aborting its own private
//! `AbortController`, merged with the outer signal via `AbortSignal.any`, and
//! then awaits the interrupted work to a settled state so an app created
//! mid-flight is still observed and removed. adam's [`crate::step::Signal`]
//! is a polled flag with no "any of N signals" composition, so the same
//! shape is built directly: each interactive attempt runs on its own private
//! `Signal::new()` pair (not the caller's), `tokio::spawn`ed so losing the
//! race does not simply stop polling it (a bare `tokio::select!` branch drop
//! would abandon the future rather than let it settle); the losing choice
//! branch calls the private `Aborter` and then awaits the `JoinHandle`,
//! exactly mirroring eve's abort-then-await. One gap this leaves, documented
//! rather than silently papered over: the outer `options.signal` aborting
//! *during* an interactive race is not forwarded into the spawned attempt
//! (there is no primitive here to wake a `select!` on that event); the race
//! still ends promptly because [`crate::cli::channel_setup_prompter`]'s
//! prompt is itself how a user-visible cancellation reaches this code.
//!
//! adam also has no Vercel Connect account-wide connector listing, so
//! "existing" is resolved against [`crate::slack::connect_lifecycle`]'s local
//! vault record instead of a server query; the "never create a second app
//! when the lookup failed" guard eve enforces through a Vercel API failure is
//! enforced here through the same vault, since a local-record read failing is
//! this world's equivalent of an inventory the caller cannot trust.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::Value;

use crate::SetupResult;
use crate::cli::channel_setup_prompter::{
    ChannelSetupAction, ChannelSetupAwaitChoice, ChannelSetupChoiceOptions, ChannelSetupLog,
};
use crate::deploy::DeployResolution;
use crate::env::Clock;
use crate::step::Signal;

use adam_oauth::TokenVault;

use crate::slack::ProvisionSlackbotResult;
pub use crate::slack::connect::{
    SlackAppDetails, SlackAppRef, SlackWorkspaceConnection, parse_created_slack_app,
    parse_slack_app_details, pick_slack_app,
};
use crate::slack::connect_create::{SlackAppCreateDeps, SlackAppCreateResult, create_slack_app};
use crate::slack::connect_lifecycle::{
    SlackAppAttachmentResult, SlackAppCleanupResult, SlackAppDeleteDeps, SlackAppLookup,
    SlackManifestUpdateDeps, attach_slack_app, cleanup_created_attempt, detach_slack_app,
    find_slack_app, remember_local_slack_app,
};

/// Existing apps precede the browser install flow, so their installation is
/// polled for up to five minutes (eve's identical `WORKSPACE_POLL_TIMEOUT_MS`).
const WORKSPACE_POLL_TIMEOUT_MS: i64 = 5 * 60_000;
const WORKSPACE_POLL_INTERVAL_MS: i64 = 3_000;

/// Checks, once, whether `app` has been installed into a workspace yet (eve's
/// `fetchSlackWorkspace`, generalized to an injected seam: whether adam holds
/// an installation record for this app id depends on whichever component
/// receives Slack's OAuth redirect and writes the resulting bot token to the
/// vault — that piece lives outside `adam-setup`, most likely the OAuth
/// broker's own callback route, so this module only ever reads the record,
/// never the transport that fills it in).
pub type CheckSlackInstallation = Arc<
    dyn Fn(SlackAppRef) -> BoxFuture<'static, SetupResult<Option<SlackAppDetails>>> + Send + Sync,
>;

/// Waits `duration`, honoring `signal` (eve's injectable `delay`). Production
/// use goes through [`real_delay`].
pub type Delay = Arc<dyn Fn(Duration, Signal) -> BoxFuture<'static, SetupResult<()>> + Send + Sync>;

/// The real delay: this is the one call site every poll loop in this module
/// routes through, so the workspace-install and app-lookup polls obey the
/// workspace's `tokio::time::sleep` ban everywhere except here.
#[allow(
    clippy::disallowed_methods,
    reason = "the injected Delay seam's production implementation must actually sleep; every poll loop in this module is required to call through it rather than sleeping directly"
)]
pub fn real_delay(duration: Duration, signal: Signal) -> BoxFuture<'static, SetupResult<()>> {
    Box::pin(async move {
        tokio::time::sleep(duration).await;
        signal.throw_if_aborted()
    })
}

/// Patches the app id recorded in `agent/channels/slack.rs` (eve
/// `updateSlackChannelConnectorUid`, via `#setup/scaffold/update/update-slack-channel.js`).
/// The real implementation is
/// `crate::scaffold::update::update_slack_channel::update_slack_channel_app_id`; it is taken
/// as an injected seam here (rather than called directly) so this module stays free of a
/// dependency edge onto `crate::scaffold::update`. Returns whether the patch succeeded.
pub type PatchSlackChannelAppId =
    Arc<dyn Fn(&Path, &str) -> BoxFuture<'static, SetupResult<bool>> + Send + Sync>;

/// Everything [`provision_slackbot`] needs beyond the prompter/log (eve
/// `SlackbotProvisionDeps`). `Arc`-wrapped by the caller so an interactive
/// attempt can be `tokio::spawn`ed (see the module doc).
pub struct SlackbotProvisionDeps {
    pub vault: Arc<TokenVault>,
    pub create: Arc<dyn SlackAppCreateDeps>,
    pub manifest_update: Arc<dyn SlackManifestUpdateDeps>,
    pub delete: Arc<dyn SlackAppDeleteDeps>,
    pub check_installation: CheckSlackInstallation,
    pub clock: Arc<dyn Clock>,
    pub delay: Delay,
    /// The Slack app manifest to create/update with, and the configuration
    /// token authorizing manifest calls. Building the manifest (from the
    /// scaffold's channel definition) is not this module's job; it is handed
    /// the finished document.
    pub manifest: Value,
    pub config_token: String,
}

/// What to do about an app already tracked locally for this slug (eve
/// `SlackConnectorSelection`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlackAppSelection {
    Use(SlackAppRef),
    Create,
}

/// Chooses a locally-tracked app or requests a new one (eve's inline
/// `selectConnector` callback type, named here so it can appear in a public
/// field without a `clippy::type_complexity` allow at every call site).
#[allow(clippy::type_complexity)]
pub type SelectAppFn = Arc<
    dyn Fn(
            Vec<SlackAppRef>,
            Option<SlackAppRef>,
        ) -> BoxFuture<'static, SetupResult<SlackAppSelection>>
        + Send
        + Sync,
>;

/// Options accepted by [`provision_slackbot`] (eve `ProvisionSlackbotOptions`).
pub struct ProvisionSlackbotOptions {
    pub signal: Signal,
    /// Chooses a locally-tracked app or requests a new one; `None` keeps the
    /// preferred (or first) locally-tracked app automatically.
    pub select_app: Option<SelectAppFn>,
    /// Concurrent retry/cancel controls supplied by an interactive prompter.
    pub await_choice: Option<ChannelSetupAwaitChoice>,
}

impl Default for ProvisionSlackbotOptions {
    fn default() -> Self {
        Self {
            signal: Signal::none(),
            select_app: None,
            await_choice: None,
        }
    }
}

/// Terminal result of polling for a workspace install.
enum WorkspacePoll {
    Connected(SlackAppDetails),
    TimedOut,
    /// The installation check itself failed, so the workspace state is
    /// unknown (eve's `{ state: "failed" }` poll result).
    Failed(String),
}

/// Runs `task` behind a transient phase spinner when this attempt owns the
/// log (eve's `phase` seam); a spawned interactive attempt runs it bare.
async fn phase<T, F>(log: Option<&ChannelSetupLog<'_>>, message: &str, task: F) -> SetupResult<T>
where
    F: std::future::Future<Output = SetupResult<T>>,
{
    match log {
        Some(log) => crate::cli::channel_setup_prompter::with_phase(log, message, None, task).await,
        None => task.await,
    }
}

async fn poll_slack_workspace(
    deps: &SlackbotProvisionDeps,
    app: &SlackAppRef,
    signal: &Signal,
) -> SetupResult<WorkspacePoll> {
    let deadline = deps.clock.now() + chrono::Duration::milliseconds(WORKSPACE_POLL_TIMEOUT_MS);
    loop {
        signal.throw_if_aborted()?;
        if deps.clock.now() >= deadline {
            return Ok(WorkspacePoll::TimedOut);
        }
        match (deps.check_installation)(app.clone()).await {
            Ok(Some(details)) => return Ok(WorkspacePoll::Connected(details)),
            Ok(None) => {}
            Err(error) => {
                signal.throw_if_aborted()?;
                if error.is_cancellation() {
                    return Err(error);
                }
                return Ok(WorkspacePoll::Failed(error.to_string()));
            }
        }
        signal.throw_if_aborted()?;
        let remaining = deadline - deps.clock.now();
        if remaining <= chrono::Duration::zero() {
            return Ok(WorkspacePoll::TimedOut);
        }
        let wait = remaining
            .num_milliseconds()
            .clamp(0, WORKSPACE_POLL_INTERVAL_MS) as u64;
        (deps.delay)(Duration::from_millis(wait), signal.clone()).await?;
    }
}

/// What one create/reuse -> workspace -> attach attempt settled on (eve `AttemptOutcome`).
enum AttemptOutcome {
    Attached {
        app: SlackAppRef,
        workspace: Option<SlackWorkspaceConnection>,
    },
    CreateFailed,
    DetachFailed {
        app: SlackAppRef,
    },
    AttachFailed {
        app: SlackAppRef,
    },
    TimedOut {
        app: SlackAppRef,
    },
    /// The installation check failed; the app is left in place.
    Failed {
        app: SlackAppRef,
        message: String,
    },
}

enum AttemptSource {
    Existing(SlackAppRef),
    New,
}

/// Runs one provisioning attempt end to end (eve `runAttempt`). Takes owned /
/// `Arc`-shared arguments throughout, not borrows, so it can run either
/// in-line or `tokio::spawn`ed for an interactive race (see the module doc).
/// A fresh app's id lands in `created_slot` the instant it exists, mirroring
/// eve's `onCreated` firing early enough that an aborted attempt still knows
/// exactly what to remove.
#[allow(clippy::too_many_arguments)]
async fn run_attempt(
    deps: Arc<SlackbotProvisionDeps>,
    slug: String,
    source: AttemptSource,
    resolution: DeployResolution,
    signal: Signal,
    now_ms: u64,
    created_slot: Arc<Mutex<Option<SlackAppRef>>>,
    phases: Option<&ChannelSetupLog<'_>>,
) -> SetupResult<AttemptOutcome> {
    let (app, poll) = match source {
        AttemptSource::Existing(app) => {
            signal.throw_if_aborted()?;
            let poll = phase(
                phases,
                "Waiting for the Slack workspace connection...",
                poll_slack_workspace(&deps, &app, &signal),
            )
            .await?;
            (app, poll)
        }
        AttemptSource::New => {
            let created = phase(phases, "Waiting for Slack setup to finish...", async {
                let app = match create_slack_app(
                    deps.create.as_ref(),
                    &deps.manifest,
                    &deps.config_token,
                    now_ms,
                )
                .await?
                {
                    SlackAppCreateResult::Failed { .. } => return Ok(None),
                    SlackAppCreateResult::Created(app) => {
                        remember_local_slack_app(&deps.vault, &slug, &app, now_ms).await?;
                        *created_slot
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(app.clone());
                        app
                    }
                };
                signal.throw_if_aborted()?;
                let poll = poll_slack_workspace(&deps, &app, &signal).await?;
                Ok(Some((app, poll)))
            })
            .await?;
            let Some(created) = created else {
                return Ok(AttemptOutcome::CreateFailed);
            };
            created
        }
    };
    let workspace = match poll {
        WorkspacePoll::TimedOut => return Ok(AttemptOutcome::TimedOut { app }),
        WorkspacePoll::Failed(message) => return Ok(AttemptOutcome::Failed { app, message }),
        WorkspacePoll::Connected(details) => details.workspace,
    };

    phase(
        phases,
        "Configuring Slack event delivery for this agent...",
        async {
            let detach = detach_slack_app(
                deps.manifest_update.as_ref(),
                &app.app_id,
                &deps.manifest,
                &deps.config_token,
            )
            .await?;
            if detach != SlackAppAttachmentResult::Attached {
                return Ok(AttemptOutcome::DetachFailed { app: app.clone() });
            }
            signal.throw_if_aborted()?;
            let attach = attach_slack_app(
                deps.manifest_update.as_ref(),
                &app.app_id,
                &deps.manifest,
                &deps.config_token,
                &resolution,
            )
            .await?;
            if attach != SlackAppAttachmentResult::Attached {
                return Ok(AttemptOutcome::AttachFailed { app: app.clone() });
            }
            Ok(AttemptOutcome::Attached {
                app: app.clone(),
                workspace: workspace.clone(),
            })
        },
    )
    .await
}

async fn cleanup(
    log: &ChannelSetupLog<'_>,
    deps: &SlackbotProvisionDeps,
    slug: &str,
    created: Option<&SlackAppRef>,
    now_ms: u64,
) -> SetupResult<SlackAppCleanupResult> {
    cleanup_created_attempt(
        log,
        deps.delete.as_ref(),
        &deps.vault,
        slug,
        &deps.config_token,
        created,
        now_ms,
    )
    .await
}

fn cleanup_failure_result(app_ids: Vec<String>) -> ProvisionSlackbotResult {
    ProvisionSlackbotResult::CleanupFailed { app_ids }
}

/// Folds one attempt's outcome into the public result, cleaning up an
/// abandoned new attempt when the outcome is terminal (eve `finishOutcome`).
async fn finish_outcome(
    log: &ChannelSetupLog<'_>,
    deps: &SlackbotProvisionDeps,
    slug: &str,
    outcome: AttemptOutcome,
    attempt_created: bool,
    created: Option<&SlackAppRef>,
    now_ms: u64,
) -> SetupResult<ProvisionSlackbotResult> {
    match outcome {
        AttemptOutcome::CreateFailed => {
            if attempt_created
                && let SlackAppCleanupResult::Failed { app_ids } =
                    cleanup(log, deps, slug, created, now_ms).await?
            {
                return Ok(cleanup_failure_result(app_ids));
            }
            Ok(ProvisionSlackbotResult::CreateFailed)
        }
        AttemptOutcome::DetachFailed { app } => {
            log.warning(&format!(
                "Could not clear the Slack app's existing request URLs. Update https://api.slack.com/apps/{}/event-subscriptions manually.",
                app.app_id
            ));
            Ok(ProvisionSlackbotResult::DetachFailed { app_id: app.app_id })
        }
        AttemptOutcome::AttachFailed { app } => {
            log.warning(&format!(
                "Could not point the Slack app at this agent. Update https://api.slack.com/apps/{}/event-subscriptions once it is deployed.",
                app.app_id
            ));
            Ok(ProvisionSlackbotResult::AttachFailed { app_id: app.app_id })
        }
        AttemptOutcome::Attached { app, workspace } => Ok(ProvisionSlackbotResult::Attached {
            app_id: app.app_id,
            chat_url: workspace.as_ref().map(|w| w.workspace_url.clone()),
            workspace_name: workspace.and_then(|w| w.workspace_name),
        }),
        AttemptOutcome::Failed { app, message } => {
            // The workspace state is unknown, so the app is left in place
            // rather than risk destroying a working installation.
            log.warning(&format!(
                "Could not verify the Slack workspace connection. {message}"
            ));
            Ok(ProvisionSlackbotResult::InstallationCheckFailed { app_id: app.app_id })
        }
        AttemptOutcome::TimedOut { app } => {
            log.warning("The Slackbot did not connect to a Slack workspace in time.");
            if attempt_created
                && let SlackAppCleanupResult::Failed { app_ids } =
                    cleanup(log, deps, slug, Some(&app), now_ms).await?
            {
                return Ok(cleanup_failure_result(app_ids));
            }
            Ok(ProvisionSlackbotResult::NotInstalled)
        }
    }
}

/// Creates or reuses a Slack app for `slug` and wires its request URLs at
/// this agent (eve `provisionSlackbot`).
pub async fn provision_slackbot(
    log: &ChannelSetupLog<'_>,
    slug: &str,
    resolution: &DeployResolution,
    deps: &Arc<SlackbotProvisionDeps>,
    options: ProvisionSlackbotOptions,
) -> SetupResult<ProvisionSlackbotResult> {
    options.signal.throw_if_aborted()?;
    let now_ms = deps.clock.now().timestamp_millis().max(0) as u64;
    let expected_app_id = format!("slack/{slug}");

    let lookup = crate::cli::channel_setup_prompter::with_phase(
        log,
        "Checking for an existing Slackbot...",
        None,
        find_slack_app(&deps.vault, slug, Some(&expected_app_id)),
    );
    let existing = match lookup.await {
        Ok(lookup) => lookup,
        Err(_) => {
            log.warning(
                "Could not inspect existing Slack apps, so adam did not create another one.",
            );
            return Ok(ProvisionSlackbotResult::AppLookupFailed);
        }
    };
    options.signal.throw_if_aborted()?;

    if let SlackAppLookup::Found { apps, preferred } = &existing {
        let selection = match &options.select_app {
            Some(select) => select(apps.clone(), preferred.clone()).await?,
            None => SlackAppSelection::Use(
                preferred
                    .clone()
                    .unwrap_or_else(|| apps.first().cloned().expect("found implies non-empty")),
            ),
        };
        options.signal.throw_if_aborted()?;
        if let SlackAppSelection::Use(app) = selection {
            return run_existing_app(log, deps, slug, app, resolution, &options).await;
        }
    }

    if options.await_choice.is_none() {
        let created_slot = Arc::new(Mutex::new(None::<SlackAppRef>));
        let outcome = run_attempt(
            Arc::clone(deps),
            slug.to_string(),
            AttemptSource::New,
            resolution.clone(),
            options.signal.clone(),
            now_ms,
            Arc::clone(&created_slot),
            Some(log),
        )
        .await;
        let created = created_slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        return match outcome {
            Ok(outcome) => {
                finish_outcome(log, deps, slug, outcome, true, created.as_ref(), now_ms).await
            }
            Err(error) => {
                // An outer abort tore down the attempt: remove what it made
                // before propagating (eve `runUncontrolledAttempt`).
                if options.signal.aborted() {
                    let _ = cleanup(log, deps, slug, created.as_ref(), now_ms).await;
                }
                Err(error)
            }
        };
    }

    run_interactive_new_attempt(log, deps, slug, resolution, &options, now_ms).await
}

async fn run_existing_app(
    log: &ChannelSetupLog<'_>,
    deps: &Arc<SlackbotProvisionDeps>,
    slug: &str,
    app: SlackAppRef,
    resolution: &DeployResolution,
    options: &ProvisionSlackbotOptions,
) -> SetupResult<ProvisionSlackbotResult> {
    let now_ms = deps.clock.now().timestamp_millis().max(0) as u64;
    let not_installed = |log: &ChannelSetupLog<'_>, app: &SlackAppRef| {
        log.warning(&format!(
            "The existing Slack app `{}` is not connected to a workspace. adam did not remove it because this run did not create it. Complete its install, or delete it from https://api.slack.com/apps/{}/general.",
            app.app_id, app.app_id
        ));
        ProvisionSlackbotResult::ExistingNotInstalled {
            app_id: app.app_id.clone(),
        }
    };

    let Some(await_choice) = &options.await_choice else {
        let outcome = run_attempt(
            Arc::clone(deps),
            slug.to_string(),
            AttemptSource::Existing(app.clone()),
            resolution.clone(),
            options.signal.clone(),
            now_ms,
            Arc::new(Mutex::new(None)),
            Some(log),
        )
        .await?;
        return match outcome {
            AttemptOutcome::TimedOut { app } => Ok(not_installed(log, &app)),
            outcome => finish_outcome(log, deps, slug, outcome, false, None, now_ms).await,
        };
    };

    let prompt = await_choice(ChannelSetupChoiceOptions {
        status: "Waiting for the existing Slack workspace connection...".to_string(),
        context: "Complete the original setup in the browser".to_string(),
        actions: vec![ChannelSetupAction {
            value: "cancel".to_string(),
            label: "Stop waiting".to_string(),
        }],
    });
    let (inner_signal, inner_aborter) = Signal::new();
    let mut handle = tokio::spawn(run_attempt(
        Arc::clone(deps),
        slug.to_string(),
        AttemptSource::Existing(app.clone()),
        resolution.clone(),
        inner_signal,
        now_ms,
        Arc::new(Mutex::new(None)),
        None,
    ));
    let mut choice_rx = prompt.choice;
    let settled: Option<SetupResult<AttemptOutcome>> = tokio::select! {
        joined = &mut handle => Some(
            joined.map_err(|error| crate::SetupError::message(error.to_string()))?
        ),
        _choice = &mut choice_rx => {
            inner_aborter.abort();
            handle.await.ok()
        }
    };
    (prompt.close)();
    match settled {
        Some(Ok(AttemptOutcome::TimedOut { app })) => Ok(not_installed(log, &app)),
        Some(Ok(outcome)) => finish_outcome(log, deps, slug, outcome, false, None, now_ms).await,
        Some(Err(_)) | None => Ok(not_installed(log, &app)),
    }
}

async fn run_interactive_new_attempt(
    log: &ChannelSetupLog<'_>,
    deps: &Arc<SlackbotProvisionDeps>,
    slug: &str,
    resolution: &DeployResolution,
    options: &ProvisionSlackbotOptions,
    now_ms: u64,
) -> SetupResult<ProvisionSlackbotResult> {
    let await_choice = options
        .await_choice
        .as_ref()
        .expect("caller checked await_choice is Some");
    loop {
        let prompt = await_choice(ChannelSetupChoiceOptions {
            status: "Waiting for Slack setup to finish...".to_string(),
            context: "Complete setup in the browser, then wait while adam verifies the connection"
                .to_string(),
            actions: vec![
                ChannelSetupAction {
                    value: "retry".to_string(),
                    label: "Did your browser not open? Try again".to_string(),
                },
                ChannelSetupAction {
                    value: "cancel".to_string(),
                    label: "Cancel".to_string(),
                },
            ],
        });
        let created_slot = Arc::new(Mutex::new(None::<SlackAppRef>));
        let (inner_signal, inner_aborter) = Signal::new();
        let mut handle = tokio::spawn(run_attempt(
            Arc::clone(deps),
            slug.to_string(),
            AttemptSource::New,
            resolution.clone(),
            inner_signal,
            now_ms,
            Arc::clone(&created_slot),
            None,
        ));
        let mut choice_rx = prompt.choice;
        enum Race {
            Attempt(SetupResult<AttemptOutcome>),
            Choice(Option<String>),
        }
        let race = tokio::select! {
            joined = &mut handle => Race::Attempt(
                joined.map_err(|error| crate::SetupError::message(error.to_string()))?
            ),
            choice = &mut choice_rx => Race::Choice(choice.unwrap_or(None)),
        };
        (prompt.close)();

        match race {
            Race::Attempt(outcome) => {
                let created = created_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                return finish_outcome(log, deps, slug, outcome?, true, created.as_ref(), now_ms)
                    .await;
            }
            Race::Choice(choice) => {
                inner_aborter.abort();
                let settled = handle.await.ok().and_then(Result::ok);
                let created = created_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                if let Some(AttemptOutcome::Attached { .. }) = settled {
                    return finish_outcome(
                        log,
                        deps,
                        slug,
                        settled.expect("checked Some above"),
                        true,
                        created.as_ref(),
                        now_ms,
                    )
                    .await;
                }
                if let SlackAppCleanupResult::Failed { app_ids } =
                    cleanup(log, deps, slug, created.as_ref(), now_ms).await?
                {
                    return Ok(cleanup_failure_result(app_ids));
                }
                match choice.as_deref() {
                    Some("retry") => continue,
                    _ => return Ok(ProvisionSlackbotResult::Cancelled),
                }
            }
        }
    }
}

/// Patches a Slack app id chosen automatically before the caller deploys the
/// channel definition (eve `reconcileSlackUid`).
pub async fn reconcile_slack_app_id(
    log: &ChannelSetupLog<'_>,
    project_root: &Path,
    slackbot: &ProvisionSlackbotResult,
    expected_app_id: &str,
    patch: &PatchSlackChannelAppId,
) -> SetupResult<bool> {
    let ProvisionSlackbotResult::Attached { app_id, .. } = slackbot else {
        return Ok(true);
    };
    if app_id == expected_app_id {
        return Ok(true);
    }
    let patched = patch(&project_root.join("agent/channels/slack.rs"), app_id).await?;
    if !patched {
        log.warning(&format!(
            "Could not patch agent/channels/slack.rs automatically. Update the Slack app id to \"{app_id}\" and redeploy."
        ));
    }
    Ok(patched)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::channel_setup_prompter::ChannelSetupChoice;
    use crate::env::FixedClock;
    use crate::prompter::PrompterLog;
    use adam_oauth::VaultKey;
    use async_trait::async_trait;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    struct RecordingLog(Mutex<Vec<String>>);
    impl PrompterLog for RecordingLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, text: &str) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(text.to_string());
        }
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
    }

    struct StubCreate {
        result: Value,
    }
    #[async_trait]
    impl SlackAppCreateDeps for StubCreate {
        async fn create_manifest(
            &self,
            _manifest: &Value,
            _config_token: &str,
        ) -> SetupResult<Value> {
            Ok(self.result.clone())
        }
    }

    struct StubManifestUpdate {
        ok: bool,
    }
    #[async_trait]
    impl SlackManifestUpdateDeps for StubManifestUpdate {
        async fn update_manifest(
            &self,
            _app_id: &str,
            _manifest: &Value,
            _config_token: &str,
        ) -> SetupResult<Value> {
            Ok(json!({ "ok": self.ok }))
        }
    }

    struct StubDelete {
        ok: bool,
    }
    #[async_trait]
    impl SlackAppDeleteDeps for StubDelete {
        async fn delete_app(&self, _app_id: &str, _config_token: &str) -> SetupResult<Value> {
            Ok(json!({ "ok": self.ok }))
        }
    }

    async fn vault() -> Arc<TokenVault> {
        Arc::new(TokenVault::new(
            adam_oauth::open_in_memory().await.expect("db"),
            VaultKey::derive("test-secret"),
        ))
    }

    fn deployed() -> DeployResolution {
        DeployResolution::Deployed {
            target: crate::deploy::DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: "https://agent.example".to_string(),
        }
    }

    fn installed_after(count: u64) -> CheckSlackInstallation {
        let calls = Arc::new(AtomicU64::new(0));
        Arc::new(move |app: SlackAppRef| {
            let calls = Arc::clone(&calls);
            let count = count;
            Box::pin(async move {
                let seen = calls.fetch_add(1, Ordering::SeqCst) + 1;
                if seen < count {
                    return Ok(None);
                }
                Ok(Some(SlackAppDetails {
                    app,
                    workspace: Some(SlackWorkspaceConnection {
                        workspace_url: "https://slack.com/app_redirect?app=A&team=T".to_string(),
                        workspace_name: Some("Acme".to_string()),
                    }),
                }))
            })
        })
    }

    fn never_installed() -> CheckSlackInstallation {
        Arc::new(|_app| Box::pin(async { Ok(None) }))
    }

    fn no_delay() -> Delay {
        Arc::new(|_duration, signal| Box::pin(async move { signal.throw_if_aborted() }))
    }

    /// A clock whose delay actually advances it instead of really sleeping (eve's tests reach
    /// for `vi.useFakeTimers()`/`vi.advanceTimersByTime` for the identical reason): a *truly*
    /// fixed [`FixedClock`] paired with [`no_delay`] never reaches
    /// [`poll_slack_workspace`]'s deadline, since nothing advances it, so the poll loop spins
    /// forever instead of timing out. Only the tests that actually exercise that timeout need
    /// this; every other fixture's `check_installation` settles on its first call, so the clock
    /// is read but never has to move.
    struct SteppingClock(Mutex<chrono::DateTime<chrono::Utc>>);

    impl Clock for SteppingClock {
        fn now(&self) -> chrono::DateTime<chrono::Utc> {
            *self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }
    }

    fn stepping_clock(start_ms: i64) -> (Arc<dyn Clock>, Delay) {
        let clock = Arc::new(SteppingClock(Mutex::new(
            Utc.timestamp_millis_opt(start_ms).unwrap(),
        )));
        let advancing = Arc::clone(&clock);
        let delay: Delay = Arc::new(move |duration, signal| {
            let advancing = Arc::clone(&advancing);
            Box::pin(async move {
                *advancing
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) +=
                    chrono::Duration::from_std(duration).unwrap_or_default();
                signal.throw_if_aborted()
            })
        });
        (clock, delay)
    }

    async fn deps_for(
        vault: Arc<TokenVault>,
        create_body: Value,
        manifest_ok: bool,
        delete_ok: bool,
        check_installation: CheckSlackInstallation,
        clock: Arc<dyn Clock>,
    ) -> Arc<SlackbotProvisionDeps> {
        deps_for_with_delay(
            vault,
            create_body,
            manifest_ok,
            delete_ok,
            check_installation,
            clock,
            no_delay(),
        )
        .await
    }

    async fn deps_for_with_delay(
        vault: Arc<TokenVault>,
        create_body: Value,
        manifest_ok: bool,
        delete_ok: bool,
        check_installation: CheckSlackInstallation,
        clock: Arc<dyn Clock>,
        delay: Delay,
    ) -> Arc<SlackbotProvisionDeps> {
        Arc::new(SlackbotProvisionDeps {
            vault,
            create: Arc::new(StubCreate {
                result: create_body,
            }),
            manifest_update: Arc::new(StubManifestUpdate { ok: manifest_ok }),
            delete: Arc::new(StubDelete { ok: delete_ok }),
            check_installation,
            clock,
            delay,
            manifest: json!({ "settings": {} }),
            config_token: "xoxe-config".to_string(),
        })
    }

    fn clock_at(ms: i64) -> Arc<dyn Clock> {
        Arc::new(FixedClock(Utc.timestamp_millis_opt(ms).unwrap()))
    }

    /// eve: "resolves the UID from create JSON, then attaches the eve trigger route".
    /// eve: "recognizes Slack workspace metadata from the connector detail payload".
    #[tokio::test]
    async fn creates_and_attaches_a_new_app_end_to_end() {
        let deps = deps_for(
            vault().await,
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::Attached {
                app_id: "A1".to_string(),
                chat_url: Some("https://slack.com/app_redirect?app=A&team=T".to_string()),
                workspace_name: Some("Acme".to_string()),
            }
        );
    }

    /// eve: "adopts an existing project connector instead of creating a duplicate".
    #[tokio::test]
    async fn reuses_a_locally_tracked_app() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let deps = deps_for(
            vault,
            json!({"ok": true, "app_id": "should-not-be-created"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert!(matches!(
            result,
            ProvisionSlackbotResult::Attached { app_id, .. } if app_id == "A1"
        ));
    }

    #[tokio::test]
    async fn reports_create_failed_without_creating_a_local_record() {
        let vault = vault().await;
        let deps = deps_for(
            vault.clone(),
            json!({"ok": false, "error": "invalid_auth"}),
            true,
            true,
            never_installed(),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(result, ProvisionSlackbotResult::CreateFailed);
        assert!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .is_empty()
        );
    }

    /// eve "fails closed when creation succeeds without an exact connector ref".
    #[tokio::test]
    async fn fails_closed_when_creation_succeeds_without_an_app_id() {
        let vault = vault().await;
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(result, ProvisionSlackbotResult::CreateFailed);
        assert!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .is_empty()
        );
    }

    /// eve "keeps polling an existing connector until workspace metadata appears".
    #[tokio::test]
    async fn keeps_polling_an_existing_app_until_workspace_metadata_appears() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let deps = deps_for(
            vault,
            json!({"ok": true, "app_id": "should-not-be-created"}),
            true,
            true,
            installed_after(3),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::Attached {
                app_id: "A1".to_string(),
                chat_url: Some("https://slack.com/app_redirect?app=A&team=T".to_string()),
                workspace_name: Some("Acme".to_string()),
            }
        );
    }

    /// eve: "does not attach when the existing trigger destination cannot be detached".
    #[tokio::test]
    async fn reports_detach_failed_and_keeps_the_app() {
        let vault = vault().await;
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "A1"}),
            false,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::DetachFailed {
                app_id: "A1".to_string()
            }
        );
        // Not cleaned up: a detach/attach failure leaves the app in place.
        assert_eq!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn times_out_and_cleans_up_a_new_app() {
        let vault = vault().await;
        let (clock, delay) = stepping_clock(0);
        let deps = deps_for_with_delay(
            vault.clone(),
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            never_installed(),
            clock,
            delay,
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(result, ProvisionSlackbotResult::NotInstalled);
        assert!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn existing_app_timing_out_is_reported_as_not_installed_without_cleanup() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let (clock, delay) = stepping_clock(0);
        let deps = deps_for_with_delay(
            vault.clone(),
            json!({"ok": true, "app_id": "unused"}),
            true,
            true,
            never_installed(),
            clock,
            delay,
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::ExistingNotInstalled {
                app_id: "A1".to_string()
            }
        );
        // Never this run's to remove.
        assert_eq!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .len(),
            1
        );
    }

    /// eve: "never creates when the existing-connector lookup fails".
    #[tokio::test]
    async fn reports_app_lookup_failed_and_creates_nothing() {
        // A vault whose key derivation differs from the one that wrote a prior
        // record can't be read back; simulate the failure path by seeding a
        // record with one key and reading it back with another.
        let pool = adam_oauth::open_in_memory().await.expect("db");
        let writer = Arc::new(TokenVault::new(pool.clone(), VaultKey::derive("a")));
        remember_local_slack_app(&writer, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let reader = Arc::new(TokenVault::new(pool, VaultKey::derive("b")));
        let deps = deps_for(
            reader,
            json!({"ok": true, "app_id": "should-not-be-created"}),
            true,
            true,
            never_installed(),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(result, ProvisionSlackbotResult::AppLookupFailed);
    }

    #[tokio::test]
    async fn reconcile_is_a_no_op_when_the_app_id_already_matches() {
        let log = RecordingLog::default();
        let patch: PatchSlackChannelAppId = Arc::new(|_path, _id| {
            Box::pin(async { panic!("should not patch when ids already match") })
        });
        let result = reconcile_slack_app_id(
            &log,
            Path::new("/tmp/agent"),
            &ProvisionSlackbotResult::Attached {
                app_id: "A1".to_string(),
                chat_url: None,
                workspace_name: None,
            },
            "A1",
            &patch,
        )
        .await
        .expect("reconciled");
        assert!(result);
    }

    /// eve: "patches an assigned connector UID without deploying".
    #[tokio::test]
    async fn reconcile_patches_a_mismatched_app_id() {
        let log = RecordingLog::default();
        let seen = Arc::new(Mutex::new(None));
        let seen_clone = Arc::clone(&seen);
        let patch: PatchSlackChannelAppId = Arc::new(move |path, id| {
            let seen = Arc::clone(&seen_clone);
            let path = path.to_path_buf();
            let id = id.to_string();
            Box::pin(async move {
                *seen.lock().unwrap() = Some((path, id));
                Ok(true)
            })
        });
        let result = reconcile_slack_app_id(
            &log,
            Path::new("/tmp/agent"),
            &ProvisionSlackbotResult::Attached {
                app_id: "A2".to_string(),
                chat_url: None,
                workspace_name: None,
            },
            "A1",
            &patch,
        )
        .await
        .expect("reconciled");
        assert!(result);
        let (path, id) = seen.lock().unwrap().clone().expect("patch called");
        assert_eq!(path, Path::new("/tmp/agent/agent/channels/slack.rs"));
        assert_eq!(id, "A2");
    }

    /// eve: "blocks deployment when an assigned connector UID cannot be patched".
    #[tokio::test]
    async fn reconcile_warns_when_the_patch_fails() {
        let log = RecordingLog::default();
        let patch: PatchSlackChannelAppId = Arc::new(|_path, _id| Box::pin(async { Ok(false) }));
        let result = reconcile_slack_app_id(
            &log,
            Path::new("/tmp/agent"),
            &ProvisionSlackbotResult::Attached {
                app_id: "A2".to_string(),
                chat_url: None,
                workspace_name: None,
            },
            "A1",
            &patch,
        )
        .await
        .expect("reconciled");
        assert!(!result);
        assert!(!log.0.lock().unwrap().is_empty());
    }

    /// eve: "does not patch or redeploy when trigger attachment failed".
    #[tokio::test]
    async fn reconcile_is_a_no_op_for_a_non_attached_result() {
        let log = RecordingLog::default();
        let patch: PatchSlackChannelAppId =
            Arc::new(|_path, _id| Box::pin(async { panic!("should not patch") }));
        let result = reconcile_slack_app_id(
            &log,
            Path::new("/tmp/agent"),
            &ProvisionSlackbotResult::NotInstalled,
            "A1",
            &patch,
        )
        .await
        .expect("reconciled");
        assert!(result);
    }

    // -- `select_app` and `await_choice`: interactive setup ------------------------------------
    //
    // eve's equivalent scenarios race a `vercel connect create slack` subprocess against a
    // prompt; adam creates synchronously (see the module doc), so there is nothing to race for
    // *creation* itself — only the workspace-install wait. `hangs_forever` stands in for eve's
    // still-parked subprocess: a `check_installation` that never resolves, so a test asserting
    // a user's choice (cancel/retry) is deterministic without any real sleep, and
    // `await_choice_that_never_answers` is the reverse — it proves the operation, not the
    // prompt, decides the outcome when the operation finishes first.

    fn hangs_forever() -> CheckSlackInstallation {
        Arc::new(|_app: SlackAppRef| {
            Box::pin(std::future::pending::<SetupResult<Option<SlackAppDetails>>>())
        })
    }

    /// Answers each `await_choice` call in order from `answers` (`None` for a call past the end
    /// of the script). `calls` counts invocations so a test can assert a retry actually looped.
    fn scripted_await_choice(
        answers: Vec<&'static str>,
    ) -> (ChannelSetupAwaitChoice, Arc<AtomicU64>) {
        let answers = Arc::new(answers);
        let calls = Arc::new(AtomicU64::new(0));
        let calls_for_closure = Arc::clone(&calls);
        let await_choice: ChannelSetupAwaitChoice = Box::new(move |_options| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let index = calls_for_closure.fetch_add(1, Ordering::SeqCst) as usize;
            if let Some(answer) = answers.get(index) {
                let _ = tx.send(Some((*answer).to_string()));
            }
            ChannelSetupChoice {
                choice: rx,
                close: Box::new(|| {}),
            }
        });
        (await_choice, calls)
    }

    /// Held-alive senders for [`await_choice_that_never_answers`]'s never-sent prompts.
    type PendingChoiceSenders = Arc<Mutex<Vec<tokio::sync::oneshot::Sender<Option<String>>>>>;

    /// An `await_choice` whose prompt is never answered: the returned senders must be kept
    /// alive by the caller (dropping one resolves its receiver to a `RecvError`, which would
    /// make the choice branch ready and defeat the point), so the attempt racing it is the only
    /// branch that can ever settle.
    fn await_choice_that_never_answers() -> (ChannelSetupAwaitChoice, PendingChoiceSenders) {
        let senders = Arc::new(Mutex::new(Vec::new()));
        let store = Arc::clone(&senders);
        let await_choice: ChannelSetupAwaitChoice = Box::new(move |_options| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(tx);
            ChannelSetupChoice {
                choice: rx,
                close: Box::new(|| {}),
            }
        });
        (await_choice, senders)
    }

    struct StubCreateSequence {
        calls: AtomicU64,
        results: Vec<Value>,
    }
    #[async_trait]
    impl SlackAppCreateDeps for StubCreateSequence {
        async fn create_manifest(
            &self,
            _manifest: &Value,
            _config_token: &str,
        ) -> SetupResult<Value> {
            let index = self.calls.fetch_add(1, Ordering::SeqCst) as usize;
            Ok(self.results[index.min(self.results.len() - 1)].clone())
        }
    }

    /// eve: "lets interactive setup choose among project connectors or create a new one".
    #[tokio::test]
    async fn select_app_chooses_among_locally_tracked_apps() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("slack/other", 2), 0)
            .await
            .expect("stored");
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("slack/support", 1), 0)
            .await
            .expect("stored");
        let deps = deps_for(
            vault,
            json!({"ok": true, "app_id": "should-not-be-created"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        type SeenSelectAppArgs = Arc<Mutex<Option<(Vec<SlackAppRef>, Option<SlackAppRef>)>>>;
        let seen: SeenSelectAppArgs = Arc::new(Mutex::new(None));
        let seen_for_closure = Arc::clone(&seen);
        let select_app: SelectAppFn = Arc::new(move |apps, preferred| {
            *seen_for_closure
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some((apps.clone(), preferred.clone()));
            Box::pin(async move { Ok(SlackAppSelection::Use(apps[0].clone())) })
        });
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                select_app: Some(select_app),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::Attached {
                app_id: "slack/other".to_string(),
                chat_url: Some("https://slack.com/app_redirect?app=A&team=T".to_string()),
                workspace_name: Some("Acme".to_string()),
            }
        );
        let (apps, preferred) = seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .expect("select_app was called");
        assert_eq!(apps.len(), 2);
        assert_eq!(preferred, Some(SlackAppRef::new("slack/support", 1)));
    }

    /// eve: "creates a new connector when interactive setup requests one".
    #[tokio::test]
    async fn select_app_can_force_creating_a_new_app_over_existing_ones() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("slack/support", 1), 0)
            .await
            .expect("stored");
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "A-fresh"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let select_app: SelectAppFn =
            Arc::new(|_apps, _preferred| Box::pin(async { Ok(SlackAppSelection::Create) }));
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                select_app: Some(select_app),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::Attached {
                app_id: "A-fresh".to_string(),
                chat_url: Some("https://slack.com/app_redirect?app=A&team=T".to_string()),
                workspace_name: Some("Acme".to_string()),
            }
        );
        let tracked = crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
            .await
            .expect("read");
        assert!(tracked.iter().any(|app| app.app_id == "A-fresh"));
    }

    /// eve: "removes the connector it created and reports cancelled when the user cancels the wait".
    #[tokio::test]
    async fn cancelling_a_new_attempt_removes_the_created_app_and_reports_cancelled() {
        let vault = vault().await;
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            hangs_forever(),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let (await_choice, _calls) = scripted_await_choice(vec!["cancel"]);
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                await_choice: Some(await_choice),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(result, ProvisionSlackbotResult::Cancelled);
        assert!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .is_empty()
        );
    }

    /// eve: "removes the abandoned connector and mints a fresh one on Try again".
    #[tokio::test]
    async fn retrying_a_new_attempt_removes_the_abandoned_app_and_mints_a_fresh_one() {
        let vault = vault().await;
        let create = Arc::new(StubCreateSequence {
            calls: AtomicU64::new(0),
            results: vec![
                json!({"ok": true, "app_id": "A1"}),
                json!({"ok": true, "app_id": "A2"}),
            ],
        });
        let deps = Arc::new(SlackbotProvisionDeps {
            vault: vault.clone(),
            create,
            manifest_update: Arc::new(StubManifestUpdate { ok: true }),
            delete: Arc::new(StubDelete { ok: true }),
            check_installation: hangs_forever(),
            clock: clock_at(0),
            delay: no_delay(),
            manifest: json!({ "settings": {} }),
            config_token: "xoxe-config".to_string(),
        });
        let log = RecordingLog::default();
        // Both rounds hang forever (installation is never observed), so "retry" always loops on
        // a fresh attempt and the second "cancel" is what ends the test deterministically.
        let (await_choice, calls) = scripted_await_choice(vec!["retry", "cancel"]);
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                await_choice: Some(await_choice),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(result, ProvisionSlackbotResult::Cancelled);
        assert_eq!(calls.load(Ordering::SeqCst), 2, "await_choice ran twice");
        // The first attempt's app ("A1") was abandoned and removed; the retry's app ("A2") was
        // in turn removed by the final cancel, so nothing this run created is left tracked.
        assert!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .is_empty()
        );
    }

    /// eve: "blocks recovery of a pre-existing connector without a workspace connection".
    #[tokio::test]
    async fn stopping_the_wait_on_an_existing_app_reports_not_installed_without_cleanup() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "unused"}),
            true,
            true,
            hangs_forever(),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let (await_choice, calls) = scripted_await_choice(vec!["cancel"]);
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                await_choice: Some(await_choice),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::ExistingNotInstalled {
                app_id: "A1".to_string()
            }
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // An app this run did not create is never removed, cancel or not.
        assert_eq!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn an_existing_app_connecting_first_dismisses_the_wait_prompt() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "unused"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        // Never answered: proves the attempt itself, not a user choice, resolves this race.
        let (await_choice, _senders) = await_choice_that_never_answers();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                await_choice: Some(await_choice),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::Attached {
                app_id: "A1".to_string(),
                chat_url: Some("https://slack.com/app_redirect?app=A&team=T".to_string()),
                workspace_name: Some("Acme".to_string()),
            }
        );
    }

    // -----------------------------------------------------------------------
    // Ports of eve `setup/slackbot.test.ts` ("provisionSlackbot").
    // -----------------------------------------------------------------------

    /// Records phase spinners (and whether each stopped) plus persisted lines.
    #[derive(Default)]
    struct PhaseLog {
        spinners: Mutex<Vec<(String, Arc<std::sync::atomic::AtomicBool>)>>,
        messages: Mutex<Vec<String>>,
        successes: Mutex<Vec<String>>,
        with_spinner: bool,
    }

    struct PhaseSpinner(Arc<std::sync::atomic::AtomicBool>);

    impl crate::prompter::RailSpinner for PhaseSpinner {
        fn stop(&self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl PrompterLog for PhaseLog {
        fn message(&self, text: &str) {
            self.messages.lock().expect("lock").push(text.to_string());
        }
        fn info(&self, _text: &str) {}
        fn success(&self, text: &str) {
            self.successes.lock().expect("lock").push(text.to_string());
        }
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
        fn spinner(
            &self,
            message: &str,
            _intent: crate::prompter::SetupSpinnerIntent,
        ) -> Box<dyn crate::prompter::RailSpinner> {
            if !self.with_spinner {
                self.message(message);
                return Box::new(crate::prompter::spinner::NoopSpinner);
            }
            let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
            self.spinners
                .lock()
                .expect("lock")
                .push((message.to_string(), Arc::clone(&stopped)));
            Box::new(PhaseSpinner(stopped))
        }
    }

    const HAPPY_PHASES: [&str; 3] = [
        "Checking for an existing Slackbot...",
        "Waiting for Slack setup to finish...",
        "Configuring Slack event delivery for this agent...",
    ];

    /// eve: "runs progress phases as ephemeral spinners, never persisted via log.message".
    #[tokio::test]
    async fn runs_progress_phases_as_ephemeral_spinners_never_persisted_via_log_message() {
        let deps = deps_for(
            vault().await,
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = PhaseLog {
            with_spinner: true,
            ..PhaseLog::default()
        };
        provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        let phases: Vec<(String, bool)> = log
            .spinners
            .lock()
            .expect("lock")
            .iter()
            .map(|(message, stopped)| (message.clone(), stopped.load(Ordering::SeqCst)))
            .collect();
        assert_eq!(
            phases,
            HAPPY_PHASES
                .iter()
                .map(|message| (message.to_string(), true))
                .collect::<Vec<_>>()
        );
        assert!(log.messages.lock().expect("lock").is_empty());
        assert!(log.successes.lock().expect("lock").is_empty());
    }

    /// eve: "persists progress phases as messages when the log has no spinner".
    #[tokio::test]
    async fn persists_progress_phases_as_messages_when_the_log_has_no_spinner() {
        let deps = deps_for(
            vault().await,
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = PhaseLog::default();
        provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(*log.messages.lock().expect("lock"), HAPPY_PHASES.to_vec());
    }

    /// eve: "preserves creation success when trigger attachment fails" (adam:
    /// the agent has no deployed URL to point the app at).
    #[tokio::test]
    async fn preserves_creation_success_when_trigger_attachment_fails() {
        let vault = vault().await;
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let linked = DeployResolution::Linked {
            target: crate::deploy::DeployTargetKind::Docker,
            name: "agent".to_string(),
        };
        let result = provision_slackbot(
            &log,
            "support",
            &linked,
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::AttachFailed {
                app_id: "A1".to_string()
            }
        );
        assert_eq!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read"),
            vec![SlackAppRef::new("A1", 0)]
        );
    }

    /// eve: "cleans up before propagating an outer abort".
    #[tokio::test]
    async fn cleans_up_before_propagating_an_outer_abort() {
        let vault = vault().await;
        let (signal, aborter) = Signal::new();
        // The outer abort lands while the new app waits for its workspace.
        let check: CheckSlackInstallation = Arc::new(move |_app| {
            aborter.abort();
            Box::pin(async { Ok(None) })
        });
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            check,
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let error = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                signal,
                ..Default::default()
            },
        )
        .await
        .expect_err("aborted");
        assert!(error.is_cancellation(), "{error}");
        assert!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .is_empty(),
            "the created app was removed"
        );
    }

    /// eve: "fails closed when remove fails even if one inventory read omits the connector".
    #[tokio::test]
    async fn fails_closed_when_remove_fails_after_a_cancelled_wait() {
        let vault = vault().await;
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "A1"}),
            true,
            false,
            hangs_forever(),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let (await_choice, _calls) = scripted_await_choice(vec!["cancel"]);
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                await_choice: Some(await_choice),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::CleanupFailed {
                app_ids: vec!["A1".to_string()]
            }
        );
        assert!(
            log.0.lock().expect("lock").contains(
                &"Could not remove the abandoned Slack app `A1`. Delete it from https://api.slack.com/apps/A1/general."
                    .to_string()
            )
        );
    }

    /// eve: "does not retry when the abandoned connector cannot be removed".
    #[tokio::test]
    async fn does_not_retry_when_the_abandoned_app_cannot_be_removed() {
        let vault = vault().await;
        let create = Arc::new(StubCreateSequence {
            calls: AtomicU64::new(0),
            results: vec![
                json!({"ok": true, "app_id": "A1"}),
                json!({"ok": true, "app_id": "A2"}),
            ],
        });
        let deps = Arc::new(SlackbotProvisionDeps {
            vault: vault.clone(),
            create: create.clone(),
            manifest_update: Arc::new(StubManifestUpdate { ok: true }),
            delete: Arc::new(StubDelete { ok: false }),
            check_installation: hangs_forever(),
            clock: clock_at(0),
            delay: no_delay(),
            manifest: json!({ "settings": {} }),
            config_token: "xoxe-config".to_string(),
        });
        let log = RecordingLog::default();
        let (await_choice, calls) = scripted_await_choice(vec!["retry", "cancel"]);
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                await_choice: Some(await_choice),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::CleanupFailed {
                app_ids: vec!["A1".to_string()]
            }
        );
        assert_eq!(create.calls.load(Ordering::SeqCst), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// eve: "propagates an outer abort without claiming an existing connector is disconnected".
    #[tokio::test]
    async fn propagates_an_outer_abort_without_claiming_an_existing_app_is_disconnected() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let (signal, aborter) = Signal::new();
        let check: CheckSlackInstallation = Arc::new(move |_app| {
            aborter.abort();
            Box::pin(async { Ok(None) })
        });
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "unused"}),
            true,
            true,
            check,
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let error = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                signal,
                ..Default::default()
            },
        )
        .await
        .expect_err("aborted");
        assert!(error.is_cancellation(), "{error}");
        assert!(
            !log.0
                .lock()
                .expect("lock")
                .iter()
                .any(|warning| warning.contains("is not connected to a workspace"))
        );
        assert_eq!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .len(),
            1
        );
    }

    /// eve: "attaches and dismisses the prompt when the browser verifier finishes first".
    #[tokio::test]
    async fn attaches_and_dismisses_the_prompt_when_the_install_finishes_first() {
        let vault = vault().await;
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "A1"}),
            true,
            true,
            installed_after(1),
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let closed = Arc::new(AtomicU64::new(0));
        let senders: PendingChoiceSenders = Arc::default();
        let (store, counter) = (Arc::clone(&senders), Arc::clone(&closed));
        let await_choice: ChannelSetupAwaitChoice = Box::new(move |_options| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            store.lock().expect("lock").push(tx);
            let counter = Arc::clone(&counter);
            ChannelSetupChoice {
                choice: rx,
                close: Box::new(move || {
                    counter.fetch_add(1, Ordering::SeqCst);
                }),
            }
        });
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions {
                await_choice: Some(await_choice),
                ..Default::default()
            },
        )
        .await
        .expect("provisioned");
        assert!(result.is_attached(), "{result:?}");
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        assert_eq!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .len(),
            1,
            "nothing was removed"
        );
    }

    /// eve: "reports an existing connector detail lookup failure instead of calling it pending".
    #[tokio::test]
    async fn reports_an_existing_app_installation_check_failure_instead_of_calling_it_pending() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let checks = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&checks);
        let check: CheckSlackInstallation = Arc::new(move |_app| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(crate::SetupError::message("service unavailable")) })
        });
        let deps = deps_for(
            vault.clone(),
            json!({"ok": true, "app_id": "unused"}),
            true,
            true,
            check,
            clock_at(0),
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::InstallationCheckFailed {
                app_id: "A1".to_string()
            }
        );
        assert_eq!(checks.load(Ordering::SeqCst), 1);
        assert_eq!(
            crate::slack::connect_lifecycle::list_local_slack_apps(&vault, "support")
                .await
                .expect("read")
                .len(),
            1
        );
    }

    /// eve: "enforces one five-minute deadline across existing connector detail requests".
    #[tokio::test]
    async fn enforces_one_five_minute_deadline_across_existing_app_installation_checks() {
        let vault = vault().await;
        remember_local_slack_app(&vault, "support", &SlackAppRef::new("A1", 0), 0)
            .await
            .expect("stored");
        let checks = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&checks);
        let check: CheckSlackInstallation = Arc::new(move |_app| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(None) })
        });
        let (clock, delay) = stepping_clock(0);
        let deps = deps_for_with_delay(
            vault,
            json!({"ok": true, "app_id": "unused"}),
            true,
            true,
            check,
            Arc::clone(&clock),
            delay,
        )
        .await;
        let log = RecordingLog::default();
        let result = provision_slackbot(
            &log,
            "support",
            &deployed(),
            &deps,
            ProvisionSlackbotOptions::default(),
        )
        .await
        .expect("provisioned");
        assert_eq!(
            result,
            ProvisionSlackbotResult::ExistingNotInstalled {
                app_id: "A1".to_string()
            }
        );
        assert_eq!(clock.now().timestamp_millis(), 5 * 60_000);
        assert_eq!(checks.load(Ordering::SeqCst), 100);
    }
}
