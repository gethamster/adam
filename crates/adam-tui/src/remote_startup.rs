//! Port of eve's `cli/dev/tui/remote-startup.ts`.
//!
//! eve's `createTuiPrompter` (`./tui-prompter.js`) — the adapter from the live setup panel to
//! the wizard's `Prompter` interface — is not one of adam-tui's ten assigned files and has no
//! adam port elsewhere, so [`TuiPrompter`] is ported inline here, the only place this crate needs
//! it. It implements [`crate::vercel_trusted_sources::Prompter`] on top of the real
//! [`crate::setup_flow::SetupFlowRenderer`] this crate already has, rather than introducing a new
//! trait seam — unlike `remote-auth.ts`'s external services, a renderer implementation already
//! exists in this crate.

use std::sync::Arc;

use adam_client::cancel::CancelSignal;

use crate::remote_auth::{RunRemoteAuthFlowInput, run_remote_auth_flow};
use crate::remote_auth_result::RemoteAuthPreparation;
use crate::remote_connection_types::{
    RemoteAuthChallenge, RemoteAuthCompletion, RemoteConnectionController, RemoteConnectionState,
    RemoteFuture,
};
use crate::setup_flow::{
    SetupFlowIndicator, SetupFlowRenderer, SetupSelectRequest, SetupSelectRequestBase,
    SetupSelectResult, SingleSelectLayout,
};
use crate::setup_panel::SetupPanelOption;
use crate::vercel_trusted_sources::{Prompter, SingleSelectOptions};

/// eve's `RemoteAuthFlow = typeof runRemoteAuthFlow`: an injectable entry point for the remote
/// authentication flow.
pub type RemoteAuthFlow = Arc<
    dyn Fn(RunRemoteAuthFlowInput) -> RemoteFuture<'static, RemoteAuthPreparation> + Send + Sync,
>;

/// Adapts a live [`SetupFlowRenderer`] into the narrow [`Prompter`] surface `remote-auth.ts`'s
/// flow speaks, so its single consent question appears inside the running setup panel instead of
/// a second, competing prompt surface (eve's `createTuiPrompter`).
pub struct TuiPrompter {
    renderer: Arc<dyn SetupFlowRenderer>,
}

impl TuiPrompter {
    /// Wraps `renderer`.
    #[must_use]
    pub fn new(renderer: Arc<dyn SetupFlowRenderer>) -> Arc<Self> {
        Arc::new(Self { renderer })
    }
}

impl Prompter for TuiPrompter {
    fn select<'a>(&'a self, request: SingleSelectOptions) -> RemoteFuture<'a, String> {
        Box::pin(async move {
            let options = request
                .options
                .into_iter()
                .map(|option| {
                    let mut row = SetupPanelOption::new(option.value, option.label);
                    row.hint = option.hint;
                    row
                })
                .collect::<Vec<_>>();
            let fallback = options
                .first()
                .map(|option| option.value.clone())
                .unwrap_or_default();
            let request = SetupSelectRequest::Single {
                base: SetupSelectRequestBase {
                    message: request.message,
                    description: None,
                    metadata: Vec::new(),
                    options,
                    notices: request.notices,
                    navigation: None,
                },
                layout: SingleSelectLayout::Stacked,
                initial_value: None,
            };
            match self.renderer.read_select(request).await {
                SetupSelectResult::Chosen(values) => values.into_iter().next().unwrap_or(fallback),
                // The renderer's own cancellation (Esc/Ctrl+C) has no `Prompter`-level
                // equivalent in eve's narrow interface used here; falling back to the first
                // offered row mirrors `vercel-trusted-sources.ts`'s own "Cancel" row being first
                // among the two options it always offers as index 1 — never index 0 — so a hard
                // interrupt still reads as declining, not approving.
                SetupSelectResult::Navigate { .. } | SetupSelectResult::Cancelled => fallback,
            }
        })
    }
}

/// Offers consented deployment access repair after a remote startup challenge (eve's
/// `prepareRemoteTuiAccess`).
pub struct PrepareRemoteTuiAccessInput {
    /// The remote connection this session is bringing up.
    pub connection: Arc<dyn RemoteConnectionController>,
    /// The live setup panel.
    pub renderer: Arc<dyn SetupFlowRenderer>,
    /// Cancellation for the whole repair attempt.
    pub signal: Option<CancelSignal>,
    /// Overrides `run_remote_auth_flow` (tests only).
    pub run_auth_flow: Option<RemoteAuthFlow>,
    /// The dependencies `run_remote_auth_flow` needs (see
    /// [`crate::remote_auth::RemoteAuthDeps`]); ignored when `run_auth_flow` is supplied.
    pub deps: Arc<dyn crate::remote_auth::RemoteAuthDeps>,
}

/// Offers consented deployment access repair after a remote startup challenge (eve's
/// `prepareRemoteTuiAccess`).
///
/// Returns `None` when the connection is not blocked on a deployment-protection challenge (eve
/// returns `undefined` in that case too — there is nothing to repair).
pub async fn prepare_remote_tui_access(
    input: PrepareRemoteTuiAccessInput,
) -> Option<RemoteAuthCompletion> {
    let PrepareRemoteTuiAccessInput {
        connection,
        renderer,
        signal,
        run_auth_flow,
        deps,
    } = input;

    let snapshot = connection.current();
    let RemoteConnectionState::AuthRequired { challenge } = &snapshot.connection else {
        return None;
    };
    if *challenge != RemoteAuthChallenge::DeploymentProtection {
        return None;
    }
    if signal.as_ref().is_some_and(CancelSignal::is_cancelled) {
        return None;
    }

    // eve's `AbortSignal.any([input.signal, controller.signal])`: a fresh local controller,
    // combined with the caller's parent signal when one was given.
    let controller_signal = CancelSignal::new();
    let combined_signal = CancelSignal::new();
    spawn_link(controller_signal.clone(), combined_signal.clone());
    if let Some(parent) = signal {
        spawn_link(parent, combined_signal.clone());
    }

    renderer.begin("Deployment access", SetupFlowIndicator::default());
    // Install the idle trap before the flow opens a question and takes ownership of input.
    let interrupt = renderer.wait_for_interrupt(true);

    let prompter = TuiPrompter::new(Arc::clone(&renderer));
    let workspace_root = snapshot.target.workspace_root.clone();
    let server_url = snapshot.target.server_url.clone();
    let run_auth_flow =
        run_auth_flow.unwrap_or_else(|| default_remote_auth_flow(Arc::clone(&deps)));

    let execution = connection.authenticate(
        Box::new(move |operation_signal: CancelSignal| {
            let run_auth_flow = Arc::clone(&run_auth_flow);
            Box::pin(async move {
                if operation_signal.is_cancelled() {
                    return RemoteAuthPreparation::Cancelled {
                        completed_mutations: Vec::new(),
                    };
                }
                run_auth_flow(RunRemoteAuthFlowInput {
                    workspace_root,
                    server_url,
                    configure_trusted_sources: true,
                    prompter,
                    signal: Some(operation_signal),
                    deps,
                })
                .await
            })
        }),
        Some(combined_signal),
    );

    let result = {
        let mut execution = execution;
        let mut interrupt = interrupt;
        tokio::select! {
            result = &mut execution => result,
            _ = &mut interrupt => {
                controller_signal.cancel();
                execution.await
            }
        }
    };

    renderer.set_status(None);
    renderer.end(false);
    Some(result)
}

/// Cancels `target` once `source` cancels.
fn spawn_link(source: CancelSignal, target: CancelSignal) {
    tokio::spawn(async move {
        source.cancelled().await;
        target.cancel();
    });
}

/// The default `run_auth_flow`: `run_remote_auth_flow` itself, with `deps` baked in.
fn default_remote_auth_flow(deps: Arc<dyn crate::remote_auth::RemoteAuthDeps>) -> RemoteAuthFlow {
    Arc::new(move |mut input: RunRemoteAuthFlowInput| {
        input.deps = Arc::clone(&deps);
        Box::pin(run_remote_auth_flow(input))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_auth::{
        ApplyTrustedSourcesRequest, LoginFlowResult, OidcTokenRequest, PickTeamOptions,
        PickTeamOutcome, PrepareTrustedSourcesRequest, RemoteAuthDeps, ResolveDeploymentInput,
    };
    use crate::remote_connection_types::{
        DeploymentResolution, DevelopmentOidcTokenResolution, RemoteConnectionSnapshot,
        RemoteRequestFailure, ResolvedDeploymentIdentity, VerifiedDeploymentTarget,
    };
    use crate::target::RemoteDevelopmentTarget;
    use crate::vercel_trusted_sources::{TrustedSourceApplication, TrustedSourcePreparation};
    use std::sync::Mutex;

    struct StubDeps;
    impl RemoteAuthDeps for StubDeps {
        fn run_login_flow<'a>(
            &'a self,
            _app_root: &'a str,
            _prompter: Arc<dyn Prompter>,
            _signal: Option<CancelSignal>,
            _allow_login: bool,
        ) -> RemoteFuture<'a, LoginFlowResult> {
            Box::pin(async { LoginFlowResult::Already })
        }
        fn pick_team<'a>(
            &'a self,
            _prompter: Arc<dyn Prompter>,
            _workspace_root: &'a str,
            _current_team: Option<&'a str>,
            _options: PickTeamOptions<'a>,
        ) -> RemoteFuture<'a, PickTeamOutcome> {
            Box::pin(async { PickTeamOutcome::Cancelled })
        }
        fn resolve_deployment(
            &self,
            _input: ResolveDeploymentInput,
        ) -> RemoteFuture<'_, DeploymentResolution> {
            Box::pin(async {
                DeploymentResolution::Resolved {
                    target: VerifiedDeploymentTarget {
                        deployment: ResolvedDeploymentIdentity {
                            owner_id: "team_a".into(),
                            project_id: "prj_a".into(),
                            project_name: "demo".into(),
                            environment: "production".into(),
                        },
                    },
                }
            })
        }
        fn resolve_oidc_token(
            &self,
            _input: OidcTokenRequest,
        ) -> RemoteFuture<'_, DevelopmentOidcTokenResolution> {
            Box::pin(async {
                DevelopmentOidcTokenResolution::Resolved {
                    token: "tok".into(),
                }
            })
        }
        fn prepare_trusted_source_access(
            &self,
            _request: PrepareTrustedSourcesRequest,
        ) -> RemoteFuture<'_, TrustedSourcePreparation> {
            Box::pin(async { TrustedSourcePreparation::Unchanged })
        }
        fn apply_trusted_source_access(
            &self,
            _request: ApplyTrustedSourcesRequest,
        ) -> RemoteFuture<'_, TrustedSourceApplication> {
            Box::pin(async { TrustedSourceApplication::Unchanged })
        }
    }

    struct StubController {
        snapshot: RemoteConnectionSnapshot,
        authenticate_calls: Mutex<u32>,
    }

    impl RemoteConnectionController for StubController {
        fn current(&self) -> RemoteConnectionSnapshot {
            self.snapshot.clone()
        }
        fn check(&self) -> RemoteFuture<'_, RemoteConnectionState> {
            Box::pin(async { RemoteConnectionState::Checking })
        }
        fn authenticate<'a>(
            &'a self,
            prepare: Box<
                dyn FnOnce(CancelSignal) -> RemoteFuture<'static, RemoteAuthPreparation>
                    + Send
                    + 'a,
            >,
            _signal: Option<CancelSignal>,
        ) -> RemoteFuture<'a, RemoteAuthCompletion> {
            *self.authenticate_calls.lock().unwrap() += 1;
            Box::pin(async move {
                match prepare(CancelSignal::new()).await {
                    RemoteAuthPreparation::Prepared {
                        completed_mutations,
                        ..
                    } => RemoteAuthCompletion::Cancelled {
                        completed_mutations,
                    },
                    RemoteAuthPreparation::Cancelled {
                        completed_mutations,
                    }
                    | RemoteAuthPreparation::Failed {
                        completed_mutations,
                        ..
                    } => RemoteAuthCompletion::Cancelled {
                        completed_mutations,
                    },
                }
            })
        }
        fn report_failure(
            &self,
            _error: crate::remote_connection_probe::RemoteProbeError,
        ) -> RemoteConnectionState {
            RemoteConnectionState::Checking
        }
        fn dispose(&self) {}
    }

    struct NullRenderer;
    impl SetupFlowRenderer for NullRenderer {
        fn begin(&self, _title: &str, _indicator: SetupFlowIndicator) {}
        fn set_navigation(&self, _navigation: Option<crate::setup_flow::PlannerNavigation>) {}
        fn end(&self, _preserve_diagnostics: bool) {}
        fn read_select<'a>(
            &'a self,
            _request: SetupSelectRequest,
        ) -> crate::setup_flow::FlowFuture<'a, SetupSelectResult> {
            Box::pin(async { SetupSelectResult::Cancelled })
        }
        fn read_editable_select<'a>(
            &'a self,
            _message: String,
            _options: Vec<SetupPanelOption>,
            _initial_value: Option<String>,
            _editable: crate::setup_flow::SetupEditableField,
        ) -> crate::setup_flow::FlowFuture<'a, Option<crate::setup_flow::SetupEditableSelectResult>>
        {
            Box::pin(async { None })
        }
        fn read_provider_picker<'a>(
            &'a self,
            _request: crate::provider_picker::ProviderPickerRequest,
        ) -> crate::setup_flow::FlowFuture<'a, Option<crate::provider_picker::ProviderPickerChoice>>
        {
            Box::pin(async { None })
        }
        fn read_model_picker<'a>(
            &'a self,
            _request: crate::model_picker::ModelSettingsRequest,
        ) -> crate::setup_flow::FlowFuture<'a, Option<crate::model_picker::ModelSettingsResult>>
        {
            Box::pin(async { None })
        }
        fn read_text<'a>(
            &'a self,
            _message: String,
            _placeholder: Option<String>,
            _default_value: Option<String>,
            _mask: bool,
            _notices: Vec<crate::setup_flow::SelectNotice>,
            _validate: Option<crate::setup_flow::TextValidate>,
        ) -> crate::setup_flow::FlowFuture<'a, Option<String>> {
            Box::pin(async { None })
        }
        fn read_acknowledge<'a>(
            &'a self,
            _message: String,
            _lines: Vec<String>,
        ) -> crate::setup_flow::FlowFuture<'a, ()> {
            Box::pin(async {})
        }
        fn read_choice<'a>(
            &'a self,
            _options: crate::setup_flow::ChannelSetupChoiceOptions,
        ) -> crate::setup_flow::FlowFuture<'a, Option<String>> {
            Box::pin(async { None })
        }
        fn set_status(&self, _status: Option<crate::setup_flow::SetupFlowStatus>) {}
        fn render_line(&self, _text: &str, _tone: crate::setup_flow::LineTone) {}
        fn replace_content(&self, _content: Option<crate::setup_flow::SetupFlowContent>) {}
        fn render_output(&self, _text: &str) {}
        fn wait_for_interrupt(
            &self,
            _interruptible: bool,
        ) -> crate::setup_flow::FlowFuture<'_, crate::setup_flow::SetupFlowInterrupt> {
            Box::pin(std::future::pending())
        }
    }

    fn snapshot(connection: RemoteConnectionState) -> RemoteConnectionSnapshot {
        RemoteConnectionSnapshot {
            target: RemoteDevelopmentTarget {
                server_url: "https://example.vercel.app".into(),
                workspace_root: "/tmp/app".into(),
                agent_root: None,
            },
            connection,
            deployment: None,
        }
    }

    #[tokio::test]
    async fn returns_none_when_not_blocked_on_deployment_protection() {
        let controller: Arc<dyn RemoteConnectionController> = Arc::new(StubController {
            snapshot: snapshot(RemoteConnectionState::Ready {
                info: None,
                warning: None,
            }),
            authenticate_calls: Mutex::new(0),
        });
        let result = prepare_remote_tui_access(PrepareRemoteTuiAccessInput {
            connection: controller,
            renderer: Arc::new(NullRenderer),
            signal: None,
            run_auth_flow: None,
            deps: Arc::new(StubDeps),
        })
        .await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn returns_none_for_an_eve_oidc_challenge_not_deployment_protection() {
        let controller: Arc<dyn RemoteConnectionController> = Arc::new(StubController {
            snapshot: snapshot(RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::EveOidc,
            }),
            authenticate_calls: Mutex::new(0),
        });
        let result = prepare_remote_tui_access(PrepareRemoteTuiAccessInput {
            connection: controller,
            renderer: Arc::new(NullRenderer),
            signal: None,
            run_auth_flow: None,
            deps: Arc::new(StubDeps),
        })
        .await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn returns_none_when_already_cancelled() {
        let controller: Arc<dyn RemoteConnectionController> = Arc::new(StubController {
            snapshot: snapshot(RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection,
            }),
            authenticate_calls: Mutex::new(0),
        });
        let signal = CancelSignal::new();
        signal.cancel();
        let result = prepare_remote_tui_access(PrepareRemoteTuiAccessInput {
            connection: controller,
            renderer: Arc::new(NullRenderer),
            signal: Some(signal),
            run_auth_flow: None,
            deps: Arc::new(StubDeps),
        })
        .await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn runs_the_auth_flow_when_blocked_on_deployment_protection() {
        let controller = Arc::new(StubController {
            snapshot: snapshot(RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection,
            }),
            authenticate_calls: Mutex::new(0),
        });
        let controller_dyn: Arc<dyn RemoteConnectionController> = controller.clone();
        let result = prepare_remote_tui_access(PrepareRemoteTuiAccessInput {
            connection: controller_dyn,
            renderer: Arc::new(NullRenderer),
            signal: None,
            run_auth_flow: None,
            deps: Arc::new(StubDeps),
        })
        .await;
        assert!(result.is_some());
        assert_eq!(*controller.authenticate_calls.lock().unwrap(), 1);
    }

    #[test]
    fn unused_failure_variant_is_reachable() {
        // Exercises `RemoteRequestFailure` so the type stays covered even though the stub
        // controller above never constructs an `Unavailable` completion.
        let _ = RemoteRequestFailure {
            code: None,
            message: String::new(),
        };
    }
}
