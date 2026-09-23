//! Port of eve's `cli/dev/tui/remote-auth.ts` + `remote-auth.test.ts`.
//!
//! eve's `runRemoteAuthFlow` orchestrates five external services that live outside
//! `cli/dev/tui/`: the Vercel CLI login flow, the team picker, deployment resolution, OIDC token
//! resolution, and (from `./vercel-trusted-sources.js`, one of adam-tui's ten assigned files) the
//! Trusted Sources grant. Only the last of those exists anywhere in the adam workspace today —
//! the rest (`#setup/flows/login.js`, `#setup/vercel-project.js`, `#setup/vercel-deployment.js`,
//! `#services/dev-client/request-headers.js`) have no adam port and adam-tui cannot add a
//! dependency to reach one even if it did. [`RemoteAuthDeps`] is the seam: a trait mirroring
//! eve's already-DI-shaped `RemoteAuthFlowDeps`, in the same style as [`crate::setup_bridge::SetupBridge`]
//! (a trait this crate declares and a host crate such as `adam-cli` implements). No production
//! implementation is wired here; tests exercise the orchestration logic against an in-memory
//! fake.

use std::sync::{Arc, Mutex};

use adam_client::cancel::CancelSignal;

use crate::remote_auth_result::{
    RemoteAuthCompletedMutation, RemoteAuthPreparation, append_remote_auth_mutation_summary,
};
use crate::remote_connection_types::{
    DeploymentResolution, DevelopmentOidcTokenResolution, RemoteFuture, ResolveTokenFn,
    TokenFuture, VerifiedDeploymentTarget, format_development_oidc_token_failure,
};
use crate::vercel_trusted_sources::{
    Prompter, TrustedSourceApplication, TrustedSourceGrant, TrustedSourcePreparation,
};

/// eve's `WizardCancelledError` (`#setup/step.js`): the user backed out of an interactive step.
#[derive(Debug, Clone, Copy, Default)]
pub struct WizardCancelled;

impl std::fmt::Display for WizardCancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the wizard was cancelled")
    }
}

impl std::error::Error for WizardCancelled {}

/// eve's `LoginFlowResult` (`#setup/flows/login.js`), as observed by `runRemoteAuthFlow`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoginFlowResult {
    /// Already authenticated; the flow was a no-op.
    Already,
    /// A fresh interactive login completed.
    LoggedIn,
    /// The user cancelled.
    Cancelled,
    /// The Vercel CLI is not installed.
    CliMissing,
    /// The login attempt failed.
    Failed,
    /// Vercel could not verify the account (e.g. network failure).
    Unavailable,
}

/// What [`RemoteAuthDeps::pick_team`] produced (eve's `pickTeam`, which resolves with the chosen
/// team slug or throws [`WizardCancelled`] / another error).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PickTeamOutcome {
    /// The user chose `team`.
    Selected(String),
    /// The user backed out.
    Cancelled,
    /// Team selection itself failed.
    Failed(String),
}

/// Options for [`RemoteAuthDeps::pick_team`] (eve's fourth `pickTeam` argument).
pub struct PickTeamOptions<'a> {
    /// Cancellation for the picker.
    pub signal: Option<CancelSignal>,
    /// Builds the picker's message from the currently active team.
    pub select_message: Box<dyn Fn(&str) -> String + Send + Sync + 'a>,
}

/// Input for [`RemoteAuthDeps::resolve_deployment`] (eve's `resolveVercelDeployment` input).
#[derive(Clone, Debug)]
pub struct ResolveDeploymentInput {
    /// The local application root.
    pub workspace_root: String,
    /// The target host.
    pub host: String,
    /// An explicit team scope, supplied after a team picker fallback.
    pub scope: Option<String>,
    /// Cancellation.
    pub signal: Option<CancelSignal>,
}

/// Input for [`RemoteAuthDeps::resolve_oidc_token`] (eve's `resolveDevelopmentOidcToken` input).
#[derive(Clone, Debug)]
pub struct OidcTokenRequest {
    /// The Vercel team/owner id.
    pub owner_id: String,
    /// The Vercel project id.
    pub project_id: String,
    /// Whether to bypass any cached token.
    pub force_refresh: bool,
}

/// What `adam-cli` (or an equivalent host) must supply to run a remote-auth attempt (eve's
/// `RemoteAuthFlowDeps`).
pub trait RemoteAuthDeps: Send + Sync {
    /// Authenticates the Vercel CLI session, without prompting for a fresh login
    /// (`allow_login: false`, matching eve's `runLoginFlow({ allowLogin: false })` call).
    fn run_login_flow<'a>(
        &'a self,
        app_root: &'a str,
        prompter: Arc<dyn Prompter>,
        signal: Option<CancelSignal>,
        allow_login: bool,
    ) -> RemoteFuture<'a, LoginFlowResult>;

    /// Lets the user pick a Vercel team scope when the unscoped deployment lookup misses.
    fn pick_team<'a>(
        &'a self,
        prompter: Arc<dyn Prompter>,
        workspace_root: &'a str,
        current_team: Option<&'a str>,
        options: PickTeamOptions<'a>,
    ) -> RemoteFuture<'a, PickTeamOutcome>;

    /// Resolves and verifies the target's deployment identity.
    fn resolve_deployment(
        &self,
        input: ResolveDeploymentInput,
    ) -> RemoteFuture<'_, DeploymentResolution>;

    /// Resolves a project-scoped OIDC token.
    fn resolve_oidc_token(
        &self,
        input: OidcTokenRequest,
    ) -> RemoteFuture<'_, DevelopmentOidcTokenResolution>;

    /// Confirms a Trusted Sources grant with the user, if the current policy needs one. A
    /// lighter request than [`crate::vercel_trusted_sources::PrepareTrustedSourceAccessInput`]
    /// — no `api` client — because eve's call site (`defaultDeps.prepareVercelTrustedSourceAccess
    /// = prepareVercelTrustedSourceAccess`) never overrides `captureVercel` either; a real
    /// implementation of this trait owns its own API client and supplies it when it forwards to
    /// [`crate::vercel_trusted_sources::prepare_trusted_source_access`].
    fn prepare_trusted_source_access(
        &self,
        request: PrepareTrustedSourcesRequest,
    ) -> RemoteFuture<'_, TrustedSourcePreparation>;

    /// Applies an approved Trusted Sources grant.
    fn apply_trusted_source_access(
        &self,
        request: ApplyTrustedSourcesRequest,
    ) -> RemoteFuture<'_, TrustedSourceApplication>;
}

/// The [`RemoteAuthDeps`] a session without a host-supplied implementation runs with: every
/// service reports that it is unavailable, so a repair attempt fails with a message instead of
/// touching the network.
#[derive(Clone, Copy, Debug, Default)]
pub struct UnavailableRemoteAuthDeps;

/// The failure every [`UnavailableRemoteAuthDeps`] service reports.
pub const REMOTE_AUTH_UNAVAILABLE: &str =
    "Deployment access repair is not available in this session.";

impl RemoteAuthDeps for UnavailableRemoteAuthDeps {
    fn run_login_flow<'a>(
        &'a self,
        _app_root: &'a str,
        _prompter: Arc<dyn Prompter>,
        _signal: Option<CancelSignal>,
        _allow_login: bool,
    ) -> RemoteFuture<'a, LoginFlowResult> {
        Box::pin(std::future::ready(LoginFlowResult::Failed))
    }

    fn pick_team<'a>(
        &'a self,
        _prompter: Arc<dyn Prompter>,
        _workspace_root: &'a str,
        _current_team: Option<&'a str>,
        _options: PickTeamOptions<'a>,
    ) -> RemoteFuture<'a, PickTeamOutcome> {
        Box::pin(std::future::ready(PickTeamOutcome::Failed(
            REMOTE_AUTH_UNAVAILABLE.to_string(),
        )))
    }

    fn resolve_deployment(
        &self,
        _input: ResolveDeploymentInput,
    ) -> RemoteFuture<'_, DeploymentResolution> {
        Box::pin(std::future::ready(DeploymentResolution::NotFound))
    }

    fn resolve_oidc_token(
        &self,
        _input: OidcTokenRequest,
    ) -> RemoteFuture<'_, DevelopmentOidcTokenResolution> {
        Box::pin(std::future::ready(
            DevelopmentOidcTokenResolution::ResolutionFailed {
                message: REMOTE_AUTH_UNAVAILABLE.to_string(),
            },
        ))
    }

    fn prepare_trusted_source_access(
        &self,
        _request: PrepareTrustedSourcesRequest,
    ) -> RemoteFuture<'_, TrustedSourcePreparation> {
        Box::pin(std::future::ready(TrustedSourcePreparation::Unchanged))
    }

    fn apply_trusted_source_access(
        &self,
        _request: ApplyTrustedSourcesRequest,
    ) -> RemoteFuture<'_, TrustedSourceApplication> {
        Box::pin(std::future::ready(TrustedSourceApplication::Failed {
            message: REMOTE_AUTH_UNAVAILABLE.to_string(),
        }))
    }
}

/// Request for [`RemoteAuthDeps::prepare_trusted_source_access`] (eve's
/// `prepareVercelTrustedSourceAccess` input, minus the optional `deps` override).
pub struct PrepareTrustedSourcesRequest {
    /// The local application root.
    pub workspace_root: String,
    /// The verified deployment target requesting access.
    pub target: VerifiedDeploymentTarget,
    /// The interactive prompt surface.
    pub prompter: Arc<dyn Prompter>,
    /// Cancellation.
    pub signal: Option<CancelSignal>,
}

/// Request for [`RemoteAuthDeps::apply_trusted_source_access`].
pub struct ApplyTrustedSourcesRequest {
    /// The local application root.
    pub workspace_root: String,
    /// The approved grant.
    pub grant: TrustedSourceGrant,
    /// Cancellation.
    pub signal: Option<CancelSignal>,
}

fn failed(
    message: String,
    completed_mutations: Vec<RemoteAuthCompletedMutation>,
) -> RemoteAuthPreparation {
    RemoteAuthPreparation::Failed {
        message: append_remote_auth_mutation_summary(&message, &completed_mutations),
        completed_mutations,
    }
}

fn cancelled(completed_mutations: Vec<RemoteAuthCompletedMutation>) -> RemoteAuthPreparation {
    RemoteAuthPreparation::Cancelled {
        completed_mutations,
    }
}

fn is_cancelled(signal: &Option<CancelSignal>) -> bool {
    signal.as_ref().is_some_and(CancelSignal::is_cancelled)
}

/// eve's inline URL-host extraction (`new URL(serverUrl).host`), defensive the way
/// [`crate::target::remote_host`] is: an unparseable URL falls back to the raw string rather than
/// aborting the whole flow.
fn server_host(server_url: &str) -> String {
    url::Url::parse(server_url)
        .ok()
        .and_then(|url| {
            let host = url.host_str()?;
            Some(match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_string(),
            })
        })
        .unwrap_or_else(|| server_url.to_string())
}

/// Input for [`run_remote_auth_flow`].
pub struct RunRemoteAuthFlowInput {
    /// The local application root.
    pub workspace_root: String,
    /// The remote target's server URL.
    pub server_url: String,
    /// Whether to offer a Trusted Sources grant when the current policy would block access.
    pub configure_trusted_sources: bool,
    /// The interactive prompt surface.
    pub prompter: Arc<dyn Prompter>,
    /// Cancellation for the whole flow.
    pub signal: Option<CancelSignal>,
    /// The injected dependencies. `Arc`, not `&dyn`, because the returned
    /// [`RemoteAuthPreparation::Prepared::resolve_token`] closure must outlive this call — it
    /// re-resolves the OIDC token through `deps` on every future invocation, exactly as eve's
    /// closure keeps `deps.resolveOidcToken` reachable via garbage collection.
    pub deps: Arc<dyn RemoteAuthDeps>,
}

/// Authenticates an interactive client for a remote Vercel deployment (eve's
/// `runRemoteAuthFlow`).
///
/// Resolves the deployment's owning project, optionally configures Trusted Sources after user
/// approval, and returns a renewable project-scoped OIDC credential. Cancelled and failed flows
/// are returned as results rather than thrown, matching eve's contract.
pub async fn run_remote_auth_flow(input: RunRemoteAuthFlowInput) -> RemoteAuthPreparation {
    let RunRemoteAuthFlowInput {
        workspace_root,
        server_url,
        configure_trusted_sources,
        prompter,
        signal,
        deps,
    } = input;
    let host = server_host(&server_url);
    let mut completed_mutations: Vec<RemoteAuthCompletedMutation> = Vec::new();

    // Authenticate first so the resolve runs under real credentials. When the user is already
    // logged in this is a no-op and shows no dialogue.
    match deps
        .run_login_flow(
            &workspace_root,
            Arc::clone(&prompter),
            signal.clone(),
            false,
        )
        .await
    {
        LoginFlowResult::Already => {}
        LoginFlowResult::LoggedIn => {
            completed_mutations.push(RemoteAuthCompletedMutation::VercelLogin)
        }
        LoginFlowResult::Cancelled => return cancelled(completed_mutations),
        LoginFlowResult::CliMissing => {
            return failed(
                "The Vercel CLI is not installed. Install it with `npm i -g vercel@latest`, then reconnect."
                    .to_string(),
                completed_mutations,
            );
        }
        LoginFlowResult::Failed => {
            return failed(
                "Vercel login did not complete. Connect your Vercel account when deploying the local project, then reconnect."
                    .to_string(),
                completed_mutations,
            );
        }
        LoginFlowResult::Unavailable => {
            return failed(
                "Vercel could not verify your account. Check your connection, then reconnect."
                    .to_string(),
                completed_mutations,
            );
        }
    }

    // Prefer direct host resolution. If the active Vercel scope cannot see the deployment, the
    // picker supplies an explicit team scope.
    let mut resolution = deps
        .resolve_deployment(ResolveDeploymentInput {
            workspace_root: workspace_root.clone(),
            host: host.clone(),
            scope: None,
            signal: signal.clone(),
        })
        .await;
    if matches!(resolution, DeploymentResolution::NotFound) {
        let host_for_message = host.clone();
        let outcome = deps
            .pick_team(
                Arc::clone(&prompter),
                &workspace_root,
                None,
                PickTeamOptions {
                    signal: signal.clone(),
                    select_message: Box::new(move |current_team| {
                        format!(
                            "{host_for_message} is not accessible via current team ({current_team})\nYou can try selecting another team:"
                        )
                    }),
                },
            )
            .await;
        let team = match outcome {
            PickTeamOutcome::Selected(team) => team,
            PickTeamOutcome::Cancelled => return cancelled(completed_mutations),
            PickTeamOutcome::Failed(message) => {
                return failed(
                    format!("Could not select a Vercel team: {message}"),
                    completed_mutations,
                );
            }
        };
        if is_cancelled(&signal) {
            return cancelled(completed_mutations);
        }
        resolution = deps
            .resolve_deployment(ResolveDeploymentInput {
                workspace_root: workspace_root.clone(),
                host: host.clone(),
                scope: Some(team),
                signal: signal.clone(),
            })
            .await;
    }

    let target = match resolution {
        DeploymentResolution::Resolved { target } => target,
        DeploymentResolution::Cancelled => return cancelled(completed_mutations),
        DeploymentResolution::Forbidden => {
            return failed(
                format!("Could not access {host}. Check your team access and SSO, then reconnect."),
                completed_mutations,
            );
        }
        DeploymentResolution::NotFound => {
            return failed(
                format!("Vercel did not resolve {host} for the selected Vercel team."),
                completed_mutations,
            );
        }
        DeploymentResolution::ProjectMismatch {
            actual_project_id,
            expected_project_id,
        } => {
            return failed(
                format!(
                    "Could not verify {host}: Vercel resolved project {actual_project_id}, not {expected_project_id}."
                ),
                completed_mutations,
            );
        }
        DeploymentResolution::Failed { failure } => {
            return failed(
                format!(
                    "Could not verify {host} through Vercel: {}",
                    failure.message()
                ),
                completed_mutations,
            );
        }
    };

    let mut trusted_sources_grant: Option<TrustedSourceGrant> = None;
    if configure_trusted_sources {
        let preparation = deps
            .prepare_trusted_source_access(PrepareTrustedSourcesRequest {
                workspace_root: workspace_root.clone(),
                target: target.clone(),
                prompter: Arc::clone(&prompter),
                signal: signal.clone(),
            })
            .await;
        if is_cancelled(&signal) {
            return cancelled(completed_mutations);
        }
        match preparation {
            TrustedSourcePreparation::Unchanged => {}
            TrustedSourcePreparation::Approved { grant } => trusted_sources_grant = Some(grant),
            TrustedSourcePreparation::Cancelled => return cancelled(completed_mutations),
            TrustedSourcePreparation::Failed { message } => {
                return failed(message, completed_mutations);
            }
        }
    }

    if is_cancelled(&signal) {
        return cancelled(completed_mutations);
    }
    if let Some(grant) = trusted_sources_grant {
        // Once a mutation is in flight it must be allowed to finish: cancellation past this
        // point is reported as a real success/failure, never silently discarded, so the caller
        // always knows the Trusted Sources policy was (or was not) actually changed.
        let application = deps
            .apply_trusted_source_access(ApplyTrustedSourcesRequest {
                workspace_root: workspace_root.clone(),
                grant,
                signal: signal.clone(),
            })
            .await;
        match application {
            TrustedSourceApplication::Unchanged => {}
            TrustedSourceApplication::Updated {
                target_project_name,
            } => {
                completed_mutations.push(RemoteAuthCompletedMutation::TrustedSourcesUpdated {
                    target_project_name,
                });
            }
            TrustedSourceApplication::Failed { message } => {
                return failed(message, completed_mutations);
            }
        }
    }

    let token_resolution = deps
        .resolve_oidc_token(OidcTokenRequest {
            owner_id: target.deployment.owner_id.clone(),
            project_id: target.deployment.project_id.clone(),
            force_refresh: true,
        })
        .await;
    let token = match &token_resolution {
        DevelopmentOidcTokenResolution::Resolved { token } => token.trim().to_string(),
        other => {
            return failed(
                format_development_oidc_token_failure(other),
                completed_mutations,
            );
        }
    };

    let token_state = Arc::new(Mutex::new(token));
    let deployment = target.deployment.clone();
    let resolve_token: ResolveTokenFn = {
        let token_state = Arc::clone(&token_state);
        Arc::new(move || -> TokenFuture {
            let token_state = Arc::clone(&token_state);
            let deps = Arc::clone(&deps);
            let deployment = deployment.clone();
            Box::pin(async move {
                let refreshed = deps
                    .resolve_oidc_token(OidcTokenRequest {
                        owner_id: deployment.owner_id,
                        project_id: deployment.project_id,
                        force_refresh: false,
                    })
                    .await;
                if let DevelopmentOidcTokenResolution::Resolved { token } = refreshed {
                    *token_state.lock().unwrap() = token.trim().to_string();
                }
                token_state.lock().unwrap().clone()
            })
        })
    };

    RemoteAuthPreparation::Prepared {
        target,
        resolve_token,
        completed_mutations,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_connection_types::ResolvedDeploymentIdentity;
    use crate::vercel_trusted_sources::SingleSelectOptions;
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    const HOST: &str = "vpoke.playground-vercel.tools";
    const SERVER_URL: &str = "https://vpoke.playground-vercel.tools/";
    const OWNER_ID: &str = "team_acme";
    const PROJECT_ID: &str = "prj_remote";

    struct NullPrompter;
    impl Prompter for NullPrompter {
        fn select<'a>(&'a self, _request: SingleSelectOptions) -> RemoteFuture<'a, String> {
            Box::pin(async { "continue".to_string() })
        }
    }

    fn deployment_target(project_id: &str, owner_id: &str) -> VerifiedDeploymentTarget {
        VerifiedDeploymentTarget {
            deployment: ResolvedDeploymentIdentity {
                owner_id: owner_id.into(),
                project_id: project_id.into(),
                project_name: "remote-agent".into(),
                environment: "production".into(),
            },
        }
    }

    /// A configurable [`RemoteAuthDeps`] fake mirroring `remote-auth.test.ts`'s harness: each
    /// dependency either returns one fixed outcome or pops the next of a scripted sequence, and
    /// every call is logged so tests can assert both the outcome and which steps ran.
    struct FakeDeps {
        logins: StdMutex<VecDeque<LoginFlowResult>>,
        deployments: StdMutex<VecDeque<DeploymentResolution>>,
        pick_team: PickTeamOutcome,
        token: StdMutex<Option<String>>,
        preparation: TrustedSourcePreparation,
        application: TrustedSourceApplication,
        operations: StdMutex<Vec<&'static str>>,
    }

    impl FakeDeps {
        fn new() -> Self {
            Self {
                logins: StdMutex::new(VecDeque::from([LoginFlowResult::Already])),
                deployments: StdMutex::new(VecDeque::from([DeploymentResolution::Resolved {
                    target: deployment_target(PROJECT_ID, OWNER_ID),
                }])),
                pick_team: PickTeamOutcome::Cancelled,
                token: StdMutex::new(Some("token-value".to_string())),
                preparation: TrustedSourcePreparation::Unchanged,
                application: TrustedSourceApplication::Unchanged,
                operations: StdMutex::new(Vec::new()),
            }
        }

        fn logins(mut self, logins: Vec<LoginFlowResult>) -> Self {
            self.logins = StdMutex::new(logins.into());
            self
        }

        fn deployments(mut self, deployments: Vec<DeploymentResolution>) -> Self {
            self.deployments = StdMutex::new(deployments.into());
            self
        }

        fn pick_team(mut self, outcome: PickTeamOutcome) -> Self {
            self.pick_team = outcome;
            self
        }

        fn token(mut self, token: Option<&str>) -> Self {
            self.token = StdMutex::new(token.map(str::to_string));
            self
        }

        fn preparation(mut self, preparation: TrustedSourcePreparation) -> Self {
            self.preparation = preparation;
            self
        }

        fn application(mut self, application: TrustedSourceApplication) -> Self {
            self.application = application;
            self
        }
    }

    impl RemoteAuthDeps for FakeDeps {
        fn run_login_flow<'a>(
            &'a self,
            _app_root: &'a str,
            _prompter: Arc<dyn Prompter>,
            _signal: Option<CancelSignal>,
            allow_login: bool,
        ) -> RemoteFuture<'a, LoginFlowResult> {
            assert!(
                !allow_login,
                "runRemoteAuthFlow must never allow an interactive login itself"
            );
            self.operations.lock().unwrap().push("login");
            let result = self
                .logins
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(LoginFlowResult::Already);
            Box::pin(async move { result })
        }

        fn pick_team<'a>(
            &'a self,
            _prompter: Arc<dyn Prompter>,
            _workspace_root: &'a str,
            _current_team: Option<&'a str>,
            options: PickTeamOptions<'a>,
        ) -> RemoteFuture<'a, PickTeamOutcome> {
            self.operations.lock().unwrap().push("team");
            let message = (options.select_message)("Current Team");
            assert!(message.contains(HOST) && message.contains("Current Team"));
            let outcome = self.pick_team.clone();
            Box::pin(async move { outcome })
        }

        fn resolve_deployment(
            &self,
            input: ResolveDeploymentInput,
        ) -> RemoteFuture<'_, DeploymentResolution> {
            self.operations.lock().unwrap().push("deployment");
            assert_eq!(input.host, HOST);
            let next = self
                .deployments
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(DeploymentResolution::NotFound);
            Box::pin(async move { next })
        }

        fn resolve_oidc_token(
            &self,
            _input: OidcTokenRequest,
        ) -> RemoteFuture<'_, DevelopmentOidcTokenResolution> {
            self.operations.lock().unwrap().push("token");
            let token = self.token.lock().unwrap().clone();
            Box::pin(async move {
                match token {
                    Some(token) => DevelopmentOidcTokenResolution::Resolved { token },
                    None => DevelopmentOidcTokenResolution::ResolutionFailed {
                        message: "Vercel did not issue an OIDC token.".to_string(),
                    },
                }
            })
        }

        fn prepare_trusted_source_access(
            &self,
            _request: PrepareTrustedSourcesRequest,
        ) -> RemoteFuture<'_, TrustedSourcePreparation> {
            self.operations.lock().unwrap().push("prepare-ts");
            let preparation = self.preparation.clone();
            Box::pin(async move { preparation })
        }

        fn apply_trusted_source_access(
            &self,
            _request: ApplyTrustedSourcesRequest,
        ) -> RemoteFuture<'_, TrustedSourceApplication> {
            self.operations.lock().unwrap().push("apply-ts");
            let application = self.application.clone();
            Box::pin(async move { application })
        }
    }

    fn run(
        deps: FakeDeps,
        configure_trusted_sources: bool,
        signal: Option<CancelSignal>,
    ) -> (RemoteAuthPreparation, Vec<&'static str>) {
        let deps = Arc::new(deps);
        let operations_handle = Arc::clone(&deps);
        let result = futures::executor::block_on(run_remote_auth_flow(RunRemoteAuthFlowInput {
            workspace_root: "/app/weather-agent".into(),
            server_url: SERVER_URL.into(),
            configure_trusted_sources,
            prompter: Arc::new(NullPrompter),
            signal,
            deps: deps as Arc<dyn RemoteAuthDeps>,
        }));
        let operations = operations_handle.operations.lock().unwrap().clone();
        (result, operations)
    }

    #[test]
    fn resolves_the_deployment_from_the_url_and_prepares_the_session_token() {
        let (result, operations) = run(FakeDeps::new(), false, None);
        assert_eq!(result.kind(), "prepared");
        assert_eq!(operations, vec!["login", "deployment", "token"]);
    }

    #[test]
    fn selects_a_team_when_the_unscoped_deployment_lookup_misses() {
        let deps = FakeDeps::new()
            .deployments(vec![
                DeploymentResolution::NotFound,
                DeploymentResolution::Resolved {
                    target: deployment_target("prj_e0", "team_labs"),
                },
            ])
            .pick_team(PickTeamOutcome::Selected("labs".to_string()));
        let (result, operations) = run(deps, false, None);
        assert_eq!(result.kind(), "prepared");
        assert_eq!(
            operations,
            vec!["login", "deployment", "team", "deployment", "token"]
        );
    }

    #[test]
    fn does_not_open_another_login_when_remote_access_is_forbidden() {
        let deps = FakeDeps::new().deployments(vec![DeploymentResolution::Forbidden]);
        let (result, operations) = run(deps, false, None);
        assert_eq!(result.kind(), "failed");
        assert_eq!(operations, vec!["login", "deployment"]);
    }

    #[test]
    fn gets_trusted_sources_consent_applies_it_then_requests_the_session_token() {
        let deps = FakeDeps::new()
            .preparation(TrustedSourcePreparation::Approved {
                grant: TrustedSourceGrant {
                    owner_id: OWNER_ID.into(),
                    project_id: PROJECT_ID.into(),
                    project_name: "remote-agent".into(),
                    target_environment: "production".into(),
                },
            })
            .application(TrustedSourceApplication::Updated {
                target_project_name: "remote-agent".into(),
            });
        let (result, operations) = run(deps, true, None);
        assert_eq!(result.kind(), "prepared");
        assert_eq!(
            operations,
            vec!["login", "deployment", "prepare-ts", "apply-ts", "token"]
        );
    }

    #[test]
    fn returns_a_live_token_resolver_that_refreshes_the_project_scoped_token() {
        let deps = FakeDeps::new();
        let (result, _operations) = run(deps, false, None);
        let RemoteAuthPreparation::Prepared { resolve_token, .. } = result else {
            panic!("expected prepared");
        };
        let refreshed = futures::executor::block_on(resolve_token());
        assert_eq!(refreshed, "token-value");
    }

    #[test]
    fn cancels_when_login_is_cancelled() {
        let deps = FakeDeps::new().logins(vec![LoginFlowResult::Cancelled]);
        let (result, operations) = run(deps, false, None);
        assert!(
            matches!(result, RemoteAuthPreparation::Cancelled { completed_mutations } if completed_mutations.is_empty())
        );
        assert!(!operations.contains(&"deployment"));
    }

    #[test]
    fn cancels_trusted_sources_consent_before_changing_remote_access() {
        let deps = FakeDeps::new().preparation(TrustedSourcePreparation::Cancelled);
        let (result, operations) = run(deps, true, None);
        assert!(
            matches!(result, RemoteAuthPreparation::Cancelled { completed_mutations } if completed_mutations.is_empty())
        );
        assert!(!operations.contains(&"apply-ts"));
        assert!(!operations.contains(&"token"));
    }

    #[test]
    fn cancels_an_abort_that_arrives_before_the_first_mutation() {
        let signal = CancelSignal::new();
        signal.cancel();
        let deps = FakeDeps::new();
        let (result, operations) = run(deps, false, Some(signal));
        assert!(
            matches!(result, RemoteAuthPreparation::Cancelled { completed_mutations } if completed_mutations.is_empty())
        );
        assert!(!operations.contains(&"token"));
    }

    #[test]
    fn reports_the_vercel_cli_missing_failure() {
        let deps = FakeDeps::new().logins(vec![LoginFlowResult::CliMissing]);
        let (result, _operations) = run(deps, false, None);
        match result {
            RemoteAuthPreparation::Failed { message, .. } => {
                assert!(message.contains("not installed"))
            }
            other => panic!("expected failed, got {other:?}"),
        }
    }

    #[test]
    fn reports_the_deployment_not_found_failure() {
        // The team picker must succeed so the flow retries the resolution with an explicit
        // scope; only when *that* retry also misses does eve report "not found" as a terminal
        // failure rather than falling through to the team-selection cancellation path.
        let deps = FakeDeps::new()
            .deployments(vec![
                DeploymentResolution::NotFound,
                DeploymentResolution::NotFound,
            ])
            .pick_team(PickTeamOutcome::Selected("labs".to_string()));
        let (result, _operations) = run(deps, false, None);
        match result {
            RemoteAuthPreparation::Failed { message, .. } => {
                assert!(message.contains("selected Vercel team"))
            }
            other => panic!("expected failed, got {other:?}"),
        }
    }

    #[test]
    fn reports_access_still_forbidden_after_reauth() {
        let deps = FakeDeps::new()
            .logins(vec![LoginFlowResult::Already, LoginFlowResult::Already])
            .deployments(vec![
                DeploymentResolution::Forbidden,
                DeploymentResolution::Forbidden,
            ]);
        let (result, _operations) = run(deps, false, None);
        match result {
            RemoteAuthPreparation::Failed { message, .. } => {
                assert!(message.contains("Check your team access"))
            }
            other => panic!("expected failed, got {other:?}"),
        }
    }

    #[test]
    fn reports_the_deployment_verification_failure() {
        let deps = FakeDeps::new().deployments(vec![DeploymentResolution::Failed {
            failure: crate::remote_connection_types::DeploymentResolutionFailure::Api {
                message: "boom".into(),
                code: 1,
                stdout: String::new(),
                stderr: String::new(),
            },
        }]);
        let (result, _operations) = run(deps, false, None);
        match result {
            RemoteAuthPreparation::Failed { message, .. } => {
                assert!(message.contains("Could not verify"))
            }
            other => panic!("expected failed, got {other:?}"),
        }
    }

    #[test]
    fn reports_the_oidc_token_failure() {
        let deps = FakeDeps::new().token(None);
        let (result, _operations) = run(deps, false, None);
        match result {
            RemoteAuthPreparation::Failed { message, .. } => {
                assert!(message.contains("did not issue an OIDC token"))
            }
            other => panic!("expected failed, got {other:?}"),
        }
    }

    #[test]
    fn reports_the_trusted_sources_preparation_failure() {
        let deps = FakeDeps::new().preparation(TrustedSourcePreparation::Failed {
            message: "Vercel rejected the policy update.".into(),
        });
        let (result, _operations) = run(deps, true, None);
        match result {
            RemoteAuthPreparation::Failed { message, .. } => {
                assert!(message.contains("Vercel rejected the policy update"))
            }
            other => panic!("expected failed, got {other:?}"),
        }
    }

    #[test]
    fn reports_the_trusted_sources_apply_failure() {
        let deps = FakeDeps::new()
            .preparation(TrustedSourcePreparation::Approved {
                grant: TrustedSourceGrant {
                    owner_id: OWNER_ID.into(),
                    project_id: PROJECT_ID.into(),
                    project_name: "remote-agent".into(),
                    target_environment: "production".into(),
                },
            })
            .application(TrustedSourceApplication::Failed {
                message: "Vercel rejected the policy update.".into(),
            });
        let (result, _operations) = run(deps, true, None);
        match result {
            RemoteAuthPreparation::Failed { message, .. } => {
                assert!(message.contains("Vercel rejected the policy update"))
            }
            other => panic!("expected failed, got {other:?}"),
        }
    }
}
