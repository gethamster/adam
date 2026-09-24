//! Inspects a deployed agent to confirm it is the one this directory built
//! (eve `setup/verified-remote-agent.ts` and `setup/verified-remote-client.ts`).
//!
//! eve's pair of files exist to give a locally-running CLI ambient Vercel
//! OIDC credentials for a remote deployment, but only after an exact-origin
//! proof (`resolveVerifiedRemoteDevelopmentClient`'s credential gate) and,
//! failing that, a Vercel SSO / Trusted Sources browser flow
//! (`runRemoteAuthFlow`). adam's deploy targets (`docker`, `systemd`, `fly`,
//! `ssh`) have no such ambient identity broker or SSO boundary to reauthorize
//! against, so this module keeps eve's *inspection shape* — verify the
//! target, then call the agent's own info endpoint — and replaces the OIDC
//! credential gate with the boundary adam actually has: the URL under
//! inspection must match the production URL this project's own
//! [`mod@crate::deploy`] link recorded, exactly as
//! [`crate::project_resolution::detect_deploy_resolution`] resolves it. A
//! `server_url` that does not match is inspected anonymously rather than
//! refused outright (eve's own fallback for an unresolved deployment is the
//! same: proceed unauthenticated rather than block), and there is no
//! interactive reauthentication step to fall back to on failure, since adam
//! has nothing equivalent to Vercel SSO to hand a prompter.
//!
//! `adam-client` (the Rust client SDK with `Client`/`AgentInfoResult`) is not
//! a declared dependency of `adam-setup`, so the info payload here is the raw
//! `/eve/v1/info` JSON body rather than that crate's typed
//! `AgentInfoResult`; swap this module's [`AgentInfo`] alias for the real
//! type once that dependency is added (reported as a missing-dependency
//! finding rather than added directly, per the port's rule against adding
//! dependencies).
//!
//! `setup/verified-remote-client.test.ts`'s 6 cases all exercise
//! `resolveVerifiedRemoteDevelopmentClient`'s per-request composition of a
//! Vercel project/team OIDC token with dynamic `ClientOptions` headers/auth
//! (`options.auth.vercelOidc`, `options.headers()` as a function, an explicit
//! `authorization` header short-circuiting Vercel deployment discovery
//! entirely). adam's [`resolve_verified_remote_client`] has no headers/auth
//! output at all — it only classifies a `server_url` as
//! [`RemoteAgentVerification::Verified`] or `Unverified` against this
//! project's own recorded deploy link, so there is nothing in adam's model
//! for these cases to port onto. All 6 are adapted (Vercel OIDC only):
//! "resolves scoped credentials per request after exact deployment
//! verification"; "exposes the token failure while preserving anonymous
//! fallback"; "preserves explicit non-authorization headers with verified
//! ambient credentials"; "lets explicit authorization bypass ambient
//! credential discovery"; "exposes a missed deployment lookup to callers";
//! "keeps an unverified remote anonymous". The last two look, by title alone,
//! like they might match this module's `treats_an_unlinked_directory_as_unverified`
//! and `treats_a_mismatched_origin_as_unverified` tests below, but eve's
//! `deploymentResolution`/anonymous-headers assertions are about the same
//! Vercel OIDC composition the other four exercise, not about the
//! deploy-link matching this module actually performs.
//!
//! `setup/verified-remote-agent.test.ts`'s 3 cases: "inspects with verified
//! ambient credentials and returns the deployment scope" and "does not start
//! Vercel authentication for an unverified origin returning 401" are ported
//! in substance below (as `inspection_carries_the_verified_deploy_target`
//! and `propagates_a_failed_info_fetch` respectively — the "not called"
//! assertion on `runRemoteAuthFlow` has no adam analogue since
//! `InspectVerifiedRemoteAgentDeps` carries no reauth dependency to call in
//! the first place, which is itself the adapted structural fact). "runs
//! interactive authentication after an authorized origin returns 401" is
//! adapted outright: adam has no interactive Vercel SSO/reauth flow to run.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::SetupResult;
use crate::deploy::DeployResolution;
use crate::project_resolution::{DeployOperationOptions, detect_deploy_resolution};

/// The `/eve/v1/info` response body. See the module doc for why this is raw
/// JSON rather than `adam_client::AgentInfoResult`.
pub type AgentInfo = Value;

/// Verification outcome for one inspected `server_url` (eve's implicit
/// `deploymentResolution` distinction, generalized past Vercel: whether the
/// URL under inspection is the one this project's own deploy link recorded).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteAgentVerification {
    /// `server_url` matches this project's recorded deployment.
    Verified(DeployResolution),
    /// This project has no recorded deployment, or it does not match
    /// `server_url`; the agent is still inspected, just without that proof.
    Unverified,
}

/// A verified remote client: what URL to call and whether it was proven to
/// be this project's own deployment (eve `VerifiedRemoteDevelopmentClient`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedRemoteClient {
    pub server_url: String,
    pub verification: RemoteAgentVerification,
}

/// I/O this module needs to reach a remote agent's info endpoint.
#[async_trait]
pub trait RemoteAgentInfoClient: Send + Sync {
    async fn fetch_info(&self, server_url: &str) -> SetupResult<AgentInfo>;
}

/// Production [`RemoteAgentInfoClient`]: a real `reqwest::Client` hitting
/// `<server_url>/eve/v1/info`.
pub struct ReqwestRemoteAgentInfoClient(pub reqwest::Client);

#[async_trait]
impl RemoteAgentInfoClient for ReqwestRemoteAgentInfoClient {
    async fn fetch_info(&self, server_url: &str) -> SetupResult<AgentInfo> {
        let url = format!("{}/eve/v1/info", server_url.trim_end_matches('/'));
        let response = self
            .0
            .get(url)
            .send()
            .await
            .map_err(|error| crate::SetupError::message(error.to_string()))?;
        if !response.status().is_success() {
            return Err(crate::SetupError::message(format!(
                "Server returned {}.",
                response.status()
            )));
        }
        response
            .json::<Value>()
            .await
            .map_err(|error| crate::SetupError::message(error.to_string()))
    }
}

/// Resolves a verified client for `server_url` against `workspace_root`'s own
/// deploy link (eve `resolveVerifiedRemoteDevelopmentClient`).
pub async fn resolve_verified_remote_client(
    server_url: &str,
    workspace_root: &Path,
    options: &DeployOperationOptions,
) -> SetupResult<VerifiedRemoteClient> {
    let resolution = detect_deploy_resolution(workspace_root, options).await?;
    let verification = match &resolution {
        DeployResolution::Deployed { production_url, .. }
            if same_origin(production_url, server_url) =>
        {
            RemoteAgentVerification::Verified(resolution.clone())
        }
        _ => RemoteAgentVerification::Unverified,
    };
    Ok(VerifiedRemoteClient {
        server_url: server_url.to_string(),
        verification,
    })
}

fn same_origin(recorded: &str, candidate: &str) -> bool {
    let parse = |s: &str| url::Url::parse(s).ok();
    match (parse(recorded), parse(candidate)) {
        (Some(a), Some(b)) => {
            a.scheme() == b.scheme()
                && a.host_str() == b.host_str()
                && a.port_or_known_default() == b.port_or_known_default()
        }
        _ => recorded.trim_end_matches('/') == candidate.trim_end_matches('/'),
    }
}

/// Result of inspecting an authenticated remote agent (eve
/// `VerifiedRemoteAgentInspection`). `vercel_scope` becomes `deploy_target`:
/// the verified deploy target kind to retain when reconnecting to the same
/// deployment, the closest adam analog to eve's Vercel scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedRemoteAgentInspection {
    pub info: AgentInfo,
    pub deploy_target: Option<crate::deploy::DeployTargetKind>,
}

/// Dependencies for [`inspect_verified_remote_agent`] (eve
/// `InspectVerifiedRemoteAgentDeps`, minus `runRemoteAuthFlow`: see the
/// module doc for why there is nothing to reauthenticate against here).
#[derive(Clone)]
pub struct InspectVerifiedRemoteAgentDeps {
    pub client: Arc<dyn RemoteAgentInfoClient>,
}

/// Inspects a remote agent at `server_url`, verifying it against
/// `workspace_root`'s own recorded deployment first (eve
/// `inspectVerifiedRemoteAgent`).
pub async fn inspect_verified_remote_agent(
    server_url: &str,
    workspace_root: &Path,
    deps: &InspectVerifiedRemoteAgentDeps,
    options: &DeployOperationOptions,
) -> SetupResult<VerifiedRemoteAgentInspection> {
    let verified = resolve_verified_remote_client(server_url, workspace_root, options).await?;
    let info = deps.client.fetch_info(&verified.server_url).await?;
    let deploy_target = match verified.verification {
        RemoteAgentVerification::Verified(resolution) => resolution.target(),
        RemoteAgentVerification::Unverified => None,
    };
    Ok(VerifiedRemoteAgentInspection {
        info,
        deploy_target,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::{DeployConfig, DeployLink, DeployTargetKind, write_deploy_link};
    use crate::step::Signal;
    use serde_json::json;

    struct StubClient {
        response: SetupResult<AgentInfo>,
    }

    #[async_trait]
    impl RemoteAgentInfoClient for StubClient {
        async fn fetch_info(&self, _server_url: &str) -> SetupResult<AgentInfo> {
            match &self.response {
                Ok(value) => Ok(value.clone()),
                Err(_) => Err(crate::SetupError::message("boom")),
            }
        }
    }

    fn link(url: &str) -> DeployLink {
        DeployLink {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            config: DeployConfig {
                url: Some(url.to_string()),
                ..DeployConfig::default()
            },
        }
    }

    #[tokio::test]
    async fn verifies_a_server_url_matching_the_recorded_deployment() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_deploy_link(dir.path(), &link("https://agent.example")).expect("write");
        let client = resolve_verified_remote_client(
            "https://agent.example/path",
            dir.path(),
            &DeployOperationOptions::default(),
        )
        .await
        .expect("resolved");
        assert!(matches!(
            client.verification,
            RemoteAgentVerification::Verified(_)
        ));
    }

    #[tokio::test]
    async fn treats_a_mismatched_origin_as_unverified() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_deploy_link(dir.path(), &link("https://agent.example")).expect("write");
        let client = resolve_verified_remote_client(
            "https://someone-elses-agent.example",
            dir.path(),
            &DeployOperationOptions::default(),
        )
        .await
        .expect("resolved");
        assert_eq!(client.verification, RemoteAgentVerification::Unverified);
    }

    #[tokio::test]
    async fn treats_an_unlinked_directory_as_unverified() {
        let dir = tempfile::tempdir().expect("tempdir");
        let client = resolve_verified_remote_client(
            "https://agent.example",
            dir.path(),
            &DeployOperationOptions::default(),
        )
        .await
        .expect("resolved");
        assert_eq!(client.verification, RemoteAgentVerification::Unverified);
    }

    /// eve title: "inspects with verified ambient credentials and returns the
    /// deployment scope".
    #[tokio::test]
    async fn inspection_carries_the_verified_deploy_target() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_deploy_link(dir.path(), &link("https://agent.example")).expect("write");
        let deps = InspectVerifiedRemoteAgentDeps {
            client: Arc::new(StubClient {
                response: Ok(json!({"agent": {"name": "Weather Agent"}})),
            }),
        };
        let inspection = inspect_verified_remote_agent(
            "https://agent.example",
            dir.path(),
            &deps,
            &DeployOperationOptions::default(),
        )
        .await
        .expect("inspected");
        assert_eq!(inspection.deploy_target, Some(DeployTargetKind::Docker));
        assert_eq!(inspection.info["agent"]["name"], "Weather Agent");
    }

    #[tokio::test]
    async fn inspection_of_an_unverified_url_still_returns_info_without_a_target() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deps = InspectVerifiedRemoteAgentDeps {
            client: Arc::new(StubClient {
                response: Ok(json!({"agent": {"name": "Weather Agent"}})),
            }),
        };
        let inspection = inspect_verified_remote_agent(
            "https://unlinked.example",
            dir.path(),
            &deps,
            &DeployOperationOptions::default(),
        )
        .await
        .expect("inspected");
        assert_eq!(inspection.deploy_target, None);
    }

    /// eve title: "does not start Vercel authentication for an unverified
    /// origin returning 401" (adam has no auth flow to skip; the unverified
    /// error simply propagates).
    #[tokio::test]
    async fn propagates_a_failed_info_fetch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deps = InspectVerifiedRemoteAgentDeps {
            client: Arc::new(StubClient {
                response: Err(crate::SetupError::message("boom")),
            }),
        };
        let error = inspect_verified_remote_agent(
            "https://agent.example",
            dir.path(),
            &deps,
            &DeployOperationOptions::default(),
        )
        .await
        .expect_err("propagated");
        assert!(error.to_string().contains("boom"));
    }

    #[tokio::test]
    async fn honours_an_aborted_signal() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let error = resolve_verified_remote_client(
            "https://agent.example",
            dir.path(),
            &DeployOperationOptions {
                signal,
                ..DeployOperationOptions::default()
            },
        )
        .await
        .expect_err("cancelled");
        assert!(error.is_cancellation());
    }

    #[tokio::test]
    async fn fetches_the_real_info_endpoint_shape_via_wiremock() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/eve/v1/info"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(json!({"agent": {"name": "X"}})),
            )
            .mount(&server)
            .await;
        let client = ReqwestRemoteAgentInfoClient(reqwest::Client::new());
        let info = client.fetch_info(&server.uri()).await.expect("info");
        assert_eq!(info["agent"]["name"], "X");
    }
}
