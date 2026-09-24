//! GitHub Connect wiring (eve `setup/integrations/github/connect.ts`).
//!
//! Note: the setup itself no longer authorizes through these deps. Its authorize step stores the
//! channel credentials in the agent vault (`crate::integrations::shared::channel_credentials`)
//! and the generated module reads them with `adam::channels::credential`. The broker deps below
//! stay available to a caller that brokers the credential over OAuth instead.
//!
//! Same replacement as `discord/connect.rs`'s module doc: no Vercel Connect connector directory
//! to list or create, so [`github_connector_deps`] builds the broker-backed
//! [`crate::connection_connector::ConnectionConnectorDeps`] `github/setup.rs`'s
//! `DefaultGitHubSetupDeps::connector_deps` can wire in. [`GITHUB_TRIGGER_PATH`] is ported
//! verbatim; eve's connector-detail JSON parsing (`GitHubConnectorRef.appSlug` resolved from the
//! connector's `data.slug`) has no adam analog — the generated channel module already carries the
//! bot's display name (see `github/setup.rs`'s `render_github_channel`), so no separate app-slug
//! lookup is needed.
//!
//! `connect.test.ts`'s cases both exercise `parseCreatedGitHubConnector`/
//! `provisionGitHubConnector` and the `vercel connect create/attach github` CLI calls — adam's
//! GitHub Connect step never goes through a Vercel-Connect-shaped connector, so every case is
//! **adapted**: "parses an app-scoped GitHub connector"; "creates the connector and replaces its
//! trigger".

use std::sync::Arc;

use adam_definitions::connection::ConnectionPrincipal;
use adam_oauth::OAuthBroker;

use crate::SetupResult;
use crate::connect_provisioning::webhook_trigger_url;
use crate::connection_connector::{BrokerConnectionConnectorDeps, ConnectionConnectorDeps};
use crate::deploy::DeployResolution;
use crate::integrations::types::BoxFuture;

/// eve `GITHUB_TRIGGER_PATH`.
pub const GITHUB_TRIGGER_PATH: &str = "/eve/v1/github";

/// The URL GitHub's App webhook should be configured with, once the agent is deployed.
pub fn github_webhook_url(resolution: &DeployResolution) -> Option<String> {
    webhook_trigger_url(resolution, GITHUB_TRIGGER_PATH)
}

/// Builds the broker-backed credential step for GitHub.
#[allow(clippy::type_complexity)]
pub fn github_connector_deps(
    broker: Arc<OAuthBroker>,
    principal: ConnectionPrincipal,
    await_callback: Arc<
        dyn Fn(
                String,
            )
                -> BoxFuture<'static, SetupResult<std::collections::BTreeMap<String, String>>>
            + Send
            + Sync,
    >,
) -> Arc<dyn ConnectionConnectorDeps> {
    Arc::new(BrokerConnectionConnectorDeps {
        broker,
        principal,
        await_callback,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployTargetKind;

    #[test]
    fn builds_the_webhook_url_once_deployed() {
        let resolution = DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: "https://agent.example".to_string(),
        };
        assert_eq!(
            github_webhook_url(&resolution).as_deref(),
            Some("https://agent.example/eve/v1/github")
        );
    }

    #[test]
    fn reports_no_url_before_deployment() {
        assert_eq!(github_webhook_url(&DeployResolution::Unresolved), None);
    }
}
