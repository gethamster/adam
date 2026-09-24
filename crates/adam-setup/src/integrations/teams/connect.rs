//! Microsoft Teams Connect wiring (eve `setup/integrations/teams/connect.ts`).
//!
//! Note: the setup itself no longer authorizes through these deps. Its authorize step stores the
//! channel credentials in the agent vault (`crate::integrations::shared::channel_credentials`)
//! and the generated module reads them with `adam::channels::credential`. The broker deps below
//! stay available to a caller that brokers the credential over OAuth instead.
//!
//! Same replacement as `discord/connect.rs`'s module doc: no Vercel Connect connector directory,
//! so [`teams_connector_deps`] builds the broker-backed
//! [`crate::connection_connector::ConnectionConnectorDeps`] `teams/setup.rs`'s
//! `DefaultTeamsSetupDeps::connector_deps` can wire in. [`TEAMS_TRIGGER_PATH`] is ported verbatim;
//! eve's connector-list JSON parsing (`parseCreatedTeamsConnector`) has no adam analog.
//!
//! eve's `connect.test.ts` for this module is adapted with no adam equivalent (Vercel-CLI
//! subprocess connector creation and its recovery-command error path, replaced wholesale by the
//! broker connection above): "parses a connector created by the Vercel CLI"; "delegates app
//! creation to Connect and registers the trigger destination"; "reports the recovery command when
//! trigger registration fails".

use std::sync::Arc;

use adam_definitions::connection::ConnectionPrincipal;
use adam_oauth::OAuthBroker;

use crate::SetupResult;
use crate::connect_provisioning::webhook_trigger_url;
use crate::connection_connector::{BrokerConnectionConnectorDeps, ConnectionConnectorDeps};
use crate::deploy::DeployResolution;
use crate::integrations::types::BoxFuture;

/// eve `TEAMS_TRIGGER_PATH`.
pub const TEAMS_TRIGGER_PATH: &str = "/eve/v1/teams";

/// The URL the Teams bot's messaging endpoint should be configured with, once the agent is
/// deployed.
pub fn teams_webhook_url(resolution: &DeployResolution) -> Option<String> {
    webhook_trigger_url(resolution, TEAMS_TRIGGER_PATH)
}

/// Builds the broker-backed credential step for Microsoft Teams.
#[allow(clippy::type_complexity)]
pub fn teams_connector_deps(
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
    fn builds_the_messaging_endpoint_url_once_deployed() {
        let resolution = DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: "https://agent.example".to_string(),
        };
        assert_eq!(
            teams_webhook_url(&resolution).as_deref(),
            Some("https://agent.example/eve/v1/teams")
        );
    }

    #[test]
    fn reports_no_url_before_deployment() {
        assert_eq!(teams_webhook_url(&DeployResolution::Unresolved), None);
    }
}
