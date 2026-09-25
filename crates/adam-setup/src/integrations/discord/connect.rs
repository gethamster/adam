//! Discord Connect wiring (eve `setup/integrations/discord/connect.ts`).
//!
//! Note: the setup itself no longer authorizes through these deps. Its authorize step stores the
//! channel credentials in the agent vault (`crate::integrations::shared::channel_credentials`)
//! and the generated module reads them with `adam::channels::credential`. The broker deps below
//! stay available to a caller that brokers the credential over OAuth instead.
//!
//! eve's version provisions and inspects a Vercel Connect connector via the `vercel` CLI. adam
//! replaces that with the `adam-oauth` broker (brief rule 3):
//! [`discord_connector_deps`] builds the [`crate::connection_connector::ConnectionConnectorDeps`]
//! `discord/setup.rs`'s `DefaultDiscordSetupDeps::connector_deps` can wire in once a caller
//! supplies a broker; until then it falls back to
//! `crate::integrations::connector::unconfigured_connector_deps`. eve's `parseCreatedDiscordConnector`
//! / connector-list JSON parsing has no adam equivalent (no connector directory to search) and is
//! not ported; [`DISCORD_TRIGGER_PATH`] is.
//!
//! `connect.test.ts`'s cases both exercise `parseCreatedDiscordConnector`/
//! `provisionDiscordConnector` and the `vercel connect create/attach discord` CLI calls — adam's
//! Discord Connect step never goes through a Vercel-Connect-shaped connector, so every case is
//! **adapted**: "parses an app-scoped Discord connector"; "creates the connector with stdin
//! credentials and replaces its trigger".

use std::sync::Arc;

use adam_definitions::connection::ConnectionPrincipal;
use adam_oauth::OAuthBroker;

use crate::SetupResult;
use crate::connect_provisioning::webhook_trigger_url;
use crate::connection_connector::{BrokerConnectionConnectorDeps, ConnectionConnectorDeps};
use crate::deploy::DeployResolution;
use crate::integrations::types::BoxFuture;

/// eve `DISCORD_TRIGGER_PATH`.
pub const DISCORD_TRIGGER_PATH: &str = "/eve/v1/discord";

/// The URL Discord's Interactions Endpoint should be configured with, once the agent is deployed.
pub fn discord_webhook_url(resolution: &DeployResolution) -> Option<String> {
    webhook_trigger_url(resolution, DISCORD_TRIGGER_PATH)
}

/// Builds the broker-backed credential step for Discord.
#[allow(clippy::type_complexity)]
pub fn discord_connector_deps(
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
    fn builds_the_interactions_endpoint_url_once_deployed() {
        let resolution = DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: "https://agent.example".to_string(),
        };
        assert_eq!(
            discord_webhook_url(&resolution).as_deref(),
            Some("https://agent.example/eve/v1/discord")
        );
    }

    #[test]
    fn reports_no_url_before_deployment() {
        assert_eq!(discord_webhook_url(&DeployResolution::Unresolved), None);
    }
}
