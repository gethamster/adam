//! Linq Connect wiring (eve `setup/integrations/linq/connect.ts`).
//!
//! Note: the setup itself no longer authorizes through these deps. Its authorize step stores the
//! channel credentials in the agent vault (`crate::integrations::shared::channel_credentials`)
//! and the generated module reads them with `adam::channels::credential`. The broker deps below
//! stay available to a caller that brokers the credential over OAuth instead.
//!
//! Same replacement as `discord/connect.rs`'s module doc: no Vercel Connect connector directory,
//! so [`linq_connector_deps`] builds the broker-backed
//! [`crate::connection_connector::ConnectionConnectorDeps`] `linq/setup.rs`'s
//! `DefaultLinqSetupDeps::connector_deps` can wire in. [`LINQ_TRIGGER_PATH`] and
//! [`LINQ_TRIGGER_EVENTS`] are ported verbatim; eve's connector-list JSON parsing has no adam
//! analog.
//!
//! `connect.test.ts`'s cases both exercise `parseCreatedLinqConnector`/`provisionLinqConnector`
//! and the `vercel connect create linq --data @-` CLI call — adam's Linq Connect step never goes
//! through a Vercel-Connect-shaped connector, so every case is **adapted**: "parses the
//! provisioned phone number"; "creates a connector for an existing Linq account without exposing
//! its token in argv".

use std::sync::Arc;

use adam_definitions::connection::ConnectionPrincipal;
use adam_oauth::OAuthBroker;

use crate::SetupResult;
use crate::connect_provisioning::webhook_trigger_url;
use crate::connection_connector::{BrokerConnectionConnectorDeps, ConnectionConnectorDeps};
use crate::deploy::DeployResolution;
use crate::integrations::types::BoxFuture;

/// eve `LINQ_TRIGGER_PATH`.
pub const LINQ_TRIGGER_PATH: &str = "/eve/v1/linq";

/// eve `LINQ_TRIGGER_EVENTS`.
pub const LINQ_TRIGGER_EVENTS: &[&str] =
    &["message.received", "reaction.added", "reaction.removed"];

/// The URL Linq's webhook subscription should be configured with, once the agent is deployed.
pub fn linq_webhook_url(resolution: &DeployResolution) -> Option<String> {
    webhook_trigger_url(resolution, LINQ_TRIGGER_PATH)
}

/// Builds the broker-backed credential step for a managed Linq line.
#[allow(clippy::type_complexity)]
pub fn linq_connector_deps(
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
    fn declares_the_three_linq_webhook_events() {
        assert_eq!(
            LINQ_TRIGGER_EVENTS,
            &["message.received", "reaction.added", "reaction.removed"]
        );
    }

    #[test]
    fn builds_the_webhook_url_once_deployed() {
        let resolution = DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: "https://agent.example".to_string(),
        };
        assert_eq!(
            linq_webhook_url(&resolution).as_deref(),
            Some("https://agent.example/eve/v1/linq")
        );
    }

    #[test]
    fn reports_no_url_before_deployment() {
        assert_eq!(linq_webhook_url(&DeployResolution::Unresolved), None);
    }
}
