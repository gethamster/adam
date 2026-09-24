//! Photon Connect wiring (eve `setup/integrations/photon/connect.ts`).
//!
//! Note: the setup itself no longer authorizes through these deps. Its authorize step stores the
//! channel credentials in the agent vault (`crate::integrations::shared::channel_credentials`)
//! and the generated module reads them with `adam::channels::credential`. The broker deps below
//! stay available to a caller that brokers the credential over OAuth instead.
//!
//! eve's version provisions a native Vercel Connect connector for a managed Photon project.
//! adam's Photon flow ([`super::setup_flow`], [`super::management`]) provisions the Photon
//! project itself through Photon's own device-code handshake and does not go through a
//! Vercel-Connect-shaped connector at all, so there is nothing left here to wrap in the
//! broker-backed [`crate::connection_connector::ConnectionConnectorDeps`] seam the other
//! providers use — [`photon_connector_deps`] is kept for interface parity with the sibling
//! `connect.rs` modules (a caller wiring adam-oauth generically across every integration can
//! still reach one), but neither `setup_flow.rs` nor `management.rs` calls it.
//! [`PHOTON_TRIGGER_PATH`] is ported verbatim.
//!
//! `connect.test.ts`'s cases all exercise `parseCreatedPhotonConnector` /
//! `provisionPhotonConnector` and the `vercel connect create/detach/attach photon` CLI calls —
//! adam's Photon flow never goes through a Vercel-Connect-shaped connector, so there is nothing
//! to parse or provision here, and every case is **adapted**: "parses an app-scoped connector";
//! "includes Vercel stderr when connector creation fails"; "creates a native connector, detaches,
//! then attaches the routed trigger"; "rejects empty connector identifiers"; "fails closed when
//! the default trigger destination cannot be removed".

use std::sync::Arc;

use adam_definitions::connection::ConnectionPrincipal;
use adam_oauth::OAuthBroker;

use crate::SetupResult;
use crate::connect_provisioning::webhook_trigger_url;
use crate::connection_connector::{BrokerConnectionConnectorDeps, ConnectionConnectorDeps};
use crate::deploy::DeployResolution;
use crate::integrations::types::BoxFuture;

/// eve `PHOTON_CONNECT_SERVICE`.
pub const PHOTON_CONNECT_SERVICE: &str = "photon";

/// eve `PHOTON_TRIGGER_PATH`.
pub const PHOTON_TRIGGER_PATH: &str = "/eve/v1/photon";

/// The URL Photon's webhook should be configured with, once the agent is deployed.
pub fn photon_webhook_url(resolution: &DeployResolution) -> Option<String> {
    webhook_trigger_url(resolution, PHOTON_TRIGGER_PATH)
}

/// Builds the broker-backed credential step for Photon, kept for parity (see the module doc for
/// why nothing in this integration calls it today).
#[allow(clippy::type_complexity)]
pub fn photon_connector_deps(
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
            photon_webhook_url(&resolution).as_deref(),
            Some("https://agent.example/eve/v1/photon")
        );
    }

    #[test]
    fn reports_no_url_before_deployment() {
        assert_eq!(photon_webhook_url(&DeployResolution::Unresolved), None);
    }
}
