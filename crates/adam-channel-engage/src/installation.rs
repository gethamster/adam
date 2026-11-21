use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use adam_protocol::SessionAuthContext;
use serde::{Deserialize, Serialize};

use crate::tools::EngageTools;
use crate::{BoardClient, DeliveryLedger, EngageChannelConfig, EngageError};

/// Serializable installation settings. Secrets are resolved separately and never serialized.
#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EngageInstallation {
    pub url: String,
    pub tenant: String,
    pub board: String,
    pub channels: BTreeSet<String>,
    pub ledger_url: String,
    #[serde(default = "watcher")]
    pub profile: String,
    /// Board actor IDs mapped to full, application-approved Adam identities.
    pub principals: BTreeMap<String, SessionAuthContext>,
    #[serde(default = "watcher")]
    pub watcher: String,
    #[serde(default = "route")]
    pub route: String,
}

impl std::fmt::Debug for EngageInstallation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngageInstallation")
            .field("url", &self.url)
            .field("tenant", &self.tenant)
            .field("board", &self.board)
            .field("channels", &self.channels)
            .finish_non_exhaustive()
    }
}

fn watcher() -> String {
    "adam".into()
}
fn route() -> String {
    "/channels/engage".into()
}

impl EngageInstallation {
    /// Reads nonsecret settings from `ENGAGE_CONFIG` JSON and lazily resolves `ENGAGE_TOKEN`.
    /// The token may be rotated without rebuilding channel definitions.
    pub fn from_env() -> Result<Self, EngageError> {
        let json = variable("ENGAGE_CONFIG")?;
        serde_json::from_str(&json).map_err(Into::into)
    }

    pub fn client(&self) -> Result<BoardClient, EngageError> {
        BoardClient::new(
            &self.url,
            Arc::new(|| Box::pin(async { variable("ENGAGE_TOKEN") })),
        )?
        .with_profile(&self.profile)
    }

    pub fn ledger(&self) -> Result<DeliveryLedger, EngageError> {
        DeliveryLedger::lazy(&self.ledger_url)
    }

    pub fn channel_config(&self) -> Result<EngageChannelConfig, EngageError> {
        let principals = self.principals.clone();
        Ok(EngageChannelConfig {
            client: self.client()?,
            ledger: self.ledger()?,
            tenant: self.tenant.clone(),
            board: self.board.clone(),
            channels: self.channels.clone(),
            watcher: self.watcher.clone(),
            route: self.route.clone(),
            principal_for_actor: Arc::new(move |actor| principals.get(actor).cloned()),
        })
    }

    pub fn tools(&self) -> Result<EngageTools, EngageError> {
        EngageTools::new(self.client()?, self.ledger()?, self.channels.clone())
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "installation seam called before execution or from durable steps; secrets resolve lazily during HTTP operations"
)]
fn variable(name: &str) -> Result<String, EngageError> {
    std::env::var(name).map_err(|_| EngageError::Configuration(format!("{name} is required")))
}
