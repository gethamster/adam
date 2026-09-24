//! Linear Connect wiring (eve `setup/integrations/linear/connect.ts`).
//!
//! eve's version provisions a Vercel Connect connector and attaches
//! [`LINEAR_TRIGGER_PATH`] as its webhook destination, because eve's Linear channel is
//! webhook-triggered (`AgentSessionEvent`). adam's Linear integration is a **connection**
//! (`super::setup`'s deliberate divergence from eve, documented there): the agent calls Linear's
//! MCP server on demand rather than receiving pushed webhook events, so there is no trigger
//! destination to wire up at all — [`LINEAR_TRIGGER_PATH`] is kept only as a documented
//! historical constant (eve's channel design used it) and is not referenced by the connection
//! flow. What remains genuinely portable — resolving a broker-backed credential — already lives
//! in [`crate::connection_connector::BrokerConnectionConnectorDeps`], which `linear/setup.rs`
//! wires directly rather than through a Linear-specific wrapper, since a Linear MCP connection
//! needs nothing provider-specific beyond the scope name.
//!
//! eve's `connect.test.ts` for this module is adapted with no adam equivalent (Vercel-CLI
//! subprocess connector JSON parsing/creation, replaced wholesale by the broker connection
//! above): "parses an app-scoped Linear connector"; "finds an existing Linear connector";
//! "creates the connector and replaces its trigger".

/// eve `LINEAR_TRIGGER_PATH`, kept for parity even though adam's connection design (see the
/// module doc) has no trigger to attach it to.
pub const LINEAR_TRIGGER_PATH: &str = "/eve/v1/linear";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_eves_trigger_path_constant() {
        assert_eq!(LINEAR_TRIGGER_PATH, "/eve/v1/linear");
    }
}
