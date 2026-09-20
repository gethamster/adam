//! Reconstruction-stable identity for one resolved connection instance
//! (`runtime/connections/instance-identity.ts`).

use adam_definitions::connection::ConnectionProtocol;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};

/// Inputs to [`create_connection_instance_id`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionInstanceIdInput<'a> {
    pub connection_name: &'a str,
    pub instance_key: Option<&'a str>,
    pub protocol: ConnectionProtocol,
    pub source_id: &'a str,
    pub url: &'a str,
}

/// Builds the opaque, reconstruction-stable identity for one resolved connection instance.
pub fn create_connection_instance_id(input: ConnectionInstanceIdInput<'_>) -> String {
    let protocol = match input.protocol {
        ConnectionProtocol::Mcp => "mcp",
        ConnectionProtocol::OpenApi => "openapi",
    };
    let payload = serde_json::to_string(&[
        input.source_id,
        input.connection_name,
        protocol,
        input.url,
        input.instance_key.unwrap_or(""),
    ])
    .expect("serializes");
    let digest = Sha256::digest(payload.as_bytes());
    format!("connection:{}", URL_SAFE_NO_PAD.encode(digest))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input<'a>(instance_key: Option<&'a str>) -> ConnectionInstanceIdInput<'a> {
        ConnectionInstanceIdInput {
            connection_name: "linear",
            instance_key,
            protocol: ConnectionProtocol::Mcp,
            source_id: "source-1",
            url: "https://mcp.linear.app/mcp",
        }
    }

    #[test]
    fn is_stable_across_reconstruction() {
        assert_eq!(
            create_connection_instance_id(input(None)),
            create_connection_instance_id(input(None))
        );
        assert!(create_connection_instance_id(input(None)).starts_with("connection:"));
    }

    #[test]
    fn changes_with_the_instance_key() {
        assert_ne!(
            create_connection_instance_id(input(None)),
            create_connection_instance_id(input(Some("acme")))
        );
    }

    #[test]
    fn changes_with_the_protocol() {
        let mut openapi = input(None);
        openapi.protocol = ConnectionProtocol::OpenApi;
        assert_ne!(
            create_connection_instance_id(input(None)),
            create_connection_instance_id(openapi)
        );
    }

    #[test]
    fn uses_url_safe_base64_without_padding() {
        let id = create_connection_instance_id(input(Some("acme")));
        let digest = id.strip_prefix("connection:").expect("prefix");
        assert!(!digest.contains('='));
        assert!(!digest.contains('+'));
        assert!(!digest.contains('/'));
    }
}
