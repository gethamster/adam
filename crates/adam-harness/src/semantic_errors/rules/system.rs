//! `harness/semantic-errors/rules/system.ts`.

use std::sync::Arc;

use crate::semantic_errors::rule::{
    RuleText, SemanticErrorRule, SemanticErrorTag, code_is, message_is,
};

const NETWORK_ERROR_CODES: &[&str] = &[
    "ECONNREFUSED",
    "ECONNRESET",
    "EAI_AGAIN",
    "ENOTFOUND",
    "EPIPE",
    "ETIMEDOUT",
    "UND_ERR_BODY_TIMEOUT",
    "UND_ERR_CONNECT_TIMEOUT",
    "UND_ERR_HEADERS_TIMEOUT",
    "UND_ERR_SOCKET",
];

const NETWORK_FAILURE_HINT: &str =
    "Check your internet connection and that the target service is reachable, then try again.";

fn network_failure_message(evidence: &str) -> String {
    format!("A network request failed before completing ({evidence}).")
}

pub fn system_rules() -> Vec<SemanticErrorRule> {
    vec![
        SemanticErrorRule {
            id: "port-already-in-use",
            name: "Port already in use",
            tags: vec![SemanticErrorTag::System, SemanticErrorTag::Config],
            when: code_is(&["EADDRINUSE"]),
            message: RuleText::Fixed(
                "The port is already in use — another process (perhaps another `eve dev`) is listening on it.",
            ),
            hint: Some(RuleText::Fixed(
                "Stop that process or pass a different `--port`.",
            )),
        },
        SemanticErrorRule {
            id: "disk-full",
            name: "Disk full",
            tags: vec![SemanticErrorTag::System],
            when: code_is(&["ENOSPC"]),
            message: RuleText::Fixed("The disk is full, so writes are failing."),
            hint: Some(RuleText::Fixed("Free up space and retry.")),
        },
        SemanticErrorRule {
            id: "network-request-failed",
            name: "Network request failed",
            tags: vec![SemanticErrorTag::System, SemanticErrorTag::Transient],
            when: code_is(NETWORK_ERROR_CODES),
            message: RuleText::FromLink(Arc::new(|link| {
                Some(network_failure_message(
                    link.code.as_deref().unwrap_or("network error"),
                ))
            })),
            hint: Some(RuleText::Fixed(NETWORK_FAILURE_HINT)),
        },
        SemanticErrorRule {
            id: "network-request-failed",
            name: "Network request failed",
            tags: vec![SemanticErrorTag::System, SemanticErrorTag::Transient],
            when: message_is(&["fetch failed", "socket hang up", "terminated"]),
            message: RuleText::FromLink(Arc::new(|link| {
                Some(network_failure_message(link.message.trim()))
            })),
            hint: Some(RuleText::Fixed(NETWORK_FAILURE_HINT)),
        },
    ]
}
