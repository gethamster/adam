//! The semantic-error catalog (`harness/semantic-errors/*`): an ordered list of declarative rules
//! applied to any error to classify it. Rules match on structural signals only; the first match
//! wins.

pub mod rule;
pub mod rules;
pub mod signals;

pub use rule::*;
pub use signals::*;

use std::sync::LazyLock;

use crate::error::HarnessError;

static CATALOG: LazyLock<Vec<SemanticErrorRule>> = LazyLock::new(|| {
    let mut catalog = Vec::new();
    catalog.extend(rules::gateway::gateway_rules());
    catalog.extend(rules::model_provider::model_provider_rules());
    catalog.extend(rules::workflow::workflow_rules());
    catalog.extend(rules::sandbox::sandbox_rules());
    catalog.extend(rules::system::system_rules());
    catalog
});

/// Projects an error into its cataloged semantic summary, or `None` when no rule matches.
pub fn summarize_known_error(error: &HarnessError) -> Option<SemanticErrorSummary> {
    evaluate_semantic_error_rules(&CATALOG, &extract_error_signals(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{ErrorShape, HarnessError};
    use serde_json::json;

    fn named(name: &str, message: &str) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            name: Some(name.into()),
            message: message.into(),
            ..Default::default()
        })
    }

    fn typed(message: &str, error_type: &str) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            message: message.into(),
            error_type: Some(error_type.into()),
            ..Default::default()
        })
    }

    fn coded(message: &str, code: &str) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            message: message.into(),
            code: Some(code.into()),
            ..Default::default()
        })
    }

    fn type_error_with_cause(message: &str, cause: HarnessError) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            name: Some("TypeError".into()),
            message: message.into(),
            cause: Some(Box::new(cause)),
            ..Default::default()
        })
    }

    /// An AI Gateway 402 whose billing discriminator lives in the upstream response body.
    fn gateway_upstream_billing_error(error_type: Option<&str>, message: &str) -> HarnessError {
        let body = json!({ "error": { "message": message, "type": error_type } });
        let upstream = HarnessError::Shape(ErrorShape {
            name: Some("AI_APICallError".into()),
            message: "[object Object]".into(),
            status_code: Some(402),
            data: Some(body.clone()),
            response_body: Some(body.to_string()),
            ..Default::default()
        });
        HarnessError::Shape(ErrorShape {
            name: Some("GatewayInternalServerError".into()),
            message: message.into(),
            status_code: Some(402),
            error_type: Some("internal_server_error".into()),
            cause: Some(Box::new(upstream)),
            ..Default::default()
        })
    }

    const CREDIT_BALANCE_MESSAGE: &str = "A positive credit balance is required for all requests, including BYOK, so fallback providers remain available.";
    const PROJECT_BUDGET_MESSAGE: &str = "Project budget exceeded. Current spend: $1.01, limit: $1.00. Please contact your administrator to increase the budget.";

    fn catalog_cases() -> Vec<(&'static str, HarnessError, &'static str)> {
        vec![
            (
                "gateway billing setup required",
                named(
                    "GatewayInvalidRequestError",
                    "AI Gateway requires a valid credit card on file to service requests.",
                ),
                "gateway-billing-required",
            ),
            (
                "gateway credit balance exhausted by upstream type",
                gateway_upstream_billing_error(Some("insufficient_funds"), CREDIT_BALANCE_MESSAGE),
                "gateway-credit-exhausted",
            ),
            (
                "gateway project budget exhausted by upstream type",
                gateway_upstream_billing_error(
                    Some("quota_for_entity_exceeded"),
                    PROJECT_BUDGET_MESSAGE,
                ),
                "gateway-budget-exhausted",
            ),
            (
                "gateway credit balance exhausted by message fallback",
                gateway_upstream_billing_error(None, CREDIT_BALANCE_MESSAGE),
                "gateway-credit-exhausted",
            ),
            (
                "gateway project budget exhausted by message fallback",
                gateway_upstream_billing_error(None, PROJECT_BUDGET_MESSAGE),
                "gateway-budget-exhausted",
            ),
            (
                "gateway free-tier model restriction",
                named(
                    "GatewayInvalidRequestError",
                    "Model call failed: Free tier users do not have access to this model.",
                ),
                "gateway-free-tier-model-restricted",
            ),
            (
                "gateway free-tier model rate limit",
                named(
                    "GatewayInvalidRequestError",
                    "Model call failed: Free tier requests on this model are rate-limited.",
                ),
                "gateway-free-tier-rate-limited",
            ),
            (
                "gateway invalid api key",
                named(
                    "GatewayAuthenticationError",
                    "AI Gateway authentication failed: Invalid API key provided.",
                ),
                "gateway-auth-invalid-api-key",
            ),
            (
                "gateway invalid oidc token",
                named(
                    "GatewayAuthenticationError",
                    "AI Gateway authentication failed: Invalid OIDC token.",
                ),
                "gateway-auth-invalid-oidc-token",
            ),
            (
                "gateway auth without a recognizable variant",
                named(
                    "GatewayAuthenticationError",
                    "AI Gateway authentication failed: No authentication provided.",
                ),
                "gateway-auth-missing-credentials",
            ),
            (
                "gateway model not found by name",
                named("GatewayModelNotFoundError", "model not found"),
                "model-not-found",
            ),
            (
                "model not found by gateway body type",
                typed("bad request", "model_not_found"),
                "model-not-found",
            ),
            (
                "ai sdk unknown model id",
                named("AI_NoSuchModelError", "no such model"),
                "model-not-found",
            ),
            (
                "gateway rate limit",
                named("GatewayRateLimitError", "rate limited"),
                "gateway-rate-limited",
            ),
            (
                "gateway upstream overloaded",
                typed("overloaded", "overloaded_error"),
                "gateway-upstream-unavailable",
            ),
            (
                "provider api key missing",
                named("LoadAPIKeyError", "OpenAI API key is missing."),
                "model-provider-api-key-missing",
            ),
            (
                "empty model response",
                HarnessError::EmptyModelResponse {
                    cause: None,
                    finish_reason: None,
                },
                "empty-model-response",
            ),
            (
                "content-filtered model response",
                HarnessError::ContentFiltered {
                    generation_id: None,
                },
                "model-response-content-filtered",
            ),
            (
                "unsupported model capability",
                named(
                    "AI_UnsupportedFunctionalityError",
                    "tool type not supported",
                ),
                "model-capability-unsupported",
            ),
            (
                "workflow store version mismatch",
                named(
                    "DataDirVersionError",
                    "data dir was created by a newer version",
                ),
                "workflow-store-version-mismatch",
            ),
            (
                "workflow store inaccessible",
                named("DataDirAccessError", "EACCES"),
                "workflow-store-inaccessible",
            ),
            (
                "workflow replay divergence",
                named("ReplayDivergenceError", "replay diverged at step 3"),
                "workflow-replay-divergence",
            ),
            (
                "workflow event log corrupted",
                named("CorruptedEventLogError", "corrupted"),
                "workflow-event-log-corrupted",
            ),
            (
                "workflow run not found",
                named("WorkflowRunNotFoundError", "wrun_x not found"),
                "workflow-run-not-found",
            ),
            (
                "docker cli missing",
                named(
                    "DockerUnavailableError",
                    "Docker CLI not found. Install Docker Desktop.",
                ),
                "sandbox-docker-cli-missing",
            ),
            (
                "docker daemon unreachable",
                named(
                    "DockerDaemonUnavailableError",
                    "The Docker sandbox backend requires a running Docker daemon.",
                ),
                "sandbox-docker-daemon-unreachable",
            ),
            (
                "microsandbox provisioning failure",
                named(
                    "MicrosandboxDiagnosticError",
                    "pulling template [T001]: registry unreachable.",
                ),
                "sandbox-provisioning-failed",
            ),
            (
                "port in use",
                coded("listen EADDRINUSE: address already in use", "EADDRINUSE"),
                "port-already-in-use",
            ),
            ("disk full", coded("write failed", "ENOSPC"), "disk-full"),
            (
                "network failure by code on the cause chain",
                type_error_with_cause(
                    "fetch failed",
                    coded("connect ECONNREFUSED 127.0.0.1:3000", "ECONNREFUSED"),
                ),
                "network-request-failed",
            ),
            (
                "bare fetch failure without a structured code",
                HarnessError::type_error("fetch failed"),
                "network-request-failed",
            ),
            (
                "undici body timeout on the cause chain",
                type_error_with_cause(
                    "terminated",
                    coded("Body Timeout Error", "UND_ERR_BODY_TIMEOUT"),
                ),
                "network-request-failed",
            ),
            (
                "undici headers timeout on the cause chain",
                type_error_with_cause(
                    "request aborted",
                    coded("Headers Timeout Error", "UND_ERR_HEADERS_TIMEOUT"),
                ),
                "network-request-failed",
            ),
            (
                "bare undici termination without a structured code",
                HarnessError::type_error("terminated"),
                "network-request-failed",
            ),
        ]
    }

    #[test]
    fn classifies_every_cataloged_error_shape() {
        for (title, error, id) in catalog_cases() {
            assert_eq!(
                summarize_known_error(&error).map(|summary| summary.id),
                Some(id.to_string()),
                "classifies {title}"
            );
        }
    }

    #[test]
    fn preserves_recoverable_ai_gateway_messages() {
        for message in [
            "AI Gateway requires a valid credit card on file to service requests.",
            "Model call failed: Free tier users do not have access to this model.",
            "Model call failed: Free tier requests on this model are rate-limited.",
        ] {
            assert_eq!(
                summarize_known_error(&named("GatewayInvalidRequestError", message))
                    .map(|summary| summary.message),
                Some(message.to_string())
            );
        }
    }

    #[test]
    fn prefers_the_structured_code_as_network_evidence_over_the_generic_wrapper_message() {
        let error = type_error_with_cause(
            "fetch failed",
            coded("connect ECONNREFUSED 127.0.0.1:3000", "ECONNREFUSED"),
        );
        assert!(
            summarize_known_error(&error)
                .expect("a summary")
                .message
                .contains("ECONNREFUSED")
        );
    }

    #[test]
    fn splits_what_happened_from_what_to_do() {
        let summary = summarize_known_error(&named(
            "GatewayAuthenticationError",
            "AI Gateway authentication failed: Invalid API key.",
        ))
        .expect("a summary");
        assert_eq!(summary.message, "AI Gateway rejected the provided API key.");
        assert!(
            summary
                .hint
                .as_deref()
                .expect("a hint")
                .contains("AI_GATEWAY_API_KEY")
        );
        assert!(!summary.message.contains("AI_GATEWAY_API_KEY"));
    }

    #[test]
    fn passes_structured_hints_authored_at_the_throw_site_through() {
        let summary = summarize_known_error(&HarnessError::Shape(ErrorShape {
            name: Some("DockerUnavailableError".into()),
            message: "the `docker` CLI was not found.".into(),
            hint: Some("Install and start Docker Desktop.".into()),
            ..Default::default()
        }))
        .expect("a summary");
        assert_eq!(summary.message, "the `docker` CLI was not found.");
        assert_eq!(
            summary.hint.as_deref(),
            Some("Install and start Docker Desktop.")
        );
    }

    #[test]
    fn passes_eve_authored_sandbox_messages_through_unchanged() {
        let summary = summarize_known_error(&named(
            "MicrosandboxDiagnosticError",
            "pulling template [T001]: registry unreachable.",
        ))
        .expect("a summary");
        assert_eq!(
            summary.message,
            "pulling template [T001]: registry unreachable."
        );
    }

    #[test]
    fn matches_plain_object_throwables_that_crossed_a_workflow_step_boundary() {
        let summary =
            summarize_known_error(&named("DataDirVersionError", "created by a newer version"))
                .expect("a summary");
        assert_eq!(summary.id, "workflow-store-version-mismatch");
    }

    #[test]
    fn requires_exact_message_equality_never_containment() {
        for message in [
            "upstream fetch failed for user 42",
            "upstream terminated unexpectedly",
            "network configuration invalid",
        ] {
            assert_eq!(
                summarize_known_error(&HarnessError::message(message)),
                None,
                "{message}"
            );
        }
    }

    #[test]
    fn returns_none_for_unrecognized_errors() {
        assert_eq!(
            summarize_known_error(&HarnessError::message("something else went wrong")),
            None
        );
    }

    #[test]
    fn carries_the_rules_recovery_judgment_so_classifiers_need_no_second_registry() {
        assert!(
            summarize_known_error(&named("GatewayModelNotFoundError", "model not found"))
                .expect("a summary")
                .has_tag(SemanticErrorTag::Config)
        );
        assert!(
            summarize_known_error(&named("GatewayRateLimitError", "rate limited"))
                .expect("a summary")
                .has_tag(SemanticErrorTag::Transient)
        );
        assert!(
            summarize_known_error(&HarnessError::type_error("fetch failed"))
                .expect("a summary")
                .has_tag(SemanticErrorTag::Transient)
        );
        assert!(
            summarize_known_error(&HarnessError::type_error("terminated"))
                .expect("a summary")
                .has_tag(SemanticErrorTag::Transient)
        );
    }
}
