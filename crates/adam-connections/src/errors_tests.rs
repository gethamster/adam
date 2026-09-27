//! Port of eve's `connections/errors.test.ts`. Eve's guards duck-type on `err.name` instead of
//! `instanceof` specifically to survive the "dual-instance hazard in Nitro output" (bundling can
//! give user code and framework internals distinct class identities for the same source class);
//! adam's guards match a closed [`ConnectionAuthError`] enum, which has no bundler and thus no
//! such hazard, so the following eve cases have no adam equivalent by design:
//!
//! - "returns true for look-alike errors (dual-instance hazard)" (`isConnectionAuthorizationRequiredError`
//!   describe block): asserts the name-based guard accepts a plain `Error` whose `name` was set to
//!   `"ConnectionAuthorizationRequiredError"`, i.e. the duck-typing this hazard requires.
//! - "returns true for look-alike errors" (`isConnectionAuthorizationFailedError` describe block):
//!   same duck-typing hazard for the `Failed` variant's name-based guard.
//! - "returns false for non-error values" (`isConnectionAuthorizationRequiredError` describe
//!   block): exercises passing `undefined`, a string, and a plain object to the `unknown`-typed
//!   guard; adam's guard takes a statically typed `&ConnectionAuthError`, so this is a
//!   TypeScript type-level-only check with no Rust analogue.

use super::*;

fn failed(error: &ConnectionAuthError) -> &ConnectionAuthorizationFailedError {
    let ConnectionAuthError::Failed(failed) = error else {
        panic!("failed variant");
    };
    failed
}

// ---- ConnectionAuthorizationRequiredError ----

#[test]
fn sets_name_and_connection_name() {
    let error = connection_authorization_required("linear", Default::default());
    let ConnectionAuthError::Required(required) = &error else {
        panic!("required variant");
    };
    assert_eq!(
        ConnectionAuthorizationRequiredError::NAME,
        "ConnectionAuthorizationRequiredError"
    );
    assert_eq!(required.connection_name, "linear");
    assert_eq!(connection_auth_error_name(&error), Some("linear"));
    assert_eq!(
        error.to_string(),
        "Connection \"linear\" requires authorization."
    );
}

#[test]
fn required_accepts_a_custom_message() {
    let error = connection_authorization_required(
        "github",
        ConnectionAuthorizationRequiredErrorOptions {
            message: Some("OAuth token not found".into()),
        },
    );
    assert_eq!(connection_auth_error_name(&error), Some("github"));
    assert_eq!(error.to_string(), "OAuth token not found");
}

// ---- ConnectionAuthorizationFailedError ----

#[test]
fn sets_name_and_connection_name_with_retryable_default() {
    let error = connection_authorization_failed("slack", Default::default());
    assert_eq!(
        ConnectionAuthorizationFailedError::NAME,
        "ConnectionAuthorizationFailedError"
    );
    assert_eq!(failed(&error).connection_name, "slack");
    assert_eq!(
        error.to_string(),
        "Connection \"slack\" authorization failed."
    );
    assert_eq!(failed(&error).reason, None);
    assert!(failed(&error).retryable);
}

#[test]
fn failed_accepts_a_custom_message() {
    let error = connection_authorization_failed(
        "jira",
        ConnectionAuthorizationFailedErrorOptions {
            message: Some("OIDC issuer unreachable".into()),
            ..Default::default()
        },
    );
    assert_eq!(failed(&error).connection_name, "jira");
    assert_eq!(error.to_string(), "OIDC issuer unreachable");
}

#[test]
fn surfaces_reason_when_provided_free_form_observability_field() {
    let error = connection_authorization_failed(
        "github",
        ConnectionAuthorizationFailedErrorOptions {
            reason: Some("idp_code_reused".into()),
            ..Default::default()
        },
    );
    assert_eq!(failed(&error).reason.as_deref(), Some("idp_code_reused"));
    assert!(failed(&error).retryable);
}

#[test]
fn supports_access_denied_as_the_canonical_terminal_user_cancel_signal() {
    let error = connection_authorization_failed(
        "github",
        ConnectionAuthorizationFailedErrorOptions {
            message: Some("User denied authorization.".into()),
            reason: Some("access_denied".into()),
            retryable: Some(false),
        },
    );
    assert_eq!(error.to_string(), "User denied authorization.");
    assert_eq!(failed(&error).reason.as_deref(), Some("access_denied"));
    assert!(!failed(&error).retryable);
}

// ---- isConnectionAuthorizationRequiredError ----

#[test]
fn required_guard_returns_true_for_matching_instances() {
    assert!(is_connection_authorization_required_error(
        &connection_authorization_required("linear", Default::default())
    ));
}

#[test]
fn required_guard_returns_false_for_other_error_types() {
    assert!(!is_connection_authorization_required_error(
        &ConnectionAuthError::Other("generic".into())
    ));
    assert!(!is_connection_authorization_required_error(
        &connection_authorization_failed("slack", Default::default())
    ));
}

// ---- isConnectionAuthorizationFailedError ----

#[test]
fn failed_guard_returns_true_for_matching_instances() {
    assert!(is_connection_authorization_failed_error(
        &connection_authorization_failed("linear", Default::default())
    ));
}

#[test]
fn failed_guard_returns_false_for_other_error_types() {
    assert!(!is_connection_authorization_failed_error(
        &ConnectionAuthError::Other("generic".into())
    ));
    assert!(!is_connection_authorization_failed_error(
        &connection_authorization_required("slack", Default::default())
    ));
}
