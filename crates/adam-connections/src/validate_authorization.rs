//! Structural validation for authored connection auth definitions
//! (`shared/validate-authorization.ts`).
//!
//! eve validates a plain JavaScript object; adam validates the authored [`AuthorizationSpec`]
//! builder, which carries the same optional fields (including the mutually exclusive
//! `credentialOwner` / `principalType` pair) so the diagnostics stay byte-identical.
//!
//! eve-only (no Rust equivalent): eve's `validateAuthorizationSpec` runs against untyped
//! JavaScript values, so it has runtime cases [`AuthorizationSpec`]'s fields make unrepresentable
//! at compile time: "rejects a primitive" (a bare string instead of an object), "rejects a
//! non-function getToken" (`get_token` is a typed `GetTokenFn`), "rejects a non-function
//! startAuthorization", "rejects a non-function completeAuthorization" (same for the interactive
//! hooks), and "rejects a non-string displayName" (`display_name` is `Option<String>`).

use std::sync::Arc;

use adam_definitions::connection::{
    Authorization, CompleteAuthorizationFn, CredentialOwner, EvictFn, GetTokenFn,
    InteractiveAuthorizationDefinition, StartAuthorizationFn, StaticAuthorization,
};

/// An authored credential-owner value, including values that are not `"app"` or `"user"`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CredentialOwnerSpec {
    App,
    User,
    /// Any other authored string; rejected by [`validate_authorization_spec`].
    Other(String),
}

impl CredentialOwnerSpec {
    fn resolved(&self) -> Option<CredentialOwner> {
        match self {
            CredentialOwnerSpec::App => Some(CredentialOwner::App),
            CredentialOwnerSpec::User => Some(CredentialOwner::User),
            CredentialOwnerSpec::Other(_) => None,
        }
    }
}

/// The authored `auth` object accepted by every connection factory and by `ctx.get_token`.
#[derive(Clone, Default)]
pub struct AuthorizationSpec {
    pub get_token: Option<GetTokenFn>,
    pub evict: Option<EvictFn>,
    pub start_authorization: Option<StartAuthorizationFn>,
    pub complete_authorization: Option<CompleteAuthorizationFn>,
    /// Authored `credentialOwner`.
    pub credential_owner: Option<CredentialOwnerSpec>,
    /// Authored `principalType` (the legacy spelling).
    pub principal_type: Option<CredentialOwnerSpec>,
    pub display_name: Option<String>,
    /// The `vercelConnect: { connector }` marker, kept for manifest parity with eve.
    pub connector: Option<String>,
}

impl std::fmt::Debug for AuthorizationSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizationSpec")
            .field("has_get_token", &self.get_token.is_some())
            .field("interactive", &self.start_authorization.is_some())
            .field("credential_owner", &self.credential_owner)
            .field("principal_type", &self.principal_type)
            .field("display_name", &self.display_name)
            .field("connector", &self.connector)
            .finish()
    }
}

impl AuthorizationSpec {
    /// A `getToken`-only spec.
    pub fn get_token(get_token: GetTokenFn) -> Self {
        Self {
            get_token: Some(get_token),
            ..Default::default()
        }
    }

    pub fn with_credential_owner(mut self, owner: CredentialOwner) -> Self {
        self.credential_owner = Some(match owner {
            CredentialOwner::App => CredentialOwnerSpec::App,
            CredentialOwner::User => CredentialOwnerSpec::User,
        });
        self
    }

    pub fn with_principal_type(mut self, owner: CredentialOwner) -> Self {
        self.principal_type = Some(match owner {
            CredentialOwner::App => CredentialOwnerSpec::App,
            CredentialOwner::User => CredentialOwnerSpec::User,
        });
        self
    }

    pub fn with_display_name(mut self, display_name: impl Into<String>) -> Self {
        self.display_name = Some(display_name.into());
        self
    }

    pub fn with_connector(mut self, connector: impl Into<String>) -> Self {
        self.connector = Some(connector.into());
        self
    }

    pub fn with_evict(mut self, evict: EvictFn) -> Self {
        self.evict = Some(evict);
        self
    }

    /// Opts into the framework-owned interactive OAuth flow.
    pub fn with_interactive(
        mut self,
        start_authorization: StartAuthorizationFn,
        complete_authorization: CompleteAuthorizationFn,
    ) -> Self {
        self.start_authorization = Some(start_authorization);
        self.complete_authorization = Some(complete_authorization);
        self
    }

    /// Only `startAuthorization` — rejected by the both-or-neither rule; kept so the rule is
    /// reachable from authored code and from the tests.
    pub fn with_start_authorization(mut self, start_authorization: StartAuthorizationFn) -> Self {
        self.start_authorization = Some(start_authorization);
        self
    }

    /// Only `completeAuthorization` — rejected by the both-or-neither rule.
    pub fn with_complete_authorization(
        mut self,
        complete_authorization: CompleteAuthorizationFn,
    ) -> Self {
        self.complete_authorization = Some(complete_authorization);
        self
    }
}

/// Validates that authored `auth` conforms to the connection auth contract.
///
/// Returns `None` on success; otherwise a descriptive fragment starting with `The "<field>"...`
/// that the caller prefixes with its own context. `None` for `authorization` is eve's
/// "not an object" case.
pub fn validate_authorization_spec(
    authorization: Option<&AuthorizationSpec>,
    field_name: &str,
) -> Option<String> {
    let Some(auth) = authorization else {
        return Some(format!(
            "The \"{field_name}\" field must be an object with a \"getToken\" method."
        ));
    };

    if auth.get_token.is_none() {
        return Some(format!(
            "The \"{field_name}.getToken\" field must be a function returning Promise<{{ token }}>."
        ));
    }

    let has_start = auth.start_authorization.is_some();
    let has_complete = auth.complete_authorization.is_some();
    let has_credential_owner = auth.credential_owner.is_some();
    let has_principal_type = auth.principal_type.is_some();

    if has_credential_owner && has_principal_type {
        return Some(format!(
            "The \"{field_name}\" field must not provide both \"credentialOwner\" and \"principalType\"."
        ));
    }

    let credential_owner_field = if has_credential_owner {
        "credentialOwner"
    } else {
        "principalType"
    };
    let credential_owner = auth
        .credential_owner
        .as_ref()
        .or(auth.principal_type.as_ref());
    if let Some(CredentialOwnerSpec::Other(_)) = credential_owner {
        return Some(format!(
            "The \"{field_name}.{credential_owner_field}\" field must be \"app\" or \"user\"."
        ));
    }

    if has_start != has_complete {
        let got = if has_start {
            "startAuthorization"
        } else {
            "completeAuthorization"
        };
        return Some(format!(
            "The \"{field_name}\" field must provide either both \"startAuthorization\" and \"completeAuthorization\" (interactive OAuth) or neither (getToken-only). Got only \"{got}\"."
        ));
    }

    if has_start && has_credential_owner {
        return Some(format!(
            "The \"{field_name}.credentialOwner\" field is only supported by getToken-only authorization. Interactive authorization is restricted to \"principalType\": \"user\" in v1."
        ));
    }

    if has_start && auth.principal_type != Some(CredentialOwnerSpec::User) {
        return Some(
            "Interactive authorization (startAuthorization + completeAuthorization) is restricted to \"principalType\": \"user\" in v1. App-level credentials must use a getToken-only definition."
                .to_string(),
        );
    }

    if auth
        .display_name
        .as_ref()
        .is_some_and(|display_name| display_name.is_empty())
    {
        return Some(format!(
            "The \"{field_name}.displayName\" field must be a non-empty string when provided."
        ));
    }

    None
}

/// Validates and normalizes an authored auth definition into the runtime shape.
///
/// `getToken`-only auth defaults to `credential_owner: app` so static tokens and custom bearer
/// fetchers need no extra boilerplate.
pub fn normalize_authorization_spec(
    authorization: Option<&AuthorizationSpec>,
    prefix: &str,
    field_name: &str,
) -> Result<Arc<dyn Authorization>, String> {
    if let Some(message) = validate_authorization_spec(authorization, field_name) {
        return Err(format!("{prefix} {message}"));
    }
    let auth = authorization.expect("validated");
    let get_token = auth.get_token.clone().expect("validated");

    if let (Some(start_authorization), Some(complete_authorization)) = (
        auth.start_authorization.clone(),
        auth.complete_authorization.clone(),
    ) {
        return Ok(Arc::new(InteractiveAuthorizationDefinition {
            display_name: auth.display_name.clone(),
            connector: auth.connector.clone(),
            get_token,
            evict: auth.evict.clone(),
            start_authorization,
            complete_authorization,
        }));
    }

    let credential_owner = auth
        .credential_owner
        .as_ref()
        .or(auth.principal_type.as_ref())
        .and_then(CredentialOwnerSpec::resolved)
        .unwrap_or(CredentialOwner::App);

    Ok(Arc::new(StaticAuthorization {
        credential_owner,
        display_name: auth.display_name.clone(),
        connector: auth.connector.clone(),
        get_token,
        evict: auth.evict.clone(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::connection::{StartedAuthorization, TokenResult};
    use adam_protocol::ConnectionAuthorizationChallenge;

    fn get_token_fn() -> GetTokenFn {
        Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "abc".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        })
    }

    fn start_authorization_fn() -> StartAuthorizationFn {
        Arc::new(|_request, _callback_url| {
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: ConnectionAuthorizationChallenge {
                        url: Some("https://idp.example/auth".into()),
                        ..Default::default()
                    },
                    resume: Some(serde_json::json!({ "authorizationId": "x" })),
                })
            })
        })
    }

    fn complete_authorization_fn() -> CompleteAuthorizationFn {
        Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "fresh".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        })
    }

    fn spec() -> AuthorizationSpec {
        AuthorizationSpec::get_token(get_token_fn())
    }

    fn interactive() -> AuthorizationSpec {
        spec()
            .with_principal_type(CredentialOwner::User)
            .with_interactive(start_authorization_fn(), complete_authorization_fn())
    }

    // --- validate_authorization_spec: happy path ---

    #[test]
    fn returns_none_for_a_get_token_only_app_scoped_definition() {
        assert_eq!(
            validate_authorization_spec(
                Some(&spec().with_principal_type(CredentialOwner::App)),
                "auth"
            ),
            None
        );
    }

    #[test]
    fn returns_none_for_a_get_token_only_user_scoped_definition() {
        assert_eq!(
            validate_authorization_spec(
                Some(&spec().with_principal_type(CredentialOwner::User)),
                "auth"
            ),
            None
        );
    }

    #[test]
    fn returns_none_for_a_get_token_only_definition_with_credential_owner() {
        assert_eq!(
            validate_authorization_spec(
                Some(&spec().with_credential_owner(CredentialOwner::User)),
                "auth"
            ),
            None
        );
    }

    #[test]
    fn returns_none_for_a_get_token_only_definition_without_principal_type() {
        assert_eq!(validate_authorization_spec(Some(&spec()), "auth"), None);
    }

    #[test]
    fn returns_none_for_a_full_three_method_user_scoped_definition() {
        assert_eq!(
            validate_authorization_spec(Some(&interactive()), "auth"),
            None
        );
    }

    // --- object-shape rejection ---

    #[test]
    fn rejects_a_missing_authorization_object() {
        let message = validate_authorization_spec(None, "auth").expect("a message");
        assert!(
            message.contains("must be an object with a \"getToken\" method"),
            "{message}"
        );
    }

    // --- principal type rejection ---

    #[test]
    fn rejects_an_unknown_principal_type_value() {
        let mut authored = spec();
        authored.principal_type = Some(CredentialOwnerSpec::Other("service".into()));
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("\"auth.principalType\" field must be \"app\" or \"user\""),
            "{message}"
        );
    }

    // --- credential owner rejection ---

    #[test]
    fn rejects_an_unknown_credential_owner_value_using_the_authored_field_name() {
        let mut authored = spec();
        authored.credential_owner = Some(CredentialOwnerSpec::Other("service".into()));
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("\"auth.credentialOwner\" field must be \"app\" or \"user\""),
            "{message}"
        );
    }

    #[test]
    fn rejects_both_ownership_fields_even_when_they_agree() {
        let authored = spec()
            .with_credential_owner(CredentialOwner::User)
            .with_principal_type(CredentialOwner::User);
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("must not provide both \"credentialOwner\" and \"principalType\""),
            "{message}"
        );
    }

    #[test]
    fn treats_an_undefined_credential_owner_as_omitted() {
        let mut authored = spec().with_principal_type(CredentialOwner::User);
        authored.credential_owner = None;
        assert_eq!(validate_authorization_spec(Some(&authored), "auth"), None);
    }

    // --- get_token rejection ---

    #[test]
    fn rejects_a_missing_get_token() {
        let authored = AuthorizationSpec {
            principal_type: Some(CredentialOwnerSpec::App),
            ..Default::default()
        };
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("\"auth.getToken\" field must be a function"),
            "{message}"
        );
    }

    // --- both-or-neither rejection ---

    #[test]
    fn rejects_start_authorization_without_complete_authorization() {
        let authored = spec()
            .with_principal_type(CredentialOwner::User)
            .with_start_authorization(start_authorization_fn());
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("both \"startAuthorization\" and \"completeAuthorization\""),
            "{message}"
        );
        assert!(
            message.contains("Got only \"startAuthorization\"."),
            "{message}"
        );
    }

    #[test]
    fn rejects_complete_authorization_without_start_authorization() {
        let authored = spec()
            .with_principal_type(CredentialOwner::User)
            .with_complete_authorization(complete_authorization_fn());
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("both \"startAuthorization\" and \"completeAuthorization\""),
            "{message}"
        );
        assert!(
            message.contains("Got only \"completeAuthorization\"."),
            "{message}"
        );
    }

    // --- interactive-app rejection ---

    #[test]
    fn rejects_interactive_oauth_with_principal_type_app() {
        let authored = spec()
            .with_principal_type(CredentialOwner::App)
            .with_interactive(start_authorization_fn(), complete_authorization_fn());
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("restricted to \"principalType\": \"user\""),
            "{message}"
        );
    }

    #[test]
    fn rejects_credential_owner_on_interactive_authorization() {
        let authored = spec()
            .with_credential_owner(CredentialOwner::User)
            .with_interactive(start_authorization_fn(), complete_authorization_fn());
        let message = validate_authorization_spec(Some(&authored), "auth").expect("a message");
        assert!(
            message.contains("only supported by getToken-only authorization"),
            "{message}"
        );
    }

    // --- displayName validation ---

    #[test]
    fn accepts_a_non_empty_string_display_name() {
        assert_eq!(
            validate_authorization_spec(Some(&spec().with_display_name("Salesforce")), "auth"),
            None
        );
    }

    #[test]
    fn rejects_an_empty_display_name() {
        let message = validate_authorization_spec(Some(&spec().with_display_name("")), "auth")
            .expect("a message");
        assert!(
            message.contains("\"auth.displayName\" field must be a non-empty string"),
            "{message}"
        );
    }

    // --- normalize_authorization_spec ---

    #[test]
    fn defaults_get_token_only_auth_to_credential_owner_app() {
        let normalized =
            normalize_authorization_spec(Some(&spec()), "testPrefix:", "auth").expect("normalized");
        assert_eq!(normalized.credential_owner(), CredentialOwner::App);
        assert!(normalized.interactive().is_none());
    }

    #[test]
    fn preserves_explicit_get_token_only_principal_type() {
        let normalized = normalize_authorization_spec(
            Some(&spec().with_principal_type(CredentialOwner::User)),
            "testPrefix:",
            "auth",
        )
        .expect("normalized");
        assert_eq!(normalized.credential_owner(), CredentialOwner::User);
    }

    #[test]
    fn normalizes_credential_owner_and_legacy_principal_type_identically() {
        let credential_owner = normalize_authorization_spec(
            Some(&spec().with_credential_owner(CredentialOwner::User)),
            "testPrefix:",
            "auth",
        )
        .expect("normalized");
        let principal_type = normalize_authorization_spec(
            Some(&spec().with_principal_type(CredentialOwner::User)),
            "testPrefix:",
            "auth",
        )
        .expect("normalized");
        assert_eq!(
            credential_owner.credential_owner(),
            principal_type.credential_owner()
        );
        assert_eq!(
            credential_owner.display_name(),
            principal_type.display_name()
        );
    }

    #[test]
    fn carries_display_name_through_the_non_interactive_branch() {
        let normalized = normalize_authorization_spec(
            Some(&spec().with_display_name("Salesforce")),
            "testPrefix:",
            "auth",
        )
        .expect("normalized");
        assert_eq!(normalized.display_name(), Some("Salesforce"));
        assert_eq!(normalized.credential_owner(), CredentialOwner::App);
    }

    #[test]
    fn carries_display_name_through_the_interactive_branch() {
        let normalized = normalize_authorization_spec(
            Some(&interactive().with_display_name("Salesforce")),
            "testPrefix:",
            "auth",
        )
        .expect("normalized");
        assert_eq!(normalized.display_name(), Some("Salesforce"));
        assert_eq!(normalized.credential_owner(), CredentialOwner::User);
        assert!(normalized.interactive().is_some());
    }

    #[test]
    fn omits_display_name_when_not_authored() {
        let normalized =
            normalize_authorization_spec(Some(&spec()), "testPrefix:", "auth").expect("normalized");
        assert_eq!(normalized.display_name(), None);
    }

    #[test]
    fn throws_on_an_invalid_display_name() {
        let Err(error) = normalize_authorization_spec(
            Some(&spec().with_display_name("")),
            "testPrefix:",
            "auth",
        ) else {
            panic!("rejected");
        };
        assert!(error.starts_with("testPrefix: "), "{error}");
        assert!(
            error.contains("\"auth.displayName\" field must be a non-empty string"),
            "{error}"
        );
    }

    /// The `auth` cases of eve's `internal/authored-definition/connection.test.ts`
    /// (`normalizeMcpClientConnectionDefinition`), which delegates `auth` to this validator.
    /// Unknown auth keys and a non-function `getToken` are type errors for [`AuthorizationSpec`].
    mod connection_definition {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        const MSG: &str = "Expected the connection export to match the public eve shape.";

        fn normalize(spec: &AuthorizationSpec) -> Result<Arc<dyn Authorization>, String> {
            normalize_authorization_spec(Some(spec), MSG, "auth")
        }

        fn rejected(spec: &AuthorizationSpec) -> String {
            match normalize(spec) {
                Ok(_) => panic!("expected the auth definition to be rejected"),
                Err(error) => error,
            }
        }

        fn request() -> adam_definitions::connection::TokenRequest {
            adam_definitions::connection::TokenRequest {
                principal: adam_definitions::connection::ConnectionPrincipal::App,
                connection: Default::default(),
            }
        }

        /// eve: "accepts a valid definition with a getToken function" / "preserves the
        /// author's getToken reference".
        #[tokio::test]
        async fn accepts_a_valid_definition_and_preserves_the_authors_get_token_reference() {
            let normalized = normalize(&spec().with_principal_type(CredentialOwner::App)).unwrap();
            let token = normalized.get_token(request()).await.unwrap();
            assert_eq!(token.token, "abc");
        }

        /// eve: "defaults getToken-only auth to principalType "app"" / "accepts
        /// getToken-only auth without principalType".
        #[test]
        fn defaults_get_token_only_auth_to_principal_type_app() {
            assert_eq!(
                normalize(&spec()).unwrap().credential_owner(),
                CredentialOwner::App
            );
        }

        /// eve: "normalizes credentialOwner into the runtime principalType".
        #[test]
        fn normalizes_credential_owner_into_the_runtime_principal_type() {
            let normalized =
                normalize(&spec().with_credential_owner(CredentialOwner::User)).unwrap();
            assert_eq!(normalized.credential_owner(), CredentialOwner::User);
        }

        /// eve: "accepts the full three-method interactive-OAuth shape".
        #[test]
        fn accepts_the_full_three_method_interactive_oauth_shape() {
            let normalized = normalize(
                &spec()
                    .with_principal_type(CredentialOwner::User)
                    .with_interactive(start_authorization_fn(), complete_authorization_fn()),
            )
            .unwrap();
            assert!(normalized.interactive().is_some());
            assert_eq!(normalized.credential_owner(), CredentialOwner::User);
        }

        /// eve: "preserves the optional vercelConnect marker on auth".
        #[test]
        fn preserves_the_optional_vercel_connect_marker_on_auth() {
            let normalized = normalize(&spec().with_connector("oauth/mcp-linear-app")).unwrap();
            assert_eq!(normalized.connector(), Some("oauth/mcp-linear-app"));
        }

        /// eve: "preserves the optional auth evict hook".
        #[tokio::test]
        async fn preserves_the_optional_auth_evict_hook() {
            let calls = Arc::new(AtomicUsize::new(0));
            let counter = calls.clone();
            let normalized = normalize(&spec().with_evict(Arc::new(move |_request| {
                counter.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            })))
            .unwrap();
            normalized.evict(request()).await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }

        /// eve: "rejects auth without getToken".
        #[test]
        fn rejects_auth_without_get_token() {
            let error = rejected(&AuthorizationSpec::default());
            assert!(
                error.contains("\"auth.getToken\" field must be a function"),
                "{error}"
            );
        }

        /// eve: "rejects an invalid principalType".
        #[test]
        fn rejects_an_invalid_principal_type() {
            let mut invalid = spec();
            invalid.principal_type = Some(CredentialOwnerSpec::Other("bot".into()));
            let error = rejected(&invalid);
            assert!(
                error.contains("\"auth.principalType\" field must be \"app\" or \"user\""),
                "{error}"
            );
        }

        /// eve: "rejects both credential ownership fields".
        #[test]
        fn rejects_both_credential_ownership_fields() {
            let error = rejected(
                &spec()
                    .with_credential_owner(CredentialOwner::App)
                    .with_principal_type(CredentialOwner::App),
            );
            assert!(
                error.contains("must not provide both \"credentialOwner\" and \"principalType\""),
                "{error}"
            );
        }

        /// eve: "rejects interactive auth with principalType "app"".
        #[test]
        fn rejects_interactive_auth_with_principal_type_app() {
            let error = rejected(
                &spec()
                    .with_principal_type(CredentialOwner::App)
                    .with_interactive(start_authorization_fn(), complete_authorization_fn()),
            );
            assert!(
                error.contains("Interactive authorization")
                    && error.contains("restricted to \"principalType\": \"user\""),
                "{error}"
            );
        }

        /// eve: "rejects startAuthorization without completeAuthorization" / "rejects
        /// completeAuthorization without startAuthorization".
        #[test]
        fn rejects_a_half_interactive_authorization() {
            for half in [
                spec()
                    .with_principal_type(CredentialOwner::User)
                    .with_start_authorization(start_authorization_fn()),
                spec()
                    .with_principal_type(CredentialOwner::User)
                    .with_complete_authorization(complete_authorization_fn()),
            ] {
                let error = rejected(&half);
                assert!(
                    error.contains("both \"startAuthorization\" and \"completeAuthorization\""),
                    "{error}"
                );
            }
        }
    }
}
