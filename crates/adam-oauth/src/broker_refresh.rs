//! Per-broker single flight plus cross-broker generation-conditional refresh recovery.
use super::*;
use oauth2::basic::BasicErrorResponseType;
use oauth2::{RefreshToken, RequestTokenError};

enum RefreshOutcome {
    Token(StoredToken),
    Superseded,
    Rejected,
}

impl OAuthBroker {
    /// Reads a live credential, refreshing under single flight when it has expired.
    pub async fn resolve_token(
        &self,
        principal: &ConnectionPrincipal,
    ) -> Result<Option<StoredToken>, OAuthError> {
        let principal_key = Self::principal_key(principal);
        let Some(current) = self.vault.get(&self.config.scope, &principal_key).await? else {
            return Ok(None);
        };
        if !current.is_expired(self.now_ms(), self.config.expiry_skew_ms) {
            return Ok(Some(current));
        }
        if current.refresh_token.is_none() {
            return Ok(None);
        }
        let flight_key = format!("{}::{principal_key}", self.config.scope);
        self.refresh
            .run(
                &flight_key,
                async || Ok(None),
                async || {
                    self.resolve_refresh_generation(&principal_key, None, None)
                        .await
                },
            )
            .await
    }

    async fn resolve_refresh_generation(
        &self,
        principal_key: &str,
        mut retry_binding: Option<AuthorizationServerBinding>,
        mut rejected_generation: Option<StoredToken>,
    ) -> Result<Option<StoredToken>, OAuthError> {
        let first_recovery = usize::from(rejected_generation.is_some());
        // One failed generation may recover using the current store; never loop indefinitely
        // or replay the same rejected refresh grant after it has been retired.
        for recovery in first_recovery..=1 {
            let Some(snapshot) = self.vault.get(&self.config.scope, principal_key).await? else {
                return Ok(None);
            };
            if let Some(expected) = &retry_binding {
                assert_retry_binding(expected, snapshot.authorization_server.as_ref())?;
            }
            if rejected_generation
                .as_ref()
                .is_some_and(|old| old.same_generation(&snapshot))
            {
                // A concurrent row rewrite is not a fresh credential generation. Retry the
                // conditional retirement once, but never spend its rejected secret again.
                self.vault
                    .retire_generation(
                        &self.config.scope,
                        principal_key,
                        &snapshot,
                        retry_binding.as_ref(),
                        self.now_ms(),
                    )
                    .await?;
                return Ok(None);
            }
            if !snapshot.is_expired(self.now_ms(), self.config.expiry_skew_ms) {
                return Ok(Some(snapshot));
            }
            if snapshot.refresh_token.is_none() {
                return Ok(None);
            }
            let endpoints = self.resolve_endpoints().await?;
            let binding = snapshot
                .authorization_server
                .clone()
                .or_else(|| self.config.endpoints.as_ref().map(server_binding))
                .or_else(|| {
                    self.config
                        .client_issuer
                        .as_ref()
                        .filter(|issuer| *issuer == &endpoints.issuer)
                        .map(|_| server_binding(&endpoints))
                });
            let Some(binding) = binding else {
                // An old unbound grant cannot authorize a refresh at response-selected URLs.
                // Retire only that generation, without inventing an issuer binding.
                if recovery == 1 {
                    return Ok(None);
                }
                self.vault
                    .retire_generation(
                        &self.config.scope,
                        principal_key,
                        &snapshot,
                        None,
                        self.now_ms(),
                    )
                    .await?;
                continue;
            };
            assert_server_binding(&binding, &endpoints)?;
            match self
                .refresh_token_generation(principal_key, &snapshot, &binding)
                .await?
            {
                RefreshOutcome::Token(token) => return Ok(Some(token)),
                RefreshOutcome::Superseded => {
                    return self.current_refresh_winner(principal_key, &binding).await;
                }
                RefreshOutcome::Rejected if recovery == 0 => {
                    self.vault
                        .retire_generation(
                            &self.config.scope,
                            principal_key,
                            &snapshot,
                            Some(&binding),
                            self.now_ms(),
                        )
                        .await?;
                    retry_binding = Some(binding);
                    rejected_generation = Some(snapshot);
                }
                RefreshOutcome::Rejected => {
                    return Err(OAuthError::Token(
                        "refresh grant rejected after recovery".into(),
                    ));
                }
            }
        }
        Ok(None)
    }

    async fn refresh_token_generation(
        &self,
        principal_key: &str,
        snapshot: &StoredToken,
        binding: &AuthorizationServerBinding,
    ) -> Result<RefreshOutcome, OAuthError> {
        let endpoints = self.resolve_endpoints().await?;
        assert_server_binding(binding, &endpoints)?;
        let client = self.resolve_bound_client(&endpoints, Some(binding)).await?;
        let oauth_client = self.oauth_client(&endpoints, &client)?;
        let Some(refresh_token) = snapshot.refresh_token.as_ref() else {
            return Ok(RefreshOutcome::Rejected);
        };
        let refresh = RefreshToken::new(refresh_token.clone());
        let mut request = oauth_client.exchange_refresh_token(&refresh);
        if let Some(resource) = self.config.resource.as_deref() {
            request = request.add_extra_param("resource", resource);
        }
        let response = match request.request_async(&self.http).await {
            Ok(response) => response,
            Err(RequestTokenError::ServerResponse(error))
                if error.error() == &BasicErrorResponseType::InvalidGrant =>
            {
                return Ok(RefreshOutcome::Rejected);
            }
            Err(error) => return Err(OAuthError::Token(error.to_string())),
        };
        let mut token = StoredToken {
            authorization_server: Some(binding.clone()),
            ..stored_token_from_oauth2(&response, self.now_ms())
        };
        if token.refresh_token.is_none() {
            token.refresh_token = Some(refresh_token.clone());
        }
        if self
            .vault
            .save_refreshed_generation(
                &self.config.scope,
                principal_key,
                snapshot,
                &token,
                self.now_ms(),
            )
            .await?
        {
            Ok(RefreshOutcome::Token(token))
        } else {
            Ok(RefreshOutcome::Superseded)
        }
    }

    async fn current_refresh_winner(
        &self,
        principal_key: &str,
        binding: &AuthorizationServerBinding,
    ) -> Result<Option<StoredToken>, OAuthError> {
        let Some(current) = self.vault.get(&self.config.scope, principal_key).await? else {
            return Ok(None);
        };
        // Neither a callback at a different issuer nor a removed binding can authorize
        // returning credentials to this in-flight operation.
        assert_retry_binding(binding, current.authorization_server.as_ref())?;
        if !current.is_expired(self.now_ms(), self.config.expiry_skew_ms) {
            return Ok(Some(current));
        }
        if current.refresh_token.is_none() {
            return Ok(None);
        }
        // No second HTTP effect after a successful refresh. A subsequent caller can resolve
        // the current generation normally; this invocation must not spend it automatically.
        Err(OAuthError::Token(
            "credential generation changed during refresh".into(),
        ))
    }
}

fn assert_retry_binding(
    expected: &AuthorizationServerBinding,
    current: Option<&AuthorizationServerBinding>,
) -> Result<(), OAuthError> {
    let Some(current) = current else {
        return Err(OAuthError::AuthorizationServerMismatch {
            expected: expected.issuer.clone(),
            actual: "unbound recovery generation".into(),
        });
    };
    assert_server_binding(
        expected,
        &ProviderEndpoints {
            issuer: current.issuer.clone(),
            token_endpoint: current.token_endpoint.clone(),
            ..Default::default()
        },
    )
}

#[cfg(test)]
#[path = "broker_refresh_guard_tests.rs"]
mod tests;
