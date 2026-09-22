//! Per-step cache of resolved connection authorization tokens
//! (`runtime/connections/authorization-tokens.ts`).
//!
//! Keyed by `(authorization_scope, principal_key)` so two users on the same session never share
//! a user-scoped token and two resolved connection instances never share credentials. Stored as
//! a *virtual* context value and wiped between workflow steps, so bearer tokens are never
//! serialized into the durable step payload. Cross-step reuse is delegated to the upstream
//! authorization provider, which owns the refresh grant.

use adam_context::{ContextContainer, ContextReaderExt};
use adam_definitions::connection::TokenResult;
use indexmap::IndexMap;

/// Inner map of `principal_key` -> [`TokenResult`] for one authorization scope.
pub type PrincipalTokenCache = IndexMap<String, TokenResult>;
/// Outer map of authorization scope -> [`PrincipalTokenCache`].
pub type ConnectionAuthorizationTokens = IndexMap<String, PrincipalTokenCache>;

adam_context::context_key!(
    transient
    /// Virtual context key mapping authorization scope to a per-principal token cache.
    pub static CONNECTION_AUTHORIZATION_TOKENS_KEY: ConnectionAuthorizationTokens = "eve.connectionAuthorizationTokens"
);

/// Returns the cached token for `(authorization_scope, principal_key)` when it is still valid.
/// Expired entries are a cache miss so callers re-run the authorization flow.
pub fn read_cached_token(
    ctx: &ContextContainer,
    authorization_scope: &str,
    principal_key: &str,
    now_ms: u64,
) -> Option<TokenResult> {
    let entry = ctx
        .get(&CONNECTION_AUTHORIZATION_TOKENS_KEY)?
        .get(authorization_scope)?
        .get(principal_key)?;
    if entry.expires_at.is_some_and(|expires| expires <= now_ms) {
        return None;
    }
    Some(entry.clone())
}

/// Persists a freshly resolved token under `(authorization_scope, principal_key)`. Entries for
/// other principals in the same scope are left in place.
pub fn write_cached_token(
    ctx: &mut ContextContainer,
    authorization_scope: &str,
    principal_key: &str,
    token: TokenResult,
) {
    let mut existing = ctx
        .get(&CONNECTION_AUTHORIZATION_TOKENS_KEY)
        .cloned()
        .unwrap_or_default();
    existing
        .entry(authorization_scope.to_string())
        .or_default()
        .insert(principal_key.to_string(), token);
    ctx.set_virtual_context(&CONNECTION_AUTHORIZATION_TOKENS_KEY, existing);
}

/// Drops the cached token for `(authorization_scope, principal_key)`, if present. Used when the
/// remote server rejects an already-resolved bearer (HTTP 401).
pub fn evict_cached_token(
    ctx: &mut ContextContainer,
    authorization_scope: &str,
    principal_key: &str,
) {
    let Some(existing) = ctx.get(&CONNECTION_AUTHORIZATION_TOKENS_KEY) else {
        return;
    };
    let Some(per_scope) = existing.get(authorization_scope) else {
        return;
    };
    if !per_scope.contains_key(principal_key) {
        return;
    }
    let mut existing = existing.clone();
    if let Some(per_scope) = existing.get_mut(authorization_scope) {
        per_scope.shift_remove(principal_key);
    }
    ctx.set_virtual_context(&CONNECTION_AUTHORIZATION_TOKENS_KEY, existing);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(value: &str, expires_at: Option<u64>) -> TokenResult {
        TokenResult {
            token: value.into(),
            expires_at,
            provider_subject: None,
        }
    }

    #[test]
    fn reads_back_a_written_token() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("t", None));
        assert_eq!(
            read_cached_token(&ctx, "linear", "app", 1_000).map(|entry| entry.token),
            Some("t".to_string())
        );
    }

    #[test]
    fn returns_none_for_a_missing_scope_or_principal() {
        let mut ctx = ContextContainer::new();
        assert!(read_cached_token(&ctx, "linear", "app", 0).is_none());
        write_cached_token(&mut ctx, "linear", "app", token("t", None));
        assert!(read_cached_token(&ctx, "notion", "app", 0).is_none());
        assert!(read_cached_token(&ctx, "linear", "[\"user\",null,\"u\"]", 0).is_none());
    }

    #[test]
    fn treats_an_expired_entry_as_a_cache_miss() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("t", Some(1_000)));
        assert!(read_cached_token(&ctx, "linear", "app", 1_000).is_none());
        assert!(read_cached_token(&ctx, "linear", "app", 999).is_some());
    }

    #[test]
    fn keeps_other_principals_in_the_same_scope() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("app-token", None));
        write_cached_token(&mut ctx, "linear", "user", token("user-token", None));
        assert_eq!(
            read_cached_token(&ctx, "linear", "app", 0).map(|entry| entry.token),
            Some("app-token".to_string())
        );
        assert_eq!(
            read_cached_token(&ctx, "linear", "user", 0).map(|entry| entry.token),
            Some("user-token".to_string())
        );
    }

    #[test]
    fn evicts_only_the_named_principal() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("app-token", None));
        write_cached_token(&mut ctx, "linear", "user", token("user-token", None));
        evict_cached_token(&mut ctx, "linear", "app");
        assert!(read_cached_token(&ctx, "linear", "app", 0).is_none());
        assert!(read_cached_token(&ctx, "linear", "user", 0).is_some());
    }

    #[test]
    fn eviction_is_a_no_op_when_nothing_is_cached() {
        let mut ctx = ContextContainer::new();
        evict_cached_token(&mut ctx, "linear", "app");
        assert!(ctx.get(&CONNECTION_AUTHORIZATION_TOKENS_KEY).is_none());
    }

    #[test]
    fn the_cache_is_never_serialized_into_durable_context() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("t", None));
        assert!(!ctx.has_durable("eve.connectionAuthorizationTokens"));
        ctx.clear_virtual_context();
        assert!(read_cached_token(&ctx, "linear", "app", 0).is_none());
    }

    // eve `authorization-tokens.test.ts` cases not covered by the consolidated tests above.

    #[test]
    fn writes_additional_entries_without_overwriting_existing_ones() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("a", None));
        write_cached_token(&mut ctx, "github", "app", token("b", None));
        let cache = ctx.get(&CONNECTION_AUTHORIZATION_TOKENS_KEY).unwrap();
        assert_eq!(cache.len(), 2);
        assert_eq!(cache["github"]["app"].token, "b");
        assert_eq!(cache["linear"]["app"].token, "a");
    }

    #[test]
    fn overwrites_an_existing_entry_on_re_write() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("old", None));
        write_cached_token(&mut ctx, "linear", "app", token("new", None));
        assert_eq!(
            read_cached_token(&ctx, "linear", "app", 0),
            Some(token("new", None))
        );
    }

    #[test]
    fn returns_the_cached_token_when_expires_at_is_in_the_future() {
        let mut ctx = ContextContainer::new();
        write_cached_token(&mut ctx, "linear", "app", token("abc", Some(61_000)));
        assert_eq!(
            read_cached_token(&ctx, "linear", "app", 1_000),
            Some(token("abc", Some(61_000)))
        );
    }
}
