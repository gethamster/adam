//! Framework-owned callback URLs (`execution/workflow-callback-url.ts`).
//!
//! adam has no Vercel deployment URLs or protection-bypass secrets: the base URL is the public
//! origin the host serves, optionally carrying a mount prefix for a named multi-agent mount.
//! [`normalize_public_route_prefix`] ports eve's `normalizePublicRoutePrefix`
//! (`shared/public-route-prefix.ts`).

/// Environment variable carrying the public origin of this deployment.
pub const PUBLIC_URL_ENV: &str = "ADAM_PUBLIC_URL";
/// Environment variable carrying the public route prefix of a named mount.
pub const PUBLIC_ROUTE_PREFIX_ENV: &str = "EVE_PUBLIC_ROUTE_PREFIX";

/// Resolves the base URL used for framework-owned workflow callbacks.
pub fn resolve_workflow_callback_base_url(metadata_url: &str) -> String {
    resolve_workflow_callback_base_url_from(
        metadata_url,
        std::env::var(PUBLIC_URL_ENV).ok().as_deref(),
        std::env::var(PUBLIC_ROUTE_PREFIX_ENV).ok().as_deref(),
    )
}

/// [`resolve_workflow_callback_base_url`] over explicit settings: the configured public URL
/// (eve's local-world base URL) wins over the run metadata URL, the trailing slash is dropped, and
/// a named mount's public route prefix is appended.
pub fn resolve_workflow_callback_base_url_from(
    metadata_url: &str,
    public_url: Option<&str>,
    public_route_prefix: Option<&str>,
) -> String {
    let configured = public_url.map(str::trim).filter(|value| !value.is_empty());
    let resolved = configured.unwrap_or(metadata_url);
    let base = resolved.trim_end_matches('/').to_string();
    match normalize_public_route_prefix(public_route_prefix) {
        None => base,
        Some(prefix) => format!("{base}{prefix}"),
    }
}

/// Builds a framework-owned callback URL from a resolved base URL.
///
/// `callback_path` is appended to the full base URL rather than resolved against it: the base may
/// carry a public route prefix path, which URL resolution would drop for absolute paths.
/// A named workspace mount (`/eve/<name>`) takes the compact form (`/eve/<name>/v1/...`,
/// `joinEveRoutePath`), since that is the only path the workspace gateway routes to the member.
pub fn create_workflow_callback_url(base_url: &str, callback_path: &str) -> String {
    let callback = url::Url::parse("http://eve.local")
        .and_then(|base| base.join(callback_path))
        .ok();
    let Ok(mut url) = url::Url::parse(base_url) else {
        let base = base_url.trim_end_matches('/');
        let path = callback_path.trim_start_matches('/');
        return format!("{base}/{path}");
    };
    let (path, query) = match &callback {
        Some(callback) => (
            callback.path().to_string(),
            callback.query().map(str::to_string),
        ),
        None => (callback_path.to_string(), None),
    };
    let joined = adam_protocol::routes::join_eve_route_path(url.path(), &path);
    url.set_path(&joined);
    url.set_query(query.as_deref());
    url.to_string()
}

/// The parent-derived callback URL a remote task child answers input through
/// (`createRemoteTaskInputCallbackUrl`). adam has no Vercel protection-bypass secret to fold in,
/// so this is [`create_workflow_callback_url`] under eve's name.
pub fn create_remote_task_input_callback_url(base_url: &str, callback_path: &str) -> String {
    create_workflow_callback_url(base_url, callback_path)
}

/// Normalizes a configured mount prefix into `/prefix` form, or `None` when unset.
pub fn normalize_public_route_prefix(value: Option<&str>) -> Option<String> {
    let value = value?.trim().trim_end_matches('/');
    if value.is_empty() || value == "/" {
        return None;
    }
    Some(match value.strip_prefix('/') {
        Some(rest) => format!("/{rest}"),
        None => format!("/{value}"),
    })
}

/// The deployment origin `serve` installs at boot: the configured public URL, else the loopback
/// origin of the bound address. eve reads `getWorkflowMetadata().url` here; adam's run metadata
/// carries no URL, so the host publishes it once per process instead.
static DEPLOYMENT_ORIGIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Publishes the origin framework-owned callback URLs are minted against. Later calls are
/// ignored (one deployment per process).
pub fn install_deployment_origin(origin: impl Into<String>) {
    let _ = DEPLOYMENT_ORIGIN.set(origin.into());
}

/// The callback base URL for this deployment (`resolveWorkflowCallbackBaseUrl`), or `None`
/// outside a served deployment when no public URL is configured either.
pub fn callback_base_url() -> Option<String> {
    let origin = DEPLOYMENT_ORIGIN.get().cloned().or_else(|| {
        std::env::var(PUBLIC_URL_ENV)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    })?;
    Some(resolve_workflow_callback_base_url(&origin))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_a_callback_path_onto_the_base_url() {
        assert_eq!(
            create_workflow_callback_url("http://localhost:3000/", "/eve/v1/callback/abc"),
            "http://localhost:3000/eve/v1/callback/abc"
        );
        assert_eq!(
            create_workflow_callback_url("http://localhost:3000/agents/one", "eve/v1/activity/t"),
            "http://localhost:3000/agents/one/eve/v1/activity/t"
        );
    }

    #[test]
    fn a_named_workspace_mount_uses_the_compact_route() {
        assert_eq!(
            create_workflow_callback_url(
                "http://localhost:3000/eve/support",
                "/eve/v1/callback/abc"
            ),
            "http://localhost:3000/eve/support/v1/callback/abc"
        );
        assert_eq!(
            create_workflow_callback_url(
                "https://agents.example.com/eve/support/",
                "/eve/v1/task-input/t?x=1"
            ),
            "https://agents.example.com/eve/support/v1/task-input/t?x=1"
        );
    }

    #[test]
    fn normalizes_mount_prefixes() {
        assert_eq!(normalize_public_route_prefix(None), None);
        assert_eq!(normalize_public_route_prefix(Some("  ")), None);
        assert_eq!(normalize_public_route_prefix(Some("/")), None);
        assert_eq!(
            normalize_public_route_prefix(Some("agents/one/")),
            Some("/agents/one".to_string())
        );
        assert_eq!(
            normalize_public_route_prefix(Some("/agents/one")),
            Some("/agents/one".to_string())
        );
    }

    // --- eve `shared/public-route-prefix.test.ts` -----------------------------------------------

    /// eve: "returns undefined for values resolving to the root route".
    #[test]
    fn returns_undefined_for_values_resolving_to_the_root_route() {
        assert_eq!(normalize_public_route_prefix(None), None);
        assert_eq!(normalize_public_route_prefix(Some("")), None);
        assert_eq!(normalize_public_route_prefix(Some("   ")), None);
        assert_eq!(normalize_public_route_prefix(Some("/")), None);
        assert_eq!(normalize_public_route_prefix(Some("//")), None);
    }

    /// eve: "adds the leading slash".
    #[test]
    fn adds_the_leading_slash() {
        assert_eq!(
            normalize_public_route_prefix(Some("eve/support")),
            Some("/eve/support".to_string())
        );
    }

    /// eve: "strips trailing slashes".
    #[test]
    fn strips_trailing_slashes() {
        assert_eq!(
            normalize_public_route_prefix(Some("/eve/support/")),
            Some("/eve/support".to_string())
        );
        assert_eq!(
            normalize_public_route_prefix(Some("/eve/support//")),
            Some("/eve/support".to_string())
        );
    }

    /// eve: "keeps an already-normalized prefix unchanged".
    #[test]
    fn keeps_an_already_normalized_prefix_unchanged() {
        assert_eq!(
            normalize_public_route_prefix(Some("/eve/support")),
            Some("/eve/support".to_string())
        );
    }

    // --- eve `execution/workflow-callback-url.test.ts` ------------------------------------------
    //
    // adam has no Vercel deployment URLs or protection-bypass secret, so these 7 cases have no
    // subject and are adapted (see the module docs): "returns null outside production", "uses the
    // project production URL in production", "adds the Vercel automation bypass query param when
    // configured", "preserves existing callback query params when adding the Vercel bypass query
    // param", "prefers the stable Vercel production URL over a local world override", "appends the
    // public route prefix to the stable Vercel production URL", "adds the bypass only for the
    // current Vercel deployment host".
    // `ADAM_PUBLIC_URL` plays the part of eve's `WORKFLOW_LOCAL_BASE_URL`.

    #[test]
    fn uses_workflow_metadata_when_no_callback_override_is_configured() {
        assert_eq!(
            resolve_workflow_callback_base_url_from("http://localhost:3000/", Some(""), None),
            "http://localhost:3000"
        );
    }

    #[test]
    fn prefers_the_active_local_world_base_url_and_removes_its_trailing_slash() {
        assert_eq!(
            resolve_workflow_callback_base_url_from(
                "http://localhost:3000",
                Some("http://127.0.0.1:2000/"),
                None
            ),
            "http://127.0.0.1:2000"
        );
    }

    #[test]
    fn appends_the_configured_public_route_prefix_to_the_resolved_base() {
        assert_eq!(
            resolve_workflow_callback_base_url_from(
                "https://deployment.example.com/",
                None,
                Some("/eve/support")
            ),
            "https://deployment.example.com/eve/support"
        );
    }

    #[test]
    fn ignores_a_public_route_prefix_resolving_to_the_root_route() {
        assert_eq!(
            resolve_workflow_callback_base_url_from("http://localhost:3000", None, Some("/")),
            "http://localhost:3000"
        );
    }

    #[test]
    fn preserves_a_public_route_prefix_carried_by_the_base_url() {
        assert_eq!(
            create_workflow_callback_url(
                "https://agent.example.com/eve/support",
                "/eve/v1/callback/eve%3Aparent-token"
            ),
            "https://agent.example.com/eve/support/v1/callback/eve%3Aparent-token"
        );
    }

    /// eve: "preserves the prefix when adding the Vercel bypass query param"; without a bypass
    /// secret the prefix and the callback's own query survive.
    #[test]
    fn preserves_the_prefix_and_the_callback_query() {
        assert_eq!(
            create_workflow_callback_url(
                "https://agent.example.com/eve/support",
                "/eve/v1/connections/linear/callback/tok123?code=abc"
            ),
            "https://agent.example.com/eve/support/v1/connections/linear/callback/tok123?code=abc"
        );
        assert_eq!(
            create_workflow_callback_url(
                "https://agent.example.com",
                "/eve/v1/connections/linear/callback/tok123?code=abc"
            ),
            "https://agent.example.com/eve/v1/connections/linear/callback/tok123?code=abc"
        );
    }

    #[test]
    fn does_not_disclose_the_bypass_to_an_external_remote_host() {
        assert_eq!(
            create_remote_task_input_callback_url(
                "https://remote.example",
                "/eve/v1/task-input/token"
            ),
            "https://remote.example/eve/v1/task-input/token"
        );
    }

    #[test]
    fn does_not_add_the_vercel_bypass_to_loopback_http() {
        assert_eq!(
            create_remote_task_input_callback_url(
                "http://127.0.0.1:3000",
                "/eve/v1/task-input/token"
            ),
            "http://127.0.0.1:3000/eve/v1/task-input/token"
        );
    }
}
