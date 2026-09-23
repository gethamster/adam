//! Framework-owned callback URLs (`execution/workflow-callback-url.ts`).
//!
//! adam has no Vercel deployment URLs or protection-bypass secrets: the base URL is the public
//! origin the host serves, optionally carrying a mount prefix for a named multi-agent mount.

/// Environment variable carrying the public origin of this deployment.
pub const PUBLIC_URL_ENV: &str = "ADAM_PUBLIC_URL";
/// Environment variable carrying the public route prefix of a named mount.
pub const PUBLIC_ROUTE_PREFIX_ENV: &str = "EVE_PUBLIC_ROUTE_PREFIX";

/// Resolves the base URL used for framework-owned workflow callbacks.
pub fn resolve_workflow_callback_base_url(metadata_url: &str) -> String {
    let configured = std::env::var(PUBLIC_URL_ENV)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let resolved = configured.unwrap_or_else(|| metadata_url.to_string());
    let base = resolved.trim_end_matches('/').to_string();
    match normalize_public_route_prefix(std::env::var(PUBLIC_ROUTE_PREFIX_ENV).ok().as_deref()) {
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
}
