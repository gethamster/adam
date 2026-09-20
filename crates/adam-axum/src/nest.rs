//! Mounts an adam router inside a larger [`axum::Router`] at a path prefix, the direct
//! counterpart of what eve's Nuxt/SvelteKit adapters configure as a dev-server proxy rule for
//! `/eve/v1/**` (`nuxt/module.ts`'s `extendRouteRules`, `sveltekit/module.ts`'s Vite
//! `server.proxy`) and what the Next.js adapter configures as a `rewrites()` rule
//! (`next/index.ts`). Because adam has no subprocess to route to, nesting is the whole job: axum's
//! `Router::nest` already forwards every method (`GET`/`POST`/`OPTIONS`/...), preserves headers
//! verbatim, and streams the response body without buffering, so the leased NDJSON semantics
//! [`adam_host`] implements survive unchanged.

use axum::Router;

/// Nests `inner` under `mount_path` inside a fresh top-level [`Router`].
///
/// `mount_path` may be `""` or `"/"` for "serve adam at the application's own root" (axum's
/// `Router::nest` does not accept an empty or root prefix, so that case merges the routers
/// instead — the visible behavior an embedder wants is the same either way: every one of
/// `inner`'s routes answers at the path it declared). Any other value is used as an axum nest
/// prefix as-is (no added or stripped trailing slash beyond what `Router::nest` itself expects).
pub fn nest_at(mount_path: &str, inner: Router) -> Router {
    match mount_path {
        "" | "/" => Router::new().merge(inner),
        prefix => Router::new().nest(prefix, inner),
    }
}

/// Nests `inner` under `mount_path` onto an existing `outer` router, for an embedder that already
/// has other routes of its own and wants to add adam's alongside them in one call.
pub fn nest_onto(outer: Router, mount_path: &str, inner: Router) -> Router {
    match mount_path {
        "" | "/" => outer.merge(inner),
        prefix => outer.nest(prefix, inner),
    }
}
