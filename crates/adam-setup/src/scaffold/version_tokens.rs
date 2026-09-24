//! Build-stamp token resolution (eve `setup/scaffold/version-tokens.ts`,
//! tests ported from `setup/scaffold/version-tokens.test.ts`).
//!
//! Two of eve's 5 cases are **adapted**, with no adam counterpart: "uses
//! concrete production integration dependency versions" (asserts
//! `DEFAULT_CONNECT_PACKAGE_VERSION` / `DEFAULT_MICROSANDBOX_PACKAGE_VERSION`
//! are pinned npm versions; adam has no such catalog to pin, as explained
//! above) and "resolves the node engine token from eve's own package.json
//! engines.node" (adam has no `package.json`; its toolchain-version analog is
//! the `resolves_the_rust_version_token` test below, which already covers
//! `ADAM_RUST_VERSION_TOKEN`).
//!
//! eve stamps tokens like `__EVE_PACKAGE_VERSION__` at publish time and falls
//! back to reading `package.json` / the pnpm catalog when running from an
//! unstamped dev tree, because a scaffolded project pins concrete versions for
//! a whole catalog of npm packages (`ai`, `next`, `react`, `zod`, ...).
//!
//! adam has no such catalog to stamp: a scaffolded agent crate depends on
//! exactly one adam-authored package (`adam` itself, from the workspace this
//! binary was built from) plus a pinned Rust toolchain, and every other
//! dependency a template needs (`anyhow`, `serde`, `schemars`, ...) is a loose
//! version requirement written straight into the template, the same way
//! `examples/weather-agent/Cargo.toml` writes `anyhow = "1"`. So this module
//! keeps only the two tokens that need resolving, both of which resolve from
//! this running binary rather than from disk:
//!
//! - `__ADAM_VERSION__` -> `env!("CARGO_PKG_VERSION")` (the adam workspace
//!   version, shared by every adam crate including this one).
//! - `__ADAM_RUST_VERSION__` -> [`crate::toolchain::REQUIRED_RUST_VERSION`].
//!
//! eve's `DEFAULT_CONNECT_PACKAGE_VERSION` (the `@vercel/connect` npm package a
//! Connect-auth channel/connection needs) has no adam equivalent: adam-oauth
//! broker support ships inside the `adam` crate every scaffolded project
//! already depends on, so nothing extra needs to be declared or version-pinned
//! for it. See `update/dependencies.rs` and `update/channels.rs`, which no
//! longer add a package for this reason.

use crate::{SetupError, SetupResult};

/// The adam workspace version token, stamped from this binary's own
/// `CARGO_PKG_VERSION` (adam-setup shares `workspace.package.version` with
/// every other adam crate, including `adam` itself).
pub const ADAM_VERSION_TOKEN: &str = "__ADAM_VERSION__";

/// The pinned Rust toolchain token, stamped from
/// [`crate::toolchain::REQUIRED_RUST_VERSION`].
pub const ADAM_RUST_VERSION_TOKEN: &str = "__ADAM_RUST_VERSION__";

/// Resolves a scaffold version value: a literal is returned unchanged, a
/// recognized `__ADAM_*_VERSION__` token resolves from this binary, and an
/// unrecognized token is refused loudly rather than written into a scaffolded
/// manifest verbatim (eve `resolveVersionToken`).
pub fn resolve_version_token(field: &str, value: &str) -> SetupResult<String> {
    if !value.starts_with("__") {
        return Ok(value.to_string());
    }
    match value {
        ADAM_VERSION_TOKEN => Ok(env!("CARGO_PKG_VERSION").to_string()),
        ADAM_RUST_VERSION_TOKEN => Ok(crate::toolchain::REQUIRED_RUST_VERSION.to_string()),
        other => Err(SetupError::message(format!(
            "Scaffold received an unrecognized version token ({field}={other})."
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve: "returns stamped values untouched".
    #[test]
    fn returns_a_literal_value_unchanged() {
        assert_eq!(
            resolve_version_token("adamVersion", "1.2.3").expect("literal"),
            "1.2.3"
        );
    }

    /// eve: "resolves eve runtime and dependency version tokens from eve's
    /// own package.json" (adam's analog resolves from this binary's own
    /// `CARGO_PKG_VERSION` instead of a `package.json` on disk).
    #[test]
    fn resolves_the_adam_version_token() {
        assert_eq!(
            resolve_version_token("adamVersion", ADAM_VERSION_TOKEN).expect("token"),
            env!("CARGO_PKG_VERSION")
        );
    }

    /// adapted analog of eve's "resolves the node engine token from eve's
    /// own package.json engines.node": adam has no `package.json`, so its
    /// toolchain-version token resolves from
    /// [`crate::toolchain::REQUIRED_RUST_VERSION`] instead.
    #[test]
    fn resolves_the_rust_version_token() {
        assert_eq!(
            resolve_version_token("rustVersion", ADAM_RUST_VERSION_TOKEN).expect("token"),
            crate::toolchain::REQUIRED_RUST_VERSION
        );
    }

    /// eve: "throws the unstamped error for a token with no known source".
    #[test]
    fn refuses_an_unrecognized_token() {
        let error = resolve_version_token("field", "__NOT_A_TOKEN__").expect_err("refused");
        assert!(error.to_string().contains("__NOT_A_TOKEN__"));
    }
}
