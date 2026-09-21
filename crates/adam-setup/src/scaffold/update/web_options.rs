//! Resolves scaffold options for the Web Chat client crate (eve
//! `setup/scaffold/update/web-options.ts`).
//!
//! eve resolves a whole npm dependency catalog (`ai`, `next`, `react`, `zod`,
//! `streamdown`, `better-auth`, ...) because the generated Next.js chat app
//! depends on all of them, gated by `evePackage` (eve's version+node-engine
//! contract). adam's Web Chat client depends on exactly one adam-authored
//! package (`adam-client`, see `crate::scaffold::create::web_template`) plus
//! a couple of loose-versioned WASM crates baked straight into the template,
//! so there is no per-package version catalog to resolve here — only the
//! adam package version itself, which is what [`WebPackageVersions`] carries.
//!
//! eve's `WebAuthentication = "sign-in-with-vercel"` names a Vercel-hosted
//! auth partner integration adam has no equivalent for (adam ships no
//! platform-specific "sign in with X" scaffold today; the framework default
//! is `local_dev()` + `placeholder_auth()`, see
//! `docs/snippets/src/channels/eve_channel.rs`). [`WebAuthentication`] keeps
//! the option's *shape* — a caller can still select an authentication
//! strategy — with `Placeholder` as the only variant until a first adam
//! auth-provider integration exists to add a second one.

use crate::SetupResult;
use crate::scaffold::create::project::resolve_adam_version;

/// Authentication strategy generated for Web Chat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WebAuthentication {
    /// The framework's fail-closed placeholder (`local_dev()` +
    /// `placeholder_auth()`). Replace with real auth before going live, same
    /// as `crates/adam/src/channels.rs`'s own default documents.
    #[default]
    Placeholder,
}

/// Requested package versions for the Web Chat client crate.
#[derive(Debug, Clone, Default)]
pub struct WebPackageVersions {
    /// Override for the `adam-client`/`adam` version stamped into
    /// `web/Cargo.toml`. `None` resolves the running binary's own version.
    pub adam_version: Option<String>,
}

/// Resolved package versions for the Web Chat client crate.
#[derive(Debug, Clone)]
pub struct ResolvedWebPackageVersions {
    pub adam_version: String,
}

/// Resolves [`WebPackageVersions`], defaulting every field (eve
/// `resolveWebPackageVersions`). `authentication` is accepted for parity with
/// eve's signature (where it changes the resolved `next` version) even though
/// it does not currently affect any adam version.
pub fn resolve_web_package_versions(
    input: Option<&WebPackageVersions>,
    _authentication: Option<WebAuthentication>,
) -> SetupResult<ResolvedWebPackageVersions> {
    let overridden = input.and_then(|versions| versions.adam_version.as_deref());
    Ok(ResolvedWebPackageVersions {
        adam_version: resolve_adam_version(overridden)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_the_running_binarys_own_version() {
        let resolved = resolve_web_package_versions(None, None).expect("resolve");
        assert_eq!(resolved.adam_version, env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn honours_an_explicit_override() {
        let versions = WebPackageVersions {
            adam_version: Some("9.9.9".to_string()),
        };
        let resolved =
            resolve_web_package_versions(Some(&versions), Some(WebAuthentication::Placeholder))
                .expect("resolve");
        assert_eq!(resolved.adam_version, "9.9.9");
    }
}
