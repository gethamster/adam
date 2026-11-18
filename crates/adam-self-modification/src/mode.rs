//! The mutually exclusive local / deployed editing mode (`self-modification/mode.ts`).

use adam_protocol::{AuthAttributeValue, SessionAuthContext};
use adam_sandbox::env::SandboxEnv;

use crate::config::ResolvedSelfModificationConfig;

/// adam's analog of eve's `EVE_DEV`: set to `1` by `adam dev`.
pub const SELF_MODIFICATION_DEV_ENV: &str = "ADAM_DEV";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelfModificationMode {
    Local,
    Disabled,
    Deployed,
}

/// True when the process runs under `adam dev` (`process.env.EVE_DEV === "1"`). The environment
/// is injected rather than read directly so mode resolution stays deterministic in tests.
pub fn is_self_modification_dev(env: &dyn SandboxEnv) -> bool {
    env.var(SELF_MODIFICATION_DEV_ENV).as_deref() == Some("1")
}

/// Local source access requires an authenticated developer, independently of host dev mode.
pub(crate) fn is_local_developer(principal: Option<&SessionAuthContext>) -> bool {
    let Some(principal) = principal else {
        return false;
    };
    if principal.authenticator == "local-dev" {
        return true;
    }
    let development_environment = matches!(
        principal.attributes.get("environment"),
        Some(AuthAttributeValue::One(environment)) if environment == "development"
    );
    let developer_subject = matches!(
        (principal.subject.as_deref(), principal.attributes.get("user_id")),
        (Some(subject), Some(AuthAttributeValue::One(user_id))) if subject == user_id
    );
    principal.authenticator == "oidc"
        && principal.issuer.as_deref().is_some_and(|issuer| {
            issuer == "https://oidc.vercel.com" || issuer.starts_with("https://oidc.vercel.com/")
        })
        && development_environment
        && developer_subject
}

/// Resolves the mutually exclusive local or deployed editing mode.
pub fn resolve_self_modification_mode(
    config: &ResolvedSelfModificationConfig,
    dev: bool,
) -> SelfModificationMode {
    if dev {
        return if config.local_enabled {
            SelfModificationMode::Local
        } else {
            SelfModificationMode::Disabled
        };
    }
    if config.deployed.is_none() {
        SelfModificationMode::Disabled
    } else {
        SelfModificationMode::Deployed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{SelfModificationConfig, resolve_self_modification_config};

    #[test]
    fn disables_local_editing_when_the_mount_opts_out() {
        let config = resolve_self_modification_config(&SelfModificationConfig {
            local: Some(crate::config::LocalSelfModificationConfig {
                enabled: Some(false),
            }),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            resolve_self_modification_mode(&config, true),
            SelfModificationMode::Disabled
        );
        assert_eq!(
            resolve_self_modification_mode(&config, false),
            SelfModificationMode::Disabled
        );
    }

    #[test]
    fn local_is_the_default_under_dev() {
        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        assert_eq!(
            resolve_self_modification_mode(&config, true),
            SelfModificationMode::Local
        );
        assert_eq!(
            resolve_self_modification_mode(&config, false),
            SelfModificationMode::Disabled
        );
    }
}
