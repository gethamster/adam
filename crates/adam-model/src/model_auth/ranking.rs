//! Gateway credential ranking (`resolveGatewayCredential` in
//! `internal/resolve-model-endpoint-status.ts`): the one precedence authority shared by the host's
//! `resolveModelEndpointStatus` and setup's link flow.

/// Where a winning gateway API key was observed (`GatewayCredentialSource`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GatewayCredentialSource {
    /// `AI_GATEWAY_API_KEY` in an app env file (the file's name).
    EnvFile { path: String },
    /// `AI_GATEWAY_API_KEY` exported by the shell; not adam's to remove.
    Shell,
}

/// Everywhere the two gateway credentials can be observed (`GatewayCredentialEvidence`). Callers
/// fill in whatever their vantage point can see and the resolver ranks it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GatewayCredentialEvidence {
    /// `AI_GATEWAY_API_KEY` found in an app env file (the file's name).
    pub api_key_file: Option<String>,
    /// `AI_GATEWAY_API_KEY` present in the process environment.
    pub api_key_in_env: bool,
    /// `VERCEL_OIDC_TOKEN` found in an app env file (the file's name).
    pub oidc_file: Option<String>,
    /// An OIDC token is otherwise available (env or linked-project lookup).
    pub oidc_available: bool,
}

/// The winning gateway credential (`GatewayCredentialResolution`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GatewayCredentialResolution {
    /// An API key wins; `source` says where it lives.
    ApiKey { source: GatewayCredentialSource },
    /// Only an OIDC token is available; `file` names the env file holding it, when known.
    Oidc { file: Option<String> },
}

impl GatewayCredentialResolution {
    /// The `credential` value reported in a `ModelEndpointStatus` (`api-key` | `oidc`).
    pub fn credential(&self) -> &'static str {
        match self {
            Self::ApiKey { .. } => "api-key",
            Self::Oidc { .. } => "oidc",
        }
    }
}

/// Ranks gateway credentials using runtime precedence (`resolveGatewayCredential`): an env-file
/// key, then a shell key, then OIDC (env-file attribution first).
pub fn resolve_gateway_credential(
    evidence: &GatewayCredentialEvidence,
) -> Option<GatewayCredentialResolution> {
    let source = match (&evidence.api_key_file, evidence.api_key_in_env) {
        (Some(path), _) => Some(GatewayCredentialSource::EnvFile { path: path.clone() }),
        (None, true) => Some(GatewayCredentialSource::Shell),
        (None, false) => None,
    };
    if let Some(source) = source {
        return Some(GatewayCredentialResolution::ApiKey { source });
    }
    if evidence.oidc_file.is_some() || evidence.oidc_available {
        return Some(GatewayCredentialResolution::Oidc {
            file: evidence.oidc_file.clone(),
        });
    }
    None
}

/// `hasEnvValue`: true when an environment value is present and non-blank.
pub fn has_env_value(value: Option<&str>) -> bool {
    value.is_some_and(|value| !value.trim().is_empty())
}

#[cfg(test)]
mod tests {
    //! The `resolveGatewayCredential` cases of `internal/resolve-model-endpoint-status.test.ts`.

    use super::*;

    /// "ranks an env-file key first, attributing its location"
    #[test]
    fn ranks_an_env_file_key_first_attributing_its_location() {
        assert_eq!(
            resolve_gateway_credential(&GatewayCredentialEvidence {
                api_key_file: Some(".env.local".into()),
                api_key_in_env: true,
                oidc_file: Some(".env".into()),
                oidc_available: false,
            }),
            Some(GatewayCredentialResolution::ApiKey {
                source: GatewayCredentialSource::EnvFile {
                    path: ".env.local".into()
                }
            })
        );
    }

    /// "ranks a shell key over an OIDC token"
    #[test]
    fn ranks_a_shell_key_over_an_oidc_token() {
        assert_eq!(
            resolve_gateway_credential(&GatewayCredentialEvidence {
                api_key_in_env: true,
                oidc_available: true,
                ..Default::default()
            }),
            Some(GatewayCredentialResolution::ApiKey {
                source: GatewayCredentialSource::Shell
            })
        );
    }

    /// "falls to oidc only when no key exists anywhere"
    #[test]
    fn falls_to_oidc_only_when_no_key_exists_anywhere() {
        assert_eq!(
            resolve_gateway_credential(&GatewayCredentialEvidence {
                oidc_file: Some(".env.local".into()),
                ..Default::default()
            }),
            Some(GatewayCredentialResolution::Oidc {
                file: Some(".env.local".into())
            })
        );
        assert_eq!(
            resolve_gateway_credential(&GatewayCredentialEvidence {
                oidc_available: true,
                ..Default::default()
            }),
            Some(GatewayCredentialResolution::Oidc { file: None })
        );
    }

    /// "resolves nothing when no credential is observable"
    #[test]
    fn resolves_nothing_when_no_credential_is_observable() {
        assert_eq!(
            resolve_gateway_credential(&GatewayCredentialEvidence::default()),
            None
        );
    }
}
