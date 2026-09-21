//! Port of eve's `cli/dev/tui/remote-auth-result.ts`.
//!
//! eve's `VerifiedVercelTarget` type-only import is unused by this file at runtime (it only
//! names a type parameter eve never actually references in this module); nothing from it is
//! ported here.

/// One action a remote-auth attempt completed that cannot be rolled back automatically (eve's
/// `RemoteAuthCompletedMutation`).
///
/// Renamed nothing here: `vercel-login` and `trusted-sources-updated` both name real Vercel
/// product actions (a `vercel` CLI login, a Trusted Sources policy write) that a self-hosted adam
/// server can still trigger when the remote target happens to be fronted by Vercel, so the wire
/// shape and copy are kept verbatim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteAuthCompletedMutation {
    /// `vercel-login`.
    VercelLogin,
    /// `trusted-sources-updated`.
    TrustedSourcesUpdated {
        /// The project the Trusted Sources policy was updated for.
        target_project_name: String,
    },
}

/// What one remote-auth preparation attempt produced (eve's `RemoteAuthPreparation`).
///
/// No `PartialEq`/`Eq`/`Debug` derive: [`RemoteAuthPreparation::Prepared`] carries a live token
/// resolver closure, which cannot implement either. [`RemoteAuthPreparation::kind`] and the
/// `Cancelled`/`Failed` payloads are what tests and callers actually compare.
#[derive(Clone)]
pub enum RemoteAuthPreparation {
    /// A verified target and a live token resolver are ready to be authorized.
    Prepared {
        /// The verified deployment target.
        target: crate::remote_connection_types::VerifiedDeploymentTarget,
        /// Resolves the current (and, on later calls, refreshed) session token.
        resolve_token: crate::remote_connection_types::ResolveTokenFn,
        /// Mutations completed before returning.
        completed_mutations: Vec<RemoteAuthCompletedMutation>,
    },
    /// The user cancelled the flow.
    Cancelled {
        /// Mutations completed before cancellation.
        completed_mutations: Vec<RemoteAuthCompletedMutation>,
    },
    /// The flow failed.
    Failed {
        /// The failure message.
        message: String,
        /// Mutations completed before the failure.
        completed_mutations: Vec<RemoteAuthCompletedMutation>,
    },
}

impl RemoteAuthPreparation {
    /// The variant's discriminant name, for test assertions that only care about the outcome
    /// kind (eve's `{ kind: "prepared" }` object-match assertions).
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Prepared { .. } => "prepared",
            Self::Cancelled { .. } => "cancelled",
            Self::Failed { .. } => "failed",
        }
    }
}

impl std::fmt::Debug for RemoteAuthPreparation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Prepared {
                target,
                completed_mutations,
                ..
            } => f
                .debug_struct("Prepared")
                .field("target", target)
                .field("completed_mutations", completed_mutations)
                .finish_non_exhaustive(),
            Self::Cancelled {
                completed_mutations,
            } => f
                .debug_struct("Cancelled")
                .field("completed_mutations", completed_mutations)
                .finish(),
            Self::Failed {
                message,
                completed_mutations,
            } => f
                .debug_struct("Failed")
                .field("message", message)
                .field("completed_mutations", completed_mutations)
                .finish(),
        }
    }
}

/// eve's `describeRemoteAuthCompletedMutations`: human-readable actions that completed and
/// cannot be rolled back automatically.
#[must_use]
pub fn describe_remote_auth_completed_mutations(
    completed_mutations: &[RemoteAuthCompletedMutation],
) -> Vec<String> {
    completed_mutations
        .iter()
        .map(|mutation| match mutation {
            RemoteAuthCompletedMutation::VercelLogin => "logged in to Vercel".to_string(),
            RemoteAuthCompletedMutation::TrustedSourcesUpdated {
                target_project_name,
            } => format!("updated Trusted Sources for {target_project_name}"),
        })
        .collect()
}

/// eve's `appendRemoteAuthMutationSummary`: adds the mutations that cannot be rolled back to an
/// authentication failure.
#[must_use]
pub fn append_remote_auth_mutation_summary(
    message: &str,
    completed_mutations: &[RemoteAuthCompletedMutation],
) -> String {
    let completed = describe_remote_auth_completed_mutations(completed_mutations);
    if completed.is_empty() {
        message.to_string()
    } else {
        format!(
            "{message} Completed before the failure: {}.",
            completed.join(", ")
        )
    }
}

/// eve's `formatRemoteAuthChallengeMessage`: formats a Vercel Deployment Protection challenge for
/// the remote TUI.
///
/// Names the real Vercel product throughout (the docs link, the CLI, the bypass-secret env var)
/// because this specific challenge — Vercel Deployment Protection fronting the deployment — is a
/// real Vercel behavior a self-hosted adam client must describe accurately, not an adam concept
/// wearing Vercel's name.
#[must_use]
pub fn format_remote_auth_challenge_message(server_url: &str) -> String {
    [
        format!("Vercel Deployment Protection blocked the request to {server_url}."),
        String::new(),
        "To access the deployment from `eve dev`, do one of:".to_string(),
        "  • Reconnect with an existing Vercel CLI session authorized for this".to_string(),
        "    deployment to configure Trusted Sources when prompted.".to_string(),
        "  • Set VERCEL_AUTOMATION_BYPASS_SECRET to a Protection Bypass for".to_string(),
        "    Automation token (Project Settings → Deployment Protection).".to_string(),
        "  • Disable Deployment Protection on the target deployment.".to_string(),
        String::new(),
        "Docs: https://vercel.com/docs/deployment-protection".to_string(),
    ]
    .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_each_mutation_kind() {
        let mutations = vec![
            RemoteAuthCompletedMutation::VercelLogin,
            RemoteAuthCompletedMutation::TrustedSourcesUpdated {
                target_project_name: "inbound".into(),
            },
        ];
        assert_eq!(
            describe_remote_auth_completed_mutations(&mutations),
            vec![
                "logged in to Vercel".to_string(),
                "updated Trusted Sources for inbound".to_string(),
            ]
        );
    }

    #[test]
    fn appends_nothing_when_no_mutations_completed() {
        assert_eq!(
            append_remote_auth_mutation_summary("Login failed.", &[]),
            "Login failed."
        );
    }

    #[test]
    fn appends_the_completed_mutation_summary() {
        let mutations = vec![RemoteAuthCompletedMutation::TrustedSourcesUpdated {
            target_project_name: "inbound".into(),
        }];
        assert_eq!(
            append_remote_auth_mutation_summary("Token request failed.", &mutations),
            "Token request failed. Completed before the failure: updated Trusted Sources for inbound."
        );
    }

    #[test]
    fn renders_tui_recovery_actions_without_the_raw_challenge_html() {
        let message = format_remote_auth_challenge_message("https://example.vercel.app");
        assert!(message.contains("https://example.vercel.app"));
        assert!(message.contains("existing Vercel CLI session"));
        assert!(message.contains("VERCEL_AUTOMATION_BYPASS_SECRET"));
        assert!(message.contains("Disable Deployment Protection"));
        assert!(message.contains("https://vercel.com/docs/deployment-protection"));
        assert!(!message.contains('<'));
        assert!(!message.to_lowercase().contains("doctype"));
    }
}
