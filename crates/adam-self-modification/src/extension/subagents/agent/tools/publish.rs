//! `publish` (`extension/subagents/agent/tools/publish.ts`).
//!
//! Only resolved in deployed mode. The proposal is validated with `cargo check --offline` before
//! any publication credential is resolved (adam's replacement for eve's build step — see
//! [`crate::validation`]), and the whole operation holds the workspace lock so two turns can never
//! interleave over one checkout.

use std::sync::Arc;

use adam_definitions::context::SessionInfo;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_protocol::JsonObject;
use adam_sandbox::env::SandboxEnv;
use adam_tools::schema::{described, required, schema_object, strict_object, string};
use serde::Deserialize;

use crate::SelfModificationError;
use crate::config::ResolvedDeployedSelfModificationConfig;
use crate::credentials::create_github_credential_provider;
use crate::git::{CommandSandbox, SandboxSessionSurface};
use crate::git_workspace::read_prepared_self_modification_workspace;
use crate::github_publisher::{
    GITHUB_API, GitHubDraftPublisherInput, PublishedSelfModificationProposal,
    publish_github_draft_pull_request,
};
use crate::validation::{SelfModificationValidation, validate_self_modification_workspace};
use crate::workspace_lock::with_self_modification_workspace_lock;

pub const PUBLISH_DESCRIPTION: &str = "Publish the complete validated agent source change as one draft pull request. Merge and deployment do not occur.";

pub fn publish_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        required(
            "summary",
            described(
                serde_json::json!({ "type": "string", "minLength": 1, "maxLength": 10000 }),
                "Concise description of the proposed agent source change.",
            ),
        ),
        required(
            "title",
            described(
                serde_json::json!({ "type": "string", "minLength": 1, "maxLength": 256 }),
                "Concise draft pull request title.",
            ),
        ),
    ]))
}

pub fn publish_output_schema() -> JsonObject {
    schema_object(strict_object(&[
        required("branch", string()),
        required(
            "changedPaths",
            serde_json::json!({ "type": "array", "items": { "type": "string" } }),
        ),
        required("commitSha", string()),
        required("deployed", literal_false()),
        required("draft", literal_true()),
        required("merged", literal_false()),
        required("pullRequestUrl", string()),
        required("repository", string()),
        required("targetBranch", string()),
    ]))
}

fn literal_true() -> adam_protocol::JsonValue {
    serde_json::json!({ "type": "boolean", "const": true })
}

fn literal_false() -> adam_protocol::JsonValue {
    serde_json::json!({ "type": "boolean", "const": false })
}

#[derive(Clone, Debug, Deserialize)]
pub struct PublishInput {
    pub summary: String,
    pub title: String,
}

/// Derives replay identity only from adam's verified delegation lineage.
pub fn publication_operation_id(session: &SessionInfo) -> Result<String, SelfModificationError> {
    let Some(parent) = session.parent.as_ref() else {
        return Err(SelfModificationError::new(
            "Production publication requires a delegated child session.",
        ));
    };
    Ok(format!(
        "{}:{}:{}:{}:{}",
        parent.root_session_id, parent.session_id, parent.turn.id, parent.call_id, session.id
    ))
}

/// Runs one publication. Exposed for tests; the tool's executor delegates here.
#[allow(clippy::too_many_arguments)]
pub async fn execute_publish(
    input: &PublishInput,
    deployed: &ResolvedDeployedSelfModificationConfig,
    sandbox: &dyn CommandSandbox,
    workspace_key: &str,
    operation_id: &str,
    api_base_url: &str,
    env: Arc<dyn SandboxEnv>,
) -> Result<PublishedSelfModificationProposal, SelfModificationError> {
    if input.summary.trim().is_empty() || input.title.trim().is_empty() {
        return Err(SelfModificationError::new(
            "Production publication requires a valid title and summary.",
        ));
    }
    with_self_modification_workspace_lock(workspace_key, || async {
        let workspace = read_prepared_self_modification_workspace(
            sandbox,
            &deployed.directory,
            deployed.repository.clone(),
            &deployed.target_branch,
        )
        .await?;
        // adam's replacement for eve's build step: a proposal that does not compile is never
        // published, and the credential is never resolved for one.
        match validate_self_modification_workspace(sandbox, &workspace).await? {
            SelfModificationValidation::Passed { .. } => {}
            SelfModificationValidation::Failed { message, .. } => {
                return Err(SelfModificationError::new(message));
            }
        }
        publish_github_draft_pull_request(GitHubDraftPublisherInput {
            credential_provider: create_github_credential_provider(&deployed.credentials, env),
            description: &input.summary,
            api_base_url,
            operation_id,
            sandbox,
            title: &input.title,
            workspace: &workspace,
        })
        .await
    })
    .await
}

/// The `publish` tool definition. Only deployed mode resolves it.
pub fn publish(
    deployed: ResolvedDeployedSelfModificationConfig,
    env: Arc<dyn SandboxEnv>,
) -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        PUBLISH_DESCRIPTION,
        publish_input_schema(),
        Arc::new(move |input, ctx| {
            let deployed = deployed.clone();
            let env = env.clone();
            Box::pin(async move {
                let input: PublishInput = adam_tools::parse_input(input)?;
                let operation_id = publication_operation_id(ctx.session())
                    .map_err(|error| ToolError::message(error.to_string()))?;
                let session = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let sandbox = SandboxSessionSurface::new(session);
                let workspace_key = format!("sandbox:{}", sandbox.id());
                let result = execute_publish(
                    &input,
                    &deployed,
                    &sandbox,
                    &workspace_key,
                    &operation_id,
                    GITHUB_API,
                    env,
                )
                .await
                .map_err(|error| ToolError::message(error.to_string()))?;
                Ok(ToolOutcome::Value(adam_tools::to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(publish_output_schema());
    definition
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::context::SessionAuth;
    use adam_protocol::{SessionParent, SessionTurn};

    fn turn(id: &str, sequence: u64) -> SessionTurn {
        SessionTurn {
            id: id.to_string(),
            sequence,
        }
    }

    #[test]
    fn derives_operation_identity_from_trusted_parent_lineage() {
        let session = SessionInfo {
            id: "child-session".into(),
            auth: SessionAuth::default(),
            turn: turn("child-turn", 0),
            parent: Some(SessionParent {
                call_id: "delegate-call".into(),
                root_session_id: "root-session".into(),
                session_id: "parent-session".into(),
                turn: turn("parent-turn", 2),
            }),
        };
        assert_eq!(
            publication_operation_id(&session).unwrap(),
            "root-session:parent-session:parent-turn:delegate-call:child-session"
        );
    }

    #[test]
    fn rejects_direct_publication_sessions() {
        let session = SessionInfo {
            id: "root-session".into(),
            auth: SessionAuth::default(),
            turn: turn("root-turn", 0),
            parent: None,
        };
        let error = publication_operation_id(&session).unwrap_err();
        assert!(
            error.to_string().contains("delegated child session"),
            "{error}"
        );
    }

    #[test]
    fn declares_the_deployed_outcome_constants() {
        let schema = serde_json::to_string(&publish_output_schema()).unwrap();
        assert!(
            schema.contains(r#""draft":{"type":"boolean","const":true}"#),
            "{schema}"
        );
        assert!(
            schema.contains(r#""merged":{"type":"boolean","const":false}"#),
            "{schema}"
        );
        assert!(
            schema.contains(r#""deployed":{"type":"boolean","const":false}"#),
            "{schema}"
        );
        let input = serde_json::to_string(&publish_input_schema()).unwrap();
        assert!(
            input.contains("Concise draft pull request title."),
            "{input}"
        );
    }

    #[tokio::test]
    async fn refuses_a_blank_title_or_summary() {
        use crate::config::{ResolvedGitHubCredentials, test_support::allow_all};
        use crate::git::test_support::{FakeSandbox, ok};

        let sandbox = FakeSandbox::new(|_| ok(""));
        let deployed = ResolvedDeployedSelfModificationConfig {
            authorize: allow_all(),
            credentials: ResolvedGitHubCredentials::Pat,
            directory: ".".into(),
            repository: crate::config::GitHubRepository {
                owner: "acme".into(),
                repo: "agent".into(),
            },
            target_branch: "main".into(),
        };
        let error = execute_publish(
            &PublishInput {
                summary: "  ".into(),
                title: "Title".into(),
            },
            &deployed,
            &sandbox,
            "sandbox:test",
            "parent:child",
            "https://api.github.com",
            Arc::new(crate::credentials::test_support::MapEnv::default()),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires a valid title and summary"),
            "{error}"
        );
        assert!(sandbox.commands().is_empty());
    }
}
