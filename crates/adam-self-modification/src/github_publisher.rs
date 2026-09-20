//! The replay-safe GitHub draft pull request publisher (`self-modification/github-publisher.ts`).
//!
//! eve drives the Git Data API with bare `fetch`. adam drives it with `octocrab`, using its
//! unprocessed `_get`/`_post` so the status handling stays identical to eve's (`404` is "absent"
//! on the ref read, every other non-2xx is `GitHub <METHOD> <path> failed with HTTP <status>.`).
//! `octocrab`'s base-uri middleware is what lets the tests point the whole client at a wiremock
//! server.

use std::sync::Arc;
use std::time::Duration;

use adam_protocol::JsonValue;
use octocrab::Octocrab;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::SelfModificationError;
use crate::config::{
    GitHubCredentialCapability, GitHubCredentialProvider, GitHubCredentialRequest, GitHubRepository,
};
use crate::git::CommandSandbox;
use crate::git_workspace::PreparedSelfModificationWorkspace;
use crate::identifiers::{
    DEFAULT_GIT_REF_LABEL, assert_full_sha, assert_git_ref, assert_operation_id,
};
use crate::proposal::{
    ProposalChange, SelfModificationProposal, capture_self_modification_proposal,
    read_proposal_blob,
};

pub const GITHUB_API: &str = "https://api.github.com";
const TIMEOUT: Duration = Duration::from_secs(30);
const DELETED_ENTRY_MODE: &str = "100644";
/// eve's `eve-self-modification/<base>/<operation>` branch namespace.
pub const BRANCH_NAMESPACE: &str = "adam-self-modification";

/// The receipt a successful publication returns. `draft`/`merged`/`deployed` are constants: a
/// published proposal is never more than a draft.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishedSelfModificationProposal {
    pub changed_paths: Vec<String>,
    pub commit_sha: String,
    pub pull_request_url: String,
    pub repository: String,
    pub target_branch: String,
    pub branch: String,
    pub draft: bool,
    pub merged: bool,
    pub deployed: bool,
}

pub struct GitHubDraftPublisherInput<'a> {
    pub credential_provider: Arc<dyn GitHubCredentialProvider>,
    pub description: &'a str,
    /// Base URL of the GitHub API; [`GITHUB_API`] in production, a wiremock server in tests.
    pub api_base_url: &'a str,
    /// Derived by the trusted parent/session lineage, never from model tool input.
    pub operation_id: &'a str,
    pub sandbox: &'a dyn CommandSandbox,
    pub title: &'a str,
    pub workspace: &'a PreparedSelfModificationWorkspace,
}

/// Captures agent-only edits, then publishes one replay-safe draft pull request.
pub async fn publish_github_draft_pull_request(
    input: GitHubDraftPublisherInput<'_>,
) -> Result<PublishedSelfModificationProposal, SelfModificationError> {
    assert_operation_id(input.operation_id)?;
    validate_text(input.title, "title", 256, false)?;
    validate_text(input.description, "description", 65_536, true)?;
    let proposal = capture_self_modification_proposal(input.sandbox, input.workspace).await?;
    let branch = self_modification_branch_name(&input.workspace.base_sha, input.operation_id)?;
    // Deliberately after capture: a model can never obtain a publication credential by
    // submitting an invalid proposal.
    let token = input
        .credential_provider
        .resolve(GitHubCredentialRequest {
            capability: GitHubCredentialCapability::Publish,
            repository: input.workspace.repository.clone(),
        })
        .await?;
    if token.trim().is_empty() {
        return Err(SelfModificationError::new(
            "Self-modification publication credential is empty.",
        ));
    }
    let github = GitHubClient::new(token.trim(), input.api_base_url)?;
    let repository = &input.workspace.repository;
    assert_target_at_base(
        &github,
        repository,
        &input.workspace.target_branch,
        &proposal.base_sha,
    )
    .await?;
    if let Some(existing) = github.git_ref(repository, &branch).await? {
        return reconcile(&github, &input, &proposal, &branch, &existing).await;
    }

    let commit_sha = upload(&github, &input, &proposal).await?;
    if let Err(error) = github.create_ref(repository, &branch, &commit_sha).await {
        let Some(raced) = github.git_ref(repository, &branch).await? else {
            return Err(error);
        };
        return reconcile(&github, &input, &proposal, &branch, &raced).await;
    }
    assert_target_at_base(
        &github,
        repository,
        &input.workspace.target_branch,
        &proposal.base_sha,
    )
    .await?;
    let pull_request = github
        .create_pull_request(
            repository,
            &branch,
            &input.workspace.target_branch,
            input.title.trim(),
            &body(input.description, &proposal),
        )
        .await?;
    receipt(
        input.workspace,
        &proposal,
        &branch,
        &commit_sha,
        &pull_request,
    )
}

/// The branch one operation owns: stable for a replay, unguessable from the model's side.
pub fn self_modification_branch_name(
    base_sha: &str,
    operation_id: &str,
) -> Result<String, SelfModificationError> {
    assert_full_sha(base_sha, "proposal base revision")?;
    assert_operation_id(operation_id)?;
    Ok(format!(
        "{BRANCH_NAMESPACE}/{}/{}",
        &base_sha[..12],
        operation_digest(operation_id)
    ))
}

fn operation_digest(operation_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(operation_id.as_bytes());
    hex::encode(hasher.finalize())[..24].to_string()
}

async fn reconcile(
    github: &GitHubClient,
    input: &GitHubDraftPublisherInput<'_>,
    proposal: &SelfModificationProposal,
    branch: &str,
    commit_sha: &str,
) -> Result<PublishedSelfModificationProposal, SelfModificationError> {
    let repository = &input.workspace.repository;
    let commit = github.commit(repository, commit_sha).await?;
    if commit.parent != proposal.base_sha {
        return Err(SelfModificationError::new(
            "Self-modification operation conflict: existing branch has a different base.",
        ));
    }
    if commit.tree != proposal.proposed_tree_sha {
        return Err(SelfModificationError::new(
            "Self-modification operation conflict: existing branch has different edits.",
        ));
    }
    let Some(pull_request) = github
        .pull_request(repository, branch, &input.workspace.target_branch)
        .await?
    else {
        assert_target_at_base(
            github,
            repository,
            &input.workspace.target_branch,
            &proposal.base_sha,
        )
        .await?;
        let created = github
            .create_pull_request(
                repository,
                branch,
                &input.workspace.target_branch,
                input.title.trim(),
                &body(input.description, proposal),
            )
            .await?;
        return receipt(input.workspace, proposal, branch, commit_sha, &created);
    };
    if !pull_request.draft {
        return Err(SelfModificationError::new(
            "Self-modification operation conflict: its pull request is no longer a draft.",
        ));
    }
    receipt(input.workspace, proposal, branch, commit_sha, &pull_request)
}

async fn upload(
    github: &GitHubClient,
    input: &GitHubDraftPublisherInput<'_>,
    proposal: &SelfModificationProposal,
) -> Result<String, SelfModificationError> {
    let repository = &input.workspace.repository;
    let mut entries: Vec<JsonValue> = Vec::with_capacity(proposal.changes.len());
    for change in &proposal.changes {
        entries.push(tree_entry(github, input, change).await?);
    }
    let tree = github
        .tree(repository, &proposal.base_tree_sha, entries)
        .await?;
    if tree != proposal.proposed_tree_sha {
        return Err(SelfModificationError::new(
            "GitHub did not reassemble the validated proposal tree.",
        ));
    }
    github
        .commit_create(
            repository,
            &proposal.base_sha,
            &tree,
            &format!(
                "adam self-modification proposal\n\nOperation: {}",
                operation_digest(input.operation_id)
            ),
        )
        .await
}

async fn tree_entry(
    github: &GitHubClient,
    input: &GitHubDraftPublisherInput<'_>,
    change: &ProposalChange,
) -> Result<JsonValue, SelfModificationError> {
    let Some(mode) = change.mode.as_deref() else {
        return Ok(json!({
            "mode": DELETED_ENTRY_MODE,
            "path": change.path,
            "sha": JsonValue::Null,
            "type": "blob",
        }));
    };
    let content = read_proposal_blob(input.sandbox, change, input.workspace).await?;
    let sha = github.blob(&input.workspace.repository, &content).await?;
    Ok(json!({ "mode": mode, "path": change.path, "sha": sha, "type": "blob" }))
}

async fn assert_target_at_base(
    github: &GitHubClient,
    repository: &GitHubRepository,
    target: &str,
    base: &str,
) -> Result<(), SelfModificationError> {
    assert_git_ref(target, DEFAULT_GIT_REF_LABEL)?;
    let Some(reference) = github.git_ref(repository, target).await? else {
        return Err(SelfModificationError::new(format!(
            "Self-modification target branch {} does not exist.",
            serde_json::to_string(target).unwrap_or_else(|_| target.to_string())
        )));
    };
    if reference != base.to_lowercase() {
        return Err(SelfModificationError::new(
            "Self-modification target branch changed while the proposal was being prepared.",
        ));
    }
    Ok(())
}

fn receipt(
    workspace: &PreparedSelfModificationWorkspace,
    proposal: &SelfModificationProposal,
    branch: &str,
    commit_sha: &str,
    pull_request: &PullRequest,
) -> Result<PublishedSelfModificationProposal, SelfModificationError> {
    if !pull_request.draft {
        return Err(SelfModificationError::new(
            "GitHub did not create a draft self-modification pull request.",
        ));
    }
    Ok(PublishedSelfModificationProposal {
        branch: branch.to_string(),
        changed_paths: proposal
            .changes
            .iter()
            .map(|change| change.path.clone())
            .collect(),
        commit_sha: commit_sha.to_string(),
        deployed: false,
        draft: true,
        merged: false,
        pull_request_url: pull_request.url.clone(),
        repository: format!(
            "github.com/{}/{}",
            workspace.repository.owner, workspace.repository.repo
        ),
        target_branch: workspace.target_branch.clone(),
    })
}

fn body(description: &str, proposal: &SelfModificationProposal) -> String {
    let changed = proposal
        .changes
        .iter()
        .map(|change| format!("- `{}`", change.path))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "{description}\n\n---\n\nThis is a draft proposal. Merge and deployment have not occurred.\n\n## Changed files\n{changed}"
    )
}

fn validate_text(
    value: &str,
    name: &str,
    maximum: usize,
    multiline: bool,
) -> Result<(), SelfModificationError> {
    let has_control = value
        .chars()
        .any(|c| (c as u32) <= 0x1f || (c as u32) == 0x7f);
    if value.trim().is_empty() || value.chars().count() > maximum || (!multiline && has_control) {
        return Err(SelfModificationError::new(format!(
            "Self-modification pull request {name} is invalid."
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PullRequest {
    draft: bool,
    url: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Commit {
    parent: String,
    tree: String,
}

/// The narrow Git Data API client the publisher needs, over `octocrab`.
struct GitHubClient {
    octocrab: Octocrab,
}

impl GitHubClient {
    fn new(token: &str, base_url: &str) -> Result<Self, SelfModificationError> {
        let octocrab = Octocrab::builder()
            .base_uri(base_url.trim_end_matches('/'))
            .map_err(github_error)?
            .personal_token(token.to_string())
            .add_header(
                http::header::USER_AGENT,
                "adam-self-modification".to_string(),
            )
            .add_header(
                http::header::HeaderName::from_static("x-github-api-version"),
                "2022-11-28".to_string(),
            )
            .add_header(
                http::header::ACCEPT,
                "application/vnd.github+json".to_string(),
            )
            .set_connect_timeout(Some(TIMEOUT))
            .set_read_timeout(Some(TIMEOUT))
            .build()
            .map_err(github_error)?;
        Ok(Self { octocrab })
    }

    async fn request(
        &self,
        repository: &GitHubRepository,
        method: &str,
        path: &str,
        body: Option<JsonValue>,
        missing: bool,
    ) -> Result<Option<JsonValue>, SelfModificationError> {
        let route = format!(
            "/repos/{}/{}{path}",
            urlencode(&repository.owner),
            urlencode(&repository.repo)
        );
        let response = match method {
            "GET" => self.octocrab._get(route.clone()).await,
            "POST" => self.octocrab._post(route.clone(), body.as_ref()).await,
            other => {
                return Err(SelfModificationError::new(format!(
                    "Unsupported GitHub method {other}."
                )));
            }
        }
        .map_err(github_error)?;
        let status = response.status();
        if missing && status.as_u16() == 404 {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(SelfModificationError::new(format!(
                "GitHub {method} {path} failed with HTTP {}.",
                status.as_u16()
            )));
        }
        let text = self
            .octocrab
            .body_to_string(response)
            .await
            .map_err(github_error)?;
        serde_json::from_str::<JsonValue>(&text)
            .map(Some)
            .map_err(|_| SelfModificationError::new("GitHub returned an invalid response."))
    }

    async fn git_ref(
        &self,
        repository: &GitHubRepository,
        branch: &str,
    ) -> Result<Option<String>, SelfModificationError> {
        let encoded = branch
            .split('/')
            .map(urlencode)
            .collect::<Vec<_>>()
            .join("/");
        let value = self
            .request(
                repository,
                "GET",
                &format!("/git/ref/heads/{encoded}"),
                None,
                true,
            )
            .await?;
        let Some(value) = value else {
            return Ok(None);
        };
        let Some(object) = value.as_object().and_then(|record| record.get("object")) else {
            return Ok(None);
        };
        let Some(sha) = object.get("sha").and_then(JsonValue::as_str) else {
            return Err(SelfModificationError::new(
                "GitHub returned an invalid ref.",
            ));
        };
        assert_full_sha(sha, "GitHub ref")?;
        Ok(Some(sha.to_lowercase()))
    }

    async fn commit(
        &self,
        repository: &GitHubRepository,
        sha: &str,
    ) -> Result<Commit, SelfModificationError> {
        let invalid = || SelfModificationError::new("GitHub returned an invalid commit.");
        let value = self
            .request(
                repository,
                "GET",
                &format!("/git/commits/{sha}"),
                None,
                false,
            )
            .await?
            .ok_or_else(invalid)?;
        let parents = value.get("parents").and_then(JsonValue::as_array);
        let tree = value
            .get("tree")
            .and_then(|tree| tree.get("sha"))
            .and_then(JsonValue::as_str);
        let (Some(parents), Some(tree)) = (parents, tree) else {
            return Err(invalid());
        };
        if parents.len() != 1 {
            return Err(invalid());
        }
        let parent = parents[0]
            .get("sha")
            .and_then(JsonValue::as_str)
            .ok_or_else(invalid)?;
        assert_full_sha(parent, "GitHub parent")?;
        assert_full_sha(tree, "GitHub tree")?;
        Ok(Commit {
            parent: parent.to_lowercase(),
            tree: tree.to_lowercase(),
        })
    }

    async fn blob(
        &self,
        repository: &GitHubRepository,
        content: &str,
    ) -> Result<String, SelfModificationError> {
        let value = self
            .request(
                repository,
                "POST",
                "/git/blobs",
                Some(json!({ "content": content, "encoding": "base64" })),
                false,
            )
            .await?;
        sha(value)
    }

    async fn tree(
        &self,
        repository: &GitHubRepository,
        base: &str,
        tree: Vec<JsonValue>,
    ) -> Result<String, SelfModificationError> {
        let value = self
            .request(
                repository,
                "POST",
                "/git/trees",
                Some(json!({ "base_tree": base, "tree": tree })),
                false,
            )
            .await?;
        sha(value)
    }

    async fn commit_create(
        &self,
        repository: &GitHubRepository,
        parent: &str,
        tree: &str,
        message: &str,
    ) -> Result<String, SelfModificationError> {
        let value = self
            .request(
                repository,
                "POST",
                "/git/commits",
                Some(json!({ "message": message, "parents": [parent], "tree": tree })),
                false,
            )
            .await?;
        sha(value)
    }

    async fn create_ref(
        &self,
        repository: &GitHubRepository,
        branch: &str,
        sha: &str,
    ) -> Result<(), SelfModificationError> {
        self.request(
            repository,
            "POST",
            "/git/refs",
            Some(json!({ "ref": format!("refs/heads/{branch}"), "sha": sha })),
            false,
        )
        .await?;
        Ok(())
    }

    /// Does not filter by base: an operation-owned pull request retargeted elsewhere is a
    /// conflict, not permission to create a second pull request from this branch.
    async fn pull_request(
        &self,
        repository: &GitHubRepository,
        branch: &str,
        base: &str,
    ) -> Result<Option<PullRequest>, SelfModificationError> {
        let query = format!(
            "head={}&state=all",
            urlencode(&format!("{}:{branch}", repository.owner))
        );
        let value = self
            .request(repository, "GET", &format!("/pulls?{query}"), None, false)
            .await?;
        let Some(JsonValue::Array(values)) = value else {
            return Err(SelfModificationError::new(
                "GitHub returned an invalid pull request list.",
            ));
        };
        match values.first() {
            None => Ok(None),
            Some(value) => Ok(Some(parse_pull_request(value, repository, branch, base)?)),
        }
    }

    async fn create_pull_request(
        &self,
        repository: &GitHubRepository,
        branch: &str,
        base: &str,
        title: &str,
        body: &str,
    ) -> Result<PullRequest, SelfModificationError> {
        let value = self
            .request(
                repository,
                "POST",
                "/pulls",
                Some(
                    json!({ "base": base, "body": body, "draft": true, "head": branch, "title": title }),
                ),
                false,
            )
            .await?
            .ok_or_else(|| SelfModificationError::new("GitHub returned an invalid response."))?;
        parse_pull_request(&value, repository, branch, base)
    }
}

fn sha(value: Option<JsonValue>) -> Result<String, SelfModificationError> {
    let invalid = || SelfModificationError::new("GitHub returned an invalid Git object.");
    let sha = value
        .as_ref()
        .and_then(|value| value.get("sha"))
        .and_then(JsonValue::as_str)
        .ok_or_else(invalid)?;
    assert_full_sha(sha, "GitHub object")?;
    Ok(sha.to_lowercase())
}

fn parse_pull_request(
    value: &JsonValue,
    repository: &GitHubRepository,
    branch: &str,
    base: &str,
) -> Result<PullRequest, SelfModificationError> {
    let invalid = || SelfModificationError::new("GitHub returned an invalid pull request.");
    let record = value.as_object().ok_or_else(invalid)?;
    let draft = record.get("draft").and_then(JsonValue::as_bool);
    let state = record.get("state").and_then(JsonValue::as_str);
    let url = record.get("html_url").and_then(JsonValue::as_str);
    let head = record
        .get("head")
        .and_then(|head| head.get("ref"))
        .and_then(JsonValue::as_str);
    let pull_base = record
        .get("base")
        .and_then(|value| value.get("ref"))
        .and_then(JsonValue::as_str);
    let (Some(draft), Some("open"), Some(url), Some(head), Some(pull_base)) =
        (draft, state, url, head, pull_base)
    else {
        return Err(invalid());
    };
    if head != branch
        || pull_base != base
        || !url.starts_with(&format!(
            "https://github.com/{}/{}/pull/",
            repository.owner, repository.repo
        ))
    {
        return Err(invalid());
    }
    Ok(PullRequest {
        draft,
        url: url.to_string(),
    })
}

fn github_error(error: impl std::fmt::Display) -> SelfModificationError {
    SelfModificationError::new(error.to_string())
}

/// `encodeURIComponent` for one path segment.
fn urlencode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => encoded.push(byte as char),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_support::StaticProvider;
    use crate::git::test_support::{FakeSandbox, ok};
    use crate::proposal::test_support::{BASE, BASE_TREE, BLOB, PROPOSED_TREE, workspace};
    use adam_definitions::sandbox::SandboxCommandResult;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    const COMMIT: &str = "dddddddddddddddddddddddddddddddddddddddd";
    const MOVED: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";

    /// The worktree every publisher test captures from.
    fn sandbox() -> FakeSandbox {
        FakeSandbox::new(|command| {
            if command.contains(" add -A") {
                return ok("");
            }
            if command.contains("write-tree") {
                return ok(PROPOSED_TREE);
            }
            if command.contains("^{tree}") {
                return ok(BASE_TREE);
            }
            if command.contains("diff-tree") {
                return ok(&format!(
                    ":100644 100644 {BASE} {BLOB} M\0agent/instructions.md\0"
                ));
            }
            if command.contains(" grep -l ") {
                return SandboxCommandResult {
                    exit_code: 1,
                    stdout: String::new(),
                    stderr: String::new(),
                };
            }
            if command.contains("cat-file -s") {
                return ok("1");
            }
            if command.contains("cat-file blob") {
                return ok("eA==");
            }
            panic!("Unexpected Git command: {command}");
        })
    }

    async fn publish(
        server: &MockServer,
        sandbox: &FakeSandbox,
    ) -> Result<PublishedSelfModificationProposal, SelfModificationError> {
        let workspace = workspace();
        publish_github_draft_pull_request(GitHubDraftPublisherInput {
            credential_provider: Arc::new(StaticProvider("token".into())),
            description: "Change the instructions.",
            api_base_url: &server.uri(),
            operation_id: "parent:child",
            sandbox,
            title: "Update instructions",
            workspace: &workspace,
        })
        .await
    }

    fn json_response(value: JsonValue) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(value)
    }

    async fn mock_target_ref(server: &MockServer, sha: &str) {
        Mock::given(method("GET"))
            .and(path("/repos/acme/agent/git/ref/heads/main"))
            .respond_with(json_response(json!({ "object": { "sha": sha } })))
            .mount(server)
            .await;
    }

    async fn mock_missing_operation_ref(server: &MockServer) {
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex(
                r"^/repos/acme/agent/git/ref/heads/adam-self-modification/.*$",
            ))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({})))
            .mount(server)
            .await;
    }

    async fn mock_object_writes(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/repos/acme/agent/git/blobs"))
            .respond_with(json_response(json!({ "sha": BLOB })))
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/repos/acme/agent/git/trees"))
            .respond_with(json_response(json!({ "sha": PROPOSED_TREE })))
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/repos/acme/agent/git/commits"))
            .respond_with(json_response(json!({ "sha": COMMIT })))
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/repos/acme/agent/git/refs"))
            .respond_with(json_response(json!({})))
            .mount(server)
            .await;
    }

    async fn mock_create_pull_request(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/repos/acme/agent/pulls"))
            .respond_with(|request: &Request| {
                let body: JsonValue = request.body_json().unwrap();
                json_response(json!({
                    "base": { "ref": body["base"] },
                    "draft": true,
                    "head": { "ref": body["head"] },
                    "html_url": "https://github.com/acme/agent/pull/1",
                    "state": "open",
                }))
            })
            .mount(server)
            .await;
    }

    #[test]
    fn derives_a_stable_namespaced_branch_from_trusted_base_and_operation_identifiers() {
        let branch =
            self_modification_branch_name(&"a".repeat(40), "parent-session:child-session").unwrap();
        assert!(
            branch.starts_with("adam-self-modification/aaaaaaaaaaaa/"),
            "{branch}"
        );
        let digest = branch.rsplit('/').next().unwrap();
        assert_eq!(digest.len(), 24);
        assert!(digest.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(
            branch,
            self_modification_branch_name(&"a".repeat(40), "parent-session:child-session").unwrap()
        );
        let error = self_modification_branch_name(&"a".repeat(40), "").unwrap_err();
        assert!(error.to_string().contains("operation id"), "{error}");
    }

    #[tokio::test]
    async fn reports_every_changed_path_without_registry_provenance() {
        let server = MockServer::start().await;
        mock_target_ref(&server, BASE).await;
        mock_missing_operation_ref(&server).await;
        mock_object_writes(&server).await;
        mock_create_pull_request(&server).await;

        let sandbox = sandbox();
        let result = publish(&server, &sandbox).await.unwrap();
        assert_eq!(result.changed_paths, vec!["agent/instructions.md"]);
        assert!(result.draft);
        assert!(!result.merged);
        assert!(!result.deployed);
        assert_eq!(result.commit_sha, COMMIT);
        assert_eq!(result.repository, "github.com/acme/agent");
        assert_eq!(
            result.pull_request_url,
            "https://github.com/acme/agent/pull/1"
        );

        let bodies: Vec<String> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|request| String::from_utf8_lossy(&request.body).to_string())
            .collect();
        assert!(
            !bodies.join("\n").contains("Registry items"),
            "the pull request body must not carry registry provenance"
        );
    }

    #[tokio::test]
    async fn does_not_report_a_closed_draft_as_a_published_proposal_on_retry() {
        let server = MockServer::start().await;
        mock_target_ref(&server, BASE).await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex(
                r"^/repos/acme/agent/git/ref/heads/adam-self-modification/.*$",
            ))
            .respond_with(json_response(json!({ "object": { "sha": COMMIT } })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/repos/acme/agent/git/commits/{COMMIT}")))
            .respond_with(json_response(
                json!({ "parents": [{ "sha": BASE }], "tree": { "sha": PROPOSED_TREE } }),
            ))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/acme/agent/pulls"))
            .respond_with(|request: &Request| {
                let head = request
                    .url
                    .query_pairs()
                    .find(|(key, _)| key == "head")
                    .map(|(_, value)| value.to_string())
                    .unwrap();
                json_response(json!([{
                    "base": { "ref": "main" },
                    "draft": true,
                    "head": { "ref": head.split(':').nth(1).unwrap() },
                    "html_url": "https://github.com/acme/agent/pull/1",
                    "state": "closed",
                }]))
            })
            .mount(&server)
            .await;

        let sandbox = sandbox();
        let error = publish(&server, &sandbox).await.unwrap_err();
        assert!(
            error.to_string().contains("invalid pull request"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rechecks_the_target_branch_before_creating_the_pull_request() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/repos/acme/agent/git/ref/heads/main"))
            .respond_with(json_response(json!({ "object": { "sha": BASE } })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/acme/agent/git/ref/heads/main"))
            .respond_with(json_response(json!({ "object": { "sha": MOVED } })))
            .mount(&server)
            .await;
        mock_missing_operation_ref(&server).await;
        mock_object_writes(&server).await;

        let sandbox = sandbox();
        let error = publish(&server, &sandbox).await.unwrap_err();
        assert!(
            error.to_string().contains("target branch changed"),
            "{error}"
        );

        let requests = server.received_requests().await.unwrap();
        let target_reads = requests
            .iter()
            .filter(|request| request.url.path().ends_with("/git/ref/heads/main"))
            .count();
        assert_eq!(target_reads, 2);
        assert!(
            !requests
                .iter()
                .any(|request| request.url.path() == "/repos/acme/agent/pulls"),
            "no pull request may be created after the target moved"
        );
    }

    #[tokio::test]
    async fn rechecks_the_target_branch_before_recovering_a_missing_pull_request() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/repos/acme/agent/git/ref/heads/main"))
            .respond_with(json_response(json!({ "object": { "sha": BASE } })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/acme/agent/git/ref/heads/main"))
            .respond_with(json_response(json!({ "object": { "sha": MOVED } })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex(
                r"^/repos/acme/agent/git/ref/heads/adam-self-modification/.*$",
            ))
            .respond_with(json_response(json!({ "object": { "sha": COMMIT } })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/repos/acme/agent/git/commits/{COMMIT}")))
            .respond_with(json_response(
                json!({ "parents": [{ "sha": BASE }], "tree": { "sha": PROPOSED_TREE } }),
            ))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/repos/acme/agent/pulls"))
            .and(query_param("state", "all"))
            .respond_with(json_response(json!([])))
            .mount(&server)
            .await;

        let sandbox = sandbox();
        let error = publish(&server, &sandbox).await.unwrap_err();
        assert!(
            error.to_string().contains("target branch changed"),
            "{error}"
        );

        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.url.path().ends_with("/git/ref/heads/main"))
                .count(),
            2
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.url.path() == "/repos/acme/agent/pulls")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn rejects_an_invalid_title_or_description_before_touching_the_worktree() {
        let server = MockServer::start().await;
        let sandbox = FakeSandbox::new(|command| panic!("no git command expected: {command}"));
        let workspace = workspace();
        for (title, description) in [
            ("   ", "summary"),
            ("title\u{7}", "summary"),
            ("title", " "),
        ] {
            let error = publish_github_draft_pull_request(GitHubDraftPublisherInput {
                credential_provider: Arc::new(StaticProvider("token".into())),
                description,
                api_base_url: &server.uri(),
                operation_id: "parent:child",
                sandbox: &sandbox,
                title,
                workspace: &workspace,
            })
            .await
            .unwrap_err();
            assert!(error.to_string().contains("is invalid"), "{error}");
        }
    }
}
