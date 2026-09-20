//! Change-set capture and the agent-only editable-path policy (`self-modification/proposal.ts`).
//!
//! The proposal is captured and validated *before* any publication credential is resolved, so a
//! model can never obtain a credential by submitting an invalid proposal.

use std::collections::BTreeSet;

use adam_tools::shell_quote;
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

use crate::SelfModificationError;
use crate::git::{CommandSandbox, git_output, run_git_command};
use crate::git_workspace::PreparedSelfModificationWorkspace;
use crate::identifiers::assert_full_sha;

pub const MAX_PROPOSAL_CHANGED_BYTES: u64 = 1_000_000;
pub const MAX_PROPOSAL_CHANGED_FILES: usize = 100;

/// The registry address of the packaged extension: any authored file that mounts it is protected.
pub const SELF_MODIFICATION_EXTENSION_ADDRESS: &str = "adam/self-modification";

/// Directories whose contents are build output and never part of a proposal. eve's list plus
/// `target`, Cargo's build directory.
const EXCLUDED_DIRECTORIES: [&str; 10] = [
    "target",
    "node_modules",
    "dist",
    "build",
    ".next",
    ".output",
    ".turbo",
    ".vercel",
    "coverage",
    "out",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProposalChangeKind {
    Add,
    Delete,
    Modify,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProposalChange {
    pub bytes: u64,
    pub kind: ProposalChangeKind,
    /// `100644` or `100755`; `None` for a deletion.
    pub mode: Option<String>,
    /// `None` for a deletion.
    pub object_id: Option<String>,
    pub path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelfModificationProposal {
    pub base_sha: String,
    pub base_tree_sha: String,
    pub changed_bytes: u64,
    pub changes: Vec<ProposalChange>,
    pub proposed_tree_sha: String,
}

/// Captures and validates the worktree before any publication credential is resolved.
pub async fn capture_self_modification_proposal(
    sandbox: &dyn CommandSandbox,
    workspace: &PreparedSelfModificationWorkspace,
) -> Result<SelfModificationProposal, SelfModificationError> {
    let repository = shell_quote(&workspace.repository_path);
    assert_full_sha(&workspace.base_sha, "proposal base revision")?;
    run_git_command(sandbox, &format!("git -C {repository} add -A -- .")).await?;
    let proposed_tree_sha =
        git_output(sandbox, &format!("git -C {repository} write-tree"), true).await?;
    let base_tree_sha = git_output(
        sandbox,
        &format!(
            "git -C {repository} rev-parse {}",
            shell_quote(&format!("{}^{{tree}}", workspace.base_sha))
        ),
        true,
    )
    .await?;
    assert_full_sha(&proposed_tree_sha, "proposal tree")?;
    assert_full_sha(&base_tree_sha, "proposal base tree")?;
    let raw = git_output(
        sandbox,
        &format!(
            "git -C {repository} diff-tree -r --no-commit-id --raw -z --no-renames {} {}",
            shell_quote(&workspace.base_sha),
            shell_quote(&proposed_tree_sha)
        ),
        false,
    )
    .await?;
    let records = parse_raw_diff(&raw)?;
    if records.is_empty() {
        return Err(SelfModificationError::new(
            "Self-modification proposal contains no changes.",
        ));
    }
    if records.len() > MAX_PROPOSAL_CHANGED_FILES {
        return Err(SelfModificationError::new(format!(
            "Self-modification proposal changes {} files; limit is {MAX_PROPOSAL_CHANGED_FILES}.",
            records.len()
        )));
    }

    let base_protected_mounts = self_modification_mount_paths(
        sandbox,
        &workspace.directory,
        &workspace.repository_path,
        &workspace.base_sha,
    )
    .await?;
    let proposed_protected_mounts = self_modification_mount_paths(
        sandbox,
        &workspace.directory,
        &workspace.repository_path,
        &proposed_tree_sha,
    )
    .await?;
    let protected_mounts: Vec<String> = base_protected_mounts
        .into_iter()
        .chain(proposed_protected_mounts)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let mut changes: Vec<ProposalChange> = Vec::new();
    let mut changed_bytes: u64 = 0;
    for record in records {
        let deleted = record.status == RawStatus::Delete;
        let mode = if deleted {
            None
        } else {
            Some(proposal_mode(&record.new_mode, &record.path)?)
        };
        let object_id = if deleted {
            None
        } else {
            Some(record.new_object_id.clone())
        };
        assert_allowed_change(
            mode.as_deref(),
            object_id.as_deref(),
            &record.path,
            &workspace.directory,
            &protected_mounts,
        )?;
        let bytes = match object_id.as_deref() {
            None => 0,
            Some(object_id) => blob_size(sandbox, &workspace.repository_path, object_id).await?,
        };
        changed_bytes += bytes;
        if changed_bytes > MAX_PROPOSAL_CHANGED_BYTES {
            return Err(SelfModificationError::new(format!(
                "Self-modification proposal changes more than {MAX_PROPOSAL_CHANGED_BYTES} bytes."
            )));
        }
        changes.push(ProposalChange {
            bytes,
            kind: match record.status {
                RawStatus::Add => ProposalChangeKind::Add,
                RawStatus::Delete => ProposalChangeKind::Delete,
                RawStatus::Modify => ProposalChangeKind::Modify,
            },
            mode,
            object_id,
            path: record.path,
        });
    }
    Ok(SelfModificationProposal {
        base_sha: workspace.base_sha.clone(),
        base_tree_sha,
        changed_bytes,
        changes,
        proposed_tree_sha,
    })
}

/// Reads an already captured blob and verifies its Git object id before upload.
pub async fn read_proposal_blob(
    sandbox: &dyn CommandSandbox,
    change: &ProposalChange,
    workspace: &PreparedSelfModificationWorkspace,
) -> Result<String, SelfModificationError> {
    let Some(object_id) = change.object_id.as_deref() else {
        return Err(SelfModificationError::new(
            "Cannot read a deleted proposal blob.",
        ));
    };
    let base64 = git_output(
        sandbox,
        &format!(
            "git -C {} cat-file blob {} | base64 | tr -d '\\n'",
            shell_quote(&workspace.repository_path),
            shell_quote(object_id)
        ),
        true,
    )
    .await?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(base64.as_bytes())
        .map_err(|error| SelfModificationError::new(error.to_string()))?;
    let mut hasher = Sha1::new();
    hasher.update(format!("blob {}\0", bytes.len()).as_bytes());
    hasher.update(&bytes);
    let digest = hex::encode(hasher.finalize());
    if bytes.len() as u64 != change.bytes || digest != object_id.to_lowercase() {
        return Err(SelfModificationError::new(format!(
            "Self-modification proposal blob changed after validation: {}.",
            serde_json::to_string(&change.path).unwrap_or_else(|_| change.path.clone())
        )));
    }
    Ok(base64)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RawStatus {
    Add,
    Delete,
    Modify,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawChange {
    pub new_mode: String,
    pub new_object_id: String,
    pub path: String,
    pub status: RawStatus,
}

/// Parses `git diff-tree --raw -z` output, rejecting anything malformed or unsafe.
pub fn parse_raw_diff(raw: &str) -> Result<Vec<RawChange>, SelfModificationError> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let malformed = || SelfModificationError::new("Git returned malformed raw diff output.");
    let mut fields: Vec<&str> = raw.split('\0').collect();
    if fields.last() == Some(&"") {
        fields.pop();
    }
    if !fields.len().is_multiple_of(2) {
        return Err(malformed());
    }
    let mut changes = Vec::new();
    for pair in fields.chunks(2) {
        let (metadata, path) = (pair[0], pair[1]);
        let record = parse_raw_metadata(metadata).ok_or_else(malformed)?;
        if !is_safe_path(path) {
            return Err(malformed());
        }
        changes.push(RawChange {
            new_mode: record.0,
            new_object_id: record.1,
            path: path.to_string(),
            status: record.2,
        });
    }
    Ok(changes)
}

/// `:<oldMode> <newMode> <oldSha> <newSha> <status>` with the exact field widths eve's regex pins.
fn parse_raw_metadata(metadata: &str) -> Option<(String, String, RawStatus)> {
    let rest = metadata.strip_prefix(':')?;
    let parts: Vec<&str> = rest.split(' ').collect();
    let [old_mode, new_mode, old_object_id, new_object_id, status] = parts.as_slice() else {
        return None;
    };
    let is_mode = |value: &str| value.len() == 6 && value.chars().all(|c| ('0'..='7').contains(&c));
    let is_sha = |value: &str| {
        value.len() == 40
            && value
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
    };
    if !is_mode(old_mode) || !is_mode(new_mode) || !is_sha(old_object_id) || !is_sha(new_object_id)
    {
        return None;
    }
    let status = match *status {
        "A" => RawStatus::Add,
        "D" => RawStatus::Delete,
        "M" => RawStatus::Modify,
        _ => return None,
    };
    Some((new_mode.to_string(), new_object_id.to_string(), status))
}

/// Rejects a change to a path the agent may never edit.
pub fn assert_allowed_change(
    mode: Option<&str>,
    object_id: Option<&str>,
    path: &str,
    directory: &str,
    protected_mounts: &[String],
) -> Result<(), SelfModificationError> {
    let _ = (mode, object_id);
    let app_root = if directory == "." {
        String::new()
    } else {
        format!("{directory}/")
    };
    let agent_root = format!("{app_root}agent/");
    let parts: Vec<&str> = path.split('/').collect();
    let basename = parts.last().copied().unwrap_or("");
    let protected = !is_safe_path(path)
        || parts.contains(&".git")
        || basename == ".env"
        || basename == ".envrc"
        || basename.starts_with(".env.")
        || parts.iter().any(|part| EXCLUDED_DIRECTORIES.contains(part))
        || path.starts_with(".github/workflows/")
        || path.starts_with(&format!("{agent_root}subagents/self-modification/"))
        || path.starts_with(&format!("{agent_root}extensions/self-modification/"))
        || path == format!("{app_root}agent/extensions/self-modification.rs")
        || protected_mounts
            .iter()
            .any(|mount| path == mount || path.starts_with(&format!("{mount}/")))
        || path == format!("{app_root}agent/extensions/selfmod.rs")
        || path == format!("{app_root}agent/self-modification.config.rs");
    if protected {
        return Err(SelfModificationError::new(format!(
            "Self-modification proposal changes a protected path: {}.",
            serde_json::to_string(path).unwrap_or_else(|_| path.to_string())
        )));
    }
    Ok(())
}

/// Every authored extension mount that references the packaged self-modification extension, in
/// one tree. A non-canonical mount is as privileged as the canonical one and is protected too.
async fn self_modification_mount_paths(
    sandbox: &dyn CommandSandbox,
    directory: &str,
    repository_path: &str,
    tree: &str,
) -> Result<Vec<String>, SelfModificationError> {
    let app_root = if directory == "." {
        String::new()
    } else {
        format!("{directory}/")
    };
    let extensions_root = format!("{app_root}agent/extensions");
    let matches = match git_output(
        sandbox,
        &format!(
            "git -C {} grep -l -z -F -- \"{SELF_MODIFICATION_EXTENSION_ADDRESS}\" {} -- {}",
            shell_quote(repository_path),
            shell_quote(tree),
            shell_quote(&extensions_root)
        ),
        false,
    )
    .await
    {
        Ok(matches) => matches,
        Err(error) if error.to_string().contains("failed with exit 1:") => String::new(),
        Err(error) => return Err(error),
    };
    let mut paths: BTreeSet<String> = BTreeSet::new();
    for entry in matches.split('\0').filter(|entry| !entry.is_empty()) {
        let Some(separator) = entry.find(':') else {
            continue;
        };
        let path = &entry[separator + 1..];
        let Some(relative_path) = path.strip_prefix(&format!("{extensions_root}/")) else {
            continue;
        };
        if let Some(mount) = relative_path.strip_suffix("/extension.rs") {
            paths.insert(format!("{extensions_root}/{mount}"));
        } else if let Some((head, _)) = relative_path.split_once('/') {
            paths.insert(format!("{extensions_root}/{head}"));
        } else {
            paths.insert(path.to_string());
        }
    }
    Ok(paths.into_iter().collect())
}

fn is_safe_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\\')
        && !path.contains('\n')
        && !path.contains('\r')
        && !path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
}

fn proposal_mode(mode: &str, path: &str) -> Result<String, SelfModificationError> {
    if mode == "100644" || mode == "100755" {
        return Ok(mode.to_string());
    }
    Err(SelfModificationError::new(format!(
        "Self-modification proposal uses unsafe Git mode {mode}: {}.",
        serde_json::to_string(path).unwrap_or_else(|_| path.to_string())
    )))
}

async fn blob_size(
    sandbox: &dyn CommandSandbox,
    repository: &str,
    object_id: &str,
) -> Result<u64, SelfModificationError> {
    assert_full_sha(object_id, "proposal blob")?;
    let size = git_output(
        sandbox,
        &format!(
            "git -C {} cat-file -s {}",
            shell_quote(repository),
            shell_quote(object_id)
        ),
        true,
    )
    .await?;
    size.parse::<u64>()
        .map_err(|_| SelfModificationError::new("Git returned an invalid blob size."))
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::config::GitHubRepository;

    pub const BASE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    pub const BASE_TREE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    pub const PROPOSED_TREE: &str = "cccccccccccccccccccccccccccccccccccccccc";
    pub const BLOB: &str = "c1b0730e0133447badcfd47fd144e254807b06e1";

    pub fn workspace() -> PreparedSelfModificationWorkspace {
        PreparedSelfModificationWorkspace {
            base_sha: BASE.to_string(),
            directory: ".".to_string(),
            repository: GitHubRepository {
                owner: "acme".into(),
                repo: "agent".into(),
            },
            repository_path: "/workspace/repository".to_string(),
            target_branch: "main".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use crate::git::test_support::{FakeSandbox, ok};
    use adam_definitions::sandbox::SandboxCommandResult;

    #[test]
    fn parses_only_complete_safe_raw_git_diff_records() {
        let raw = format!(
            ":100644 100644 {BASE} bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb M\0agent/instructions.md\0"
        );
        assert_eq!(
            parse_raw_diff(&raw).unwrap(),
            vec![RawChange {
                new_mode: "100644".into(),
                new_object_id: "b".repeat(40),
                path: "agent/instructions.md".into(),
                status: RawStatus::Modify,
            }]
        );
        let unsafe_raw = format!(":100644 100644 {BASE} {} M\0../.env\0", "b".repeat(40));
        let error = parse_raw_diff(&unsafe_raw).unwrap_err();
        assert!(error.to_string().contains("malformed"), "{error}");
    }

    #[test]
    fn allows_repository_changes_but_protects_publication_controls_and_privileged_paths() {
        assert!(assert_allowed_change(Some("100644"), Some(BLOB), "Cargo.toml", ".", &[]).is_ok());
        for path in [
            ".github/workflows/deploy.yml",
            ".env.production",
            ".envrc",
            ".turbo/cache/state.json",
            "target/debug/agent",
            "node_modules/adam/index.js",
            "agent/subagents/self-modification/agent.rs",
            "agent/extensions/self-modification/extension.rs",
            "agent/extensions/self-modification.rs",
            "agent/extensions/selfmod.rs",
        ] {
            let error =
                assert_allowed_change(Some("100644"), Some(BLOB), path, ".", &[]).unwrap_err();
            assert!(
                error.to_string().contains("protected path"),
                "{path}: {error}"
            );
        }
        let error = assert_allowed_change(
            Some("100644"),
            Some(BLOB),
            "agent/extensions/editor/policy.rs",
            ".",
            &["agent/extensions/editor".to_string()],
        )
        .unwrap_err();
        assert!(error.to_string().contains("protected path"), "{error}");
    }

    /// The base tree mounts self-modification at `path`; the proposal touches it.
    async fn capture_with_base_self_modification_mount(
        path: &str,
        status: RawStatus,
    ) -> Result<SelfModificationProposal, SelfModificationError> {
        let new_mode = if status == RawStatus::Delete {
            "000000"
        } else {
            "100644"
        };
        let new_object_id = if status == RawStatus::Delete {
            "0".repeat(40)
        } else {
            BLOB.to_string()
        };
        let status_letter = match status {
            RawStatus::Add => "A",
            RawStatus::Delete => "D",
            RawStatus::Modify => "M",
        };
        let path = path.to_string();
        let sandbox = FakeSandbox::new(move |command| {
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
                    ":100644 {new_mode} {BASE} {new_object_id} {status_letter}\0{path}\0"
                ));
            }
            if command.contains(" grep -l ") {
                if command.contains(&format!("'{BASE}'")) {
                    return ok(&format!("{BASE}:{path}\0"));
                }
                if command.contains(&format!("'{PROPOSED_TREE}'")) {
                    return SandboxCommandResult {
                        exit_code: 1,
                        stdout: String::new(),
                        stderr: String::new(),
                    };
                }
            }
            panic!("Unexpected Git command: {command}");
        });
        capture_self_modification_proposal(&sandbox, &workspace()).await
    }

    #[tokio::test]
    async fn protects_a_non_canonical_self_modification_mount_from_deletion_or_replacement() {
        for (path, status) in [
            ("agent/extensions/editor.rs", RawStatus::Delete),
            ("agent/extensions/editor/extension.rs", RawStatus::Delete),
            ("agent/extensions/editor.rs", RawStatus::Modify),
            ("agent/extensions/editor/extension.rs", RawStatus::Modify),
        ] {
            let error = capture_with_base_self_modification_mount(path, status)
                .await
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("Self-modification proposal changes a protected path: \"{path}\".")
            );
        }
    }

    #[tokio::test]
    async fn captures_a_plain_change_set() {
        let sandbox = FakeSandbox::new(|command| {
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
            panic!("Unexpected Git command: {command}");
        });
        let proposal = capture_self_modification_proposal(&sandbox, &workspace())
            .await
            .unwrap();
        assert_eq!(proposal.base_sha, BASE);
        assert_eq!(proposal.base_tree_sha, BASE_TREE);
        assert_eq!(proposal.proposed_tree_sha, PROPOSED_TREE);
        assert_eq!(proposal.changed_bytes, 1);
        assert_eq!(proposal.changes.len(), 1);
        assert_eq!(proposal.changes[0].kind, ProposalChangeKind::Modify);
        assert_eq!(proposal.changes[0].path, "agent/instructions.md");
    }

    #[tokio::test]
    async fn rejects_an_empty_change_set() {
        let sandbox = FakeSandbox::new(|command| {
            if command.contains("write-tree") {
                return ok(PROPOSED_TREE);
            }
            if command.contains("^{tree}") {
                return ok(BASE_TREE);
            }
            ok("")
        });
        let error = capture_self_modification_proposal(&sandbox, &workspace())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("contains no changes"), "{error}");
    }

    #[tokio::test]
    async fn verifies_a_blob_against_its_recorded_object_id() {
        // `x` is the one-byte blob whose object id is BLOB.
        let sandbox = FakeSandbox::new(|command| {
            assert!(command.contains("cat-file blob"), "{command}");
            ok("eA==")
        });
        let change = ProposalChange {
            bytes: 1,
            kind: ProposalChangeKind::Modify,
            mode: Some("100644".into()),
            object_id: Some(BLOB.into()),
            path: "agent/instructions.md".into(),
        };
        assert_eq!(
            read_proposal_blob(&sandbox, &change, &workspace())
                .await
                .unwrap(),
            "eA=="
        );

        let tampered = ProposalChange { bytes: 2, ..change };
        let error = read_proposal_blob(&sandbox, &tampered, &workspace())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("changed after validation"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn cannot_read_a_deleted_blob() {
        let sandbox = FakeSandbox::new(|_| ok(""));
        let change = ProposalChange {
            bytes: 0,
            kind: ProposalChangeKind::Delete,
            mode: None,
            object_id: None,
            path: "agent/old.rs".into(),
        };
        let error = read_proposal_blob(&sandbox, &change, &workspace())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "Cannot read a deleted proposal blob.");
    }
}
