//! Fresh private Git metadata and exact tree blobs, before any shared-file mutation.
use std::collections::BTreeMap;

use adam_definitions::sandbox::{SandboxRunOptions, SandboxSession};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{BoxError, credentials, github_remote_url, is_full_git_sha};

const PREPARE: &str = include_str!("checkout_private.py");
const APPLY: &str = include_str!("checkout_apply.py");
const PRIVATE_FAILURE: &str = "Private GitHub staging could not be verified.";
const MAX_MANIFEST: usize = 2 * 1024 * 1024;

/// This object is created by native code for one exact isolated worker. Its serialized target
/// manifest describes fetched bytes; it never confers authority over a prior shared checkout.
pub(super) struct PrivateCheckout {
    pub root: String,
    git_exec_path: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct TreeManifest {
    pub sha: String,
    pub files: Vec<TreeFile>,
    pub bytes: u64,
    pub metadata_bytes: u64,
    pub metadata_digest: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TreeFile {
    pub path: String,
    pub mode: String,
    pub oid: String,
    pub size: u64,
}

pub(super) enum FetchTarget {
    Head,
    Base,
}

pub(super) struct FetchInput<'a> {
    pub owner: &'a str,
    pub repo: &'a str,
    pub target: &'a str,
    pub depth: Option<u32>,
    pub destination: FetchTarget,
    pub abort: &'a adam_definitions::context::CancelToken,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Prepared {
    git_exec_path: String,
}

impl PrivateCheckout {
    /// Allocate the exact cleanup path before the first private filesystem effect.
    pub fn directory(control_path: &str) -> Result<String, BoxError> {
        if !control_path.starts_with('/')
            || control_path == "/workspace"
            || control_path.starts_with("/workspace/")
            || control_path
                .split('/')
                .any(|part| part == "." || part == "..")
        {
            return Err(PRIVATE_FAILURE.into());
        }
        Ok(format!(
            "{}/checkout-{}",
            control_path.trim_end_matches('/'),
            Uuid::new_v4()
        ))
    }

    pub async fn prepare(sandbox: &dyn SandboxSession, root: String) -> Result<Self, BoxError> {
        let output = run_preparation(
            sandbox,
            &root,
            serde_json::json!({"action":"initialize","root":root}),
            None,
        )
        .await?;
        let prepared: Prepared = serde_json::from_str(&output).map_err(|_| PRIVATE_FAILURE)?;
        if !prepared.git_exec_path.starts_with('/') {
            return Err(PRIVATE_FAILURE.into());
        }
        Ok(Self {
            root,
            git_exec_path: prepared.git_exec_path,
        })
    }

    pub async fn fetch(
        &self,
        sandbox: &dyn SandboxSession,
        commands: &credentials::CheckoutCommands,
        input: FetchInput<'_>,
    ) -> Result<(), BoxError> {
        let FetchInput {
            owner,
            repo,
            target,
            depth,
            destination,
            abort,
        } = input;
        validate_remote(owner, repo, target)?;
        if depth == Some(0) {
            return Err(PRIVATE_FAILURE.into());
        }
        let mut options = commands.options("");
        options.cmd = "/usr/bin/git".into();
        options.args = vec![
            "fetch".into(),
            "--no-tags".into(),
            "--no-recurse-submodules".into(),
        ];
        if let Some(depth) = depth {
            options.args.push(format!("--depth={depth}"));
        }
        let destination = match destination {
            FetchTarget::Head => "refs/adam/checkout",
            FetchTarget::Base => "refs/adam/base",
        };
        options.args.extend([
            "--".into(),
            github_remote_url(owner, repo),
            format!("{target}:{destination}"),
        ]);
        self.configure(&mut options);
        options.abort = Some(abort.clone());
        let output = sandbox.run(options).await.map_err(|_| PRIVATE_FAILURE)?;
        if output.exit_code != 0 {
            return Err(PRIVATE_FAILURE.into());
        }
        Ok(())
    }

    /// Called after credential revocation. No shared Git metadata is discovered by this probe.
    pub async fn stage(
        &self,
        sandbox: &dyn SandboxSession,
        expected_sha: Option<&str>,
    ) -> Result<TreeManifest, BoxError> {
        if expected_sha.is_some_and(|sha| !is_full_git_sha(sha)) {
            return Err(PRIVATE_FAILURE.into());
        }
        let output = run_preparation(
            sandbox,
            &self.root,
            serde_json::json!({"action":"stage","root":self.root,"expectedSha":expected_sha}),
            Some(self),
        )
        .await?;
        let manifest: TreeManifest = serde_json::from_str(&output).map_err(|_| PRIVATE_FAILURE)?;
        if !is_full_git_sha(&manifest.sha)
            || manifest.files.len() > 10_000
            || manifest.bytes > 50 * 1024 * 1024
            || manifest.metadata_bytes > 200 * 1024 * 1024
            || manifest.metadata_digest.len() != 64
        {
            return Err(PRIVATE_FAILURE.into());
        }
        Ok(manifest)
    }

    pub(super) fn configure(&self, options: &mut SandboxRunOptions) {
        options.cwd = Some(self.root.clone());
        options.env.extend(private_environment(&self.root));
        options
            .env
            .insert("GIT_EXEC_PATH".into(), self.git_exec_path.clone());
    }

    /// The native caller must retain its exact mutation lease before invoking this program.
    pub fn transaction_options(
        &self,
        request: serde_json::Value,
    ) -> Result<SandboxRunOptions, BoxError> {
        let mut options = credentials::probe_options(String::new());
        options.cmd = "/usr/bin/python3".into();
        options.args = vec!["-I".into(), "-c".into(), APPLY.into()];
        options.stdin = Some(serde_json::to_vec(&request)?.into());
        options.timeout_ms = Some(120_000);
        self.configure(&mut options);
        Ok(options)
    }
}

async fn run_preparation(
    sandbox: &dyn SandboxSession,
    root: &str,
    request: serde_json::Value,
    prepared: Option<&PrivateCheckout>,
) -> Result<String, BoxError> {
    let mut options = credentials::probe_options(String::new());
    options.cmd = "/usr/bin/python3".into();
    options.args = vec!["-I".into(), "-c".into(), PREPARE.into()];
    options.stdin = Some(serde_json::to_vec(&request)?.into());
    options.timeout_ms = Some(120_000);
    options.env.extend(private_environment(root));
    if let Some(prepared) = prepared {
        prepared.configure(&mut options);
    }
    let output = sandbox.run(options).await.map_err(|_| PRIVATE_FAILURE)?;
    if output.exit_code != 0 || output.stdout.len() > MAX_MANIFEST {
        return Err(PRIVATE_FAILURE.into());
    }
    Ok(output.stdout)
}

fn private_environment(root: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("HOME".into(), format!("{root}/home")),
        ("XDG_CONFIG_HOME".into(), format!("{root}/config")),
        ("GIT_DIR".into(), format!("{root}/metadata")),
        ("GIT_WORK_TREE".into(), format!("{root}/files")),
        ("GIT_COMMON_DIR".into(), format!("{root}/metadata")),
        (
            "GIT_OBJECT_DIRECTORY".into(),
            format!("{root}/metadata/objects"),
        ),
        ("GIT_ALTERNATE_OBJECT_DIRECTORIES".into(), String::new()),
        ("GIT_INDEX_FILE".into(), format!("{root}/metadata/index")),
        ("GIT_CEILING_DIRECTORIES".into(), root.into()),
        ("GIT_DISCOVERY_ACROSS_FILESYSTEM".into(), "0".into()),
        ("GIT_ATTR_NOSYSTEM".into(), "1".into()),
        ("GIT_TEMPLATE_DIR".into(), format!("{root}/template")),
    ])
}

pub(super) fn validate_remote(owner: &str, repo: &str, target: &str) -> Result<(), BoxError> {
    let component = |value: &str| {
        !value.is_empty()
            && value.len() <= 100
            && value != "."
            && value != ".."
            && value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
    };
    let reference = !target.is_empty()
        && target.len() <= 1024
        && !target.starts_with('-')
        && !target.starts_with('/')
        && !target.ends_with('/')
        && !target.ends_with('.')
        && !target.contains("..")
        && !target.contains("@{")
        && !target.contains("//")
        && target
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-._/".contains(&c));
    if !component(owner) || !component(repo) || !reference {
        return Err(PRIVATE_FAILURE.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_fetch_accepts_only_literal_github_repository_and_reference() {
        for target in [
            "refs/heads/main",
            "feature/safe-branch",
            "a".repeat(40).as_str(),
        ] {
            assert!(validate_remote("owner", "repo", target).is_ok());
        }
        for (owner, repo, target) in [
            ("owner/path", "repo", "main"),
            ("owner", "..", "main"),
            ("owner", "repo", "--upload-pack=attacker"),
            ("owner", "repo", "../escape"),
            ("owner", "repo", "main:refs/heads/other"),
            ("owner", "repo", "main\nother"),
        ] {
            assert!(validate_remote(owner, repo, target).is_err());
        }
    }

    #[test]
    fn every_git_repository_pointer_is_private() {
        let environment = private_environment("/private/checkout-native");
        for key in [
            "GIT_DIR",
            "GIT_COMMON_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_OBJECT_DIRECTORY",
        ] {
            assert!(environment[key].starts_with("/private/checkout-native/"));
        }
        assert_eq!(environment["GIT_ALTERNATE_OBJECT_DIRECTORIES"], "");
    }
}
