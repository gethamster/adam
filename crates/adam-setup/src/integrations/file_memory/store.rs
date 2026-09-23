//! Self-hosted object store for file memory (eve `setup/integrations/file-memory/vercel.ts`).
//!
//! eve provisions a private Vercel Blob store through the Vercel REST API: look up existing
//! stores/connections for the linked project, create or repair as needed, connect it to the
//! project's `production`/`preview`/`development` environments, then `vercel env pull`. adam has
//! no managed blob product; per the brief, this becomes an `object_store`-style location — an
//! S3/GCS bucket/prefix, or a local directory — recorded in the project's env file
//! (`crate::env_file`) instead of provisioned through a cloud API. `adam-setup` has no
//! `object_store` crate dependency (this setup step only needs to *name and record* a location,
//! not read or write objects at rest, so a live client is out of scope here), so this module
//! models a location as configuration data plus the same idempotent create/repair/reuse decision
//! eve makes, not a live bucket client.

use std::path::Path;

use crate::SetupResult;
use crate::env_file::{AppendEnvOptions, append_env};

/// Env keys a location is recorded under (eve `FILE_MEMORY_BLOB_PREFIX`).
pub const FILE_MEMORY_STORE_NAME_ENV: &str = "ADAM_MEMORY_STORE";
pub const FILE_MEMORY_DIRECTORY_ENV: &str = "ADAM_MEMORY_DIR";
pub const FILE_MEMORY_BUCKET_ENV: &str = "ADAM_MEMORY_BUCKET";
pub const FILE_MEMORY_REGION_ENV: &str = "ADAM_MEMORY_REGION";
pub const FILE_MEMORY_PREFIX_ENV: &str = "ADAM_MEMORY_PREFIX";

const DEFAULT_REGION: &str = "us-east-1";
const DEFAULT_LOCAL_DIRECTORY: &str = ".adam/memory";

/// Where file memory is stored (eve `BlobStore` narrowed to the two adam-reachable kinds).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileMemoryLocation {
    /// A directory on the deployed host's own filesystem.
    Local { directory: String },
    /// An S3/GCS-compatible bucket (`object_store` shape).
    Bucket {
        bucket: String,
        region: String,
        prefix: String,
    },
}

/// eve `FileMemoryBlobAction`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileMemoryStoreAction {
    Create,
    Repair,
    Reuse,
}

/// eve `FileMemoryBlobPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMemoryStorePlan {
    pub action: FileMemoryStoreAction,
    pub store_name: String,
    pub location: FileMemoryLocation,
}

/// eve `FileMemoryBlobResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMemoryStoreResult {
    pub action: FileMemoryStoreAction,
    pub location: FileMemoryLocation,
}

/// eve `fileMemoryStoreName`.
pub fn file_memory_store_name(project_name: &str, project_id: &str) -> String {
    let mut slug: String = project_name
        .to_lowercase()
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '-' })
        .collect();
    while slug.contains("--") {
        slug = slug.replace("--", "-");
    }
    let slug = slug.trim_matches('-');
    let slug = if slug.is_empty() { "project" } else { slug };

    let mut suffix: String = project_id
        .to_lowercase()
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect();
    if suffix.len() > 8 {
        suffix = suffix[suffix.len() - 8..].to_string();
    }
    let suffix = if suffix.is_empty() {
        "memory".to_string()
    } else {
        suffix
    };

    let fixed_length = "adam-memory--".len() + suffix.len();
    let available = 64usize.saturating_sub(fixed_length);
    let trimmed_slug = slug.chars().take(available).collect::<String>();
    let trimmed_slug = trimmed_slug.trim_end_matches('-');
    format!("adam-memory-{trimmed_slug}-{suffix}")
}

/// Existing configuration read from the project's env file (eve's `listStores` +
/// `getConnections`/`getStore` lookups, collapsed to one read of the recorded location).
async fn read_configured_location(env_path: &Path) -> Option<(String, FileMemoryLocation)> {
    let name = crate::env_file::read_env_value(env_path, FILE_MEMORY_STORE_NAME_ENV).await?;
    if let Some(directory) =
        crate::env_file::read_env_value(env_path, FILE_MEMORY_DIRECTORY_ENV).await
    {
        return Some((name, FileMemoryLocation::Local { directory }));
    }
    let bucket = crate::env_file::read_env_value(env_path, FILE_MEMORY_BUCKET_ENV).await?;
    let region = crate::env_file::read_env_value(env_path, FILE_MEMORY_REGION_ENV)
        .await
        .unwrap_or_else(|| DEFAULT_REGION.to_string());
    let prefix = crate::env_file::read_env_value(env_path, FILE_MEMORY_PREFIX_ENV)
        .await
        .unwrap_or_default();
    Some((
        name,
        FileMemoryLocation::Bucket {
            bucket,
            region,
            prefix,
        },
    ))
}

/// eve `prepareFileMemoryBlob`.
///
/// `bucket_env` supplies a pre-configured bucket name (eve's `AWS_S3_BUCKET`-style discovery,
/// generalized): when present and nothing is configured yet, the plan targets a bucket location
/// instead of the local-directory default.
pub async fn prepare_file_memory_store(
    project_root: &Path,
    project_name: &str,
    project_id: &str,
    bucket_env: Option<&str>,
) -> FileMemoryStorePlan {
    let env_path = project_root.join(".env.local");
    let expected_name = file_memory_store_name(project_name, project_id);

    if let Some((name, location)) = read_configured_location(&env_path).await {
        if name == expected_name {
            return FileMemoryStorePlan {
                action: FileMemoryStoreAction::Reuse,
                store_name: name,
                location,
            };
        }
        // A store is configured, but under a different name than this project now expects
        // (eve's "unconnected store found under the expected name" repair branch).
        return FileMemoryStorePlan {
            action: FileMemoryStoreAction::Repair,
            store_name: expected_name,
            location,
        };
    }

    let location = match bucket_env {
        Some(bucket) => FileMemoryLocation::Bucket {
            bucket: bucket.to_string(),
            region: DEFAULT_REGION.to_string(),
            prefix: expected_name.clone(),
        },
        None => FileMemoryLocation::Local {
            directory: DEFAULT_LOCAL_DIRECTORY.to_string(),
        },
    };
    FileMemoryStorePlan {
        action: FileMemoryStoreAction::Create,
        store_name: expected_name,
        location,
    }
}

/// eve `applyFileMemoryBlob`.
pub async fn apply_file_memory_store(
    project_root: &Path,
    plan: &FileMemoryStorePlan,
) -> SetupResult<FileMemoryStoreResult> {
    if plan.action == FileMemoryStoreAction::Reuse {
        return Ok(FileMemoryStoreResult {
            action: plan.action,
            location: plan.location.clone(),
        });
    }

    match &plan.location {
        FileMemoryLocation::Local { directory } => {
            let absolute = project_root.join(directory);
            tokio::fs::create_dir_all(&absolute)
                .await
                .map_err(|error| {
                    crate::error::SetupError::io(format!("creating {}", absolute.display()), error)
                })?;
        }
        FileMemoryLocation::Bucket { .. } => {}
    }

    let env_path = project_root.join(".env.local");
    let mut values = vec![(
        FILE_MEMORY_STORE_NAME_ENV.to_string(),
        plan.store_name.clone(),
    )];
    match &plan.location {
        FileMemoryLocation::Local { directory } => {
            values.push((FILE_MEMORY_DIRECTORY_ENV.to_string(), directory.clone()));
        }
        FileMemoryLocation::Bucket {
            bucket,
            region,
            prefix,
        } => {
            values.push((FILE_MEMORY_BUCKET_ENV.to_string(), bucket.clone()));
            values.push((FILE_MEMORY_REGION_ENV.to_string(), region.clone()));
            values.push((FILE_MEMORY_PREFIX_ENV.to_string(), prefix.clone()));
        }
    }
    append_env(&env_path, &values, AppendEnvOptions { force: true }).await?;

    Ok(FileMemoryStoreResult {
        action: plan.action,
        location: plan.location.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_a_stable_store_name() {
        assert_eq!(
            file_memory_store_name("Acme Widgets!", "prj_abcdef123456"),
            "adam-memory-acme-widgets-ef123456"
        );
    }

    #[test]
    fn falls_back_to_defaults_for_empty_input() {
        assert_eq!(file_memory_store_name("", ""), "adam-memory-project-memory");
    }

    /// eve: "plans a fresh private store when no eve resource exists".
    #[tokio::test]
    async fn plans_a_create_when_nothing_is_configured() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plan = prepare_file_memory_store(dir.path(), "Acme", "prj_1", None).await;
        assert_eq!(plan.action, FileMemoryStoreAction::Create);
        assert!(matches!(plan.location, FileMemoryLocation::Local { .. }));
    }

    #[tokio::test]
    async fn prefers_a_configured_bucket_when_creating() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plan = prepare_file_memory_store(dir.path(), "Acme", "prj_1", Some("my-bucket")).await;
        assert_eq!(plan.action, FileMemoryStoreAction::Create);
        assert!(
            matches!(plan.location, FileMemoryLocation::Bucket { bucket, .. } if bucket == "my-bucket")
        );
    }

    /// eve: "reuses one complete private eve connection".
    #[tokio::test]
    async fn reuses_a_matching_configured_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let expected = file_memory_store_name("Acme", "prj_1");
        append_env(
            &dir.path().join(".env.local"),
            &[
                (FILE_MEMORY_STORE_NAME_ENV.to_string(), expected.clone()),
                (
                    FILE_MEMORY_DIRECTORY_ENV.to_string(),
                    ".adam/memory".to_string(),
                ),
            ],
            AppendEnvOptions::default(),
        )
        .await
        .expect("seeds env");

        let plan = prepare_file_memory_store(dir.path(), "Acme", "prj_1", None).await;
        assert_eq!(plan.action, FileMemoryStoreAction::Reuse);
        assert_eq!(plan.store_name, expected);
    }

    /// eve: "repairs the deterministic private store left by a partial run"
    /// (adam: a location recorded under a stale store name).
    #[tokio::test]
    async fn repairs_a_store_configured_under_a_stale_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        append_env(
            &dir.path().join(".env.local"),
            &[
                (
                    FILE_MEMORY_STORE_NAME_ENV.to_string(),
                    "adam-memory-old-11111111".to_string(),
                ),
                (
                    FILE_MEMORY_DIRECTORY_ENV.to_string(),
                    ".adam/memory".to_string(),
                ),
            ],
            AppendEnvOptions::default(),
        )
        .await
        .expect("seeds env");

        let plan = prepare_file_memory_store(dir.path(), "Acme", "prj_1", None).await;
        assert_eq!(plan.action, FileMemoryStoreAction::Repair);
        assert_eq!(plan.store_name, file_memory_store_name("Acme", "prj_1"));
    }

    /// eve: "creates, connects, pulls, and verifies a fresh store" (adam:
    /// creates the location and records it in the env file).
    #[tokio::test]
    async fn apply_creates_the_local_directory_and_records_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plan = prepare_file_memory_store(dir.path(), "Acme", "prj_1", None).await;
        let result = apply_file_memory_store(dir.path(), &plan)
            .await
            .expect("applies");
        assert_eq!(result.action, FileMemoryStoreAction::Create);
        assert!(dir.path().join(".adam/memory").is_dir());
        assert_eq!(
            crate::env_file::read_env_value(
                &dir.path().join(".env.local"),
                FILE_MEMORY_STORE_NAME_ENV
            )
            .await
            .as_deref(),
            Some(plan.store_name.as_str())
        );
    }

    /// eve: "re-pulls and verifies a reused connection without reconnecting
    /// it" (adam has no environment pull: a reuse writes nothing).
    #[tokio::test]
    async fn apply_is_a_no_op_for_reuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plan = FileMemoryStorePlan {
            action: FileMemoryStoreAction::Reuse,
            store_name: "adam-memory-acme-11111111".to_string(),
            location: FileMemoryLocation::Local {
                directory: ".adam/memory".to_string(),
            },
        };
        let result = apply_file_memory_store(dir.path(), &plan)
            .await
            .expect("applies");
        assert_eq!(result.action, FileMemoryStoreAction::Reuse);
        assert!(
            !dir.path().join(".adam/memory").exists(),
            "reuse must not touch the filesystem"
        );
    }

    /// eve: "preserves a connected store after project region drift".
    #[tokio::test]
    async fn preserves_a_configured_bucket_region_on_reuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let expected = file_memory_store_name("Acme", "prj_1");
        append_env(
            &dir.path().join(".env.local"),
            &[
                (FILE_MEMORY_STORE_NAME_ENV.to_string(), expected.clone()),
                (FILE_MEMORY_BUCKET_ENV.to_string(), "memory".to_string()),
                (FILE_MEMORY_REGION_ENV.to_string(), "eu-west-1".to_string()),
            ],
            AppendEnvOptions::default(),
        )
        .await
        .expect("seeds env");

        let plan = prepare_file_memory_store(dir.path(), "Acme", "prj_1", Some("other")).await;
        assert_eq!(plan.action, FileMemoryStoreAction::Reuse);
        assert!(matches!(
            plan.location,
            FileMemoryLocation::Bucket { ref bucket, ref region, .. }
                if bucket == "memory" && region == "eu-west-1"
        ));
    }

    /// eve: "reports environment-pull failure before success" (adam: a
    /// location that cannot be created fails the apply before anything is
    /// recorded).
    #[tokio::test]
    async fn reports_a_location_failure_before_recording_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join(".adam"), "not a directory").expect("blocker");
        let plan = prepare_file_memory_store(dir.path(), "Acme", "prj_1", None).await;
        apply_file_memory_store(dir.path(), &plan)
            .await
            .expect_err("the directory cannot be created");
        assert!(!dir.path().join(".env.local").exists());
    }
}
