//! Development-mode sandbox tagging (`execution/sandbox/development-run.ts`).
//!
//! eve mints a fresh run id per `eve dev` process (`createDevelopmentSandboxRunId`, backed by
//! `randomUUID()`) so its dev-server shutdown path can find and stop only the sandboxes that
//! *this* dev run created. Minting that id is the dev supervisor's job (`adam-cli`), which
//! already owns an injected id source for its own process-lifetime concerns; this module only
//! ports the tag-composition helpers that read the id back out of the environment and merge it
//! into a backend's create-time tags. `getDevelopmentSandboxRunId`/`createDevelopmentSandboxRunId`
//! round-trip through `EVE_DEVELOPMENT_SANDBOX_RUN_ID`; adam keeps eve's env var name so a mixed
//! deployment (eve's dev CLI supervising an adam sandbox, or vice versa) still recognizes it.

use std::collections::BTreeMap;

use adam_definitions::sandbox::SandboxBackendTags;

use crate::env::SandboxEnv;

pub const DEVELOPMENT_SANDBOX_RUN_ID_ENV: &str = "EVE_DEVELOPMENT_SANDBOX_RUN_ID";
pub const DEVELOPMENT_SANDBOX_METADATA_PATH_TAG: &str = "eve.metadataPath";
pub const DEVELOPMENT_SANDBOX_RUN_ID_TAG: &str = "devRunId";

/// The active dev run id, if `adam dev` set one (`getDevelopmentSandboxRunId`).
pub fn development_sandbox_run_id(env: &dyn SandboxEnv) -> Option<String> {
    env.var(DEVELOPMENT_SANDBOX_RUN_ID_ENV)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// Merges the active dev run id into `tags` under [`DEVELOPMENT_SANDBOX_RUN_ID_TAG`], leaving
/// `tags` untouched outside a dev run.
pub fn with_development_sandbox_tags(
    tags: Option<SandboxBackendTags>,
    env: &dyn SandboxEnv,
) -> Option<SandboxBackendTags> {
    let Some(run_id) = development_sandbox_run_id(env) else {
        return tags;
    };
    let mut tags: BTreeMap<String, String> = tags.unwrap_or_default();
    tags.insert(DEVELOPMENT_SANDBOX_RUN_ID_TAG.to_string(), run_id);
    Some(tags)
}

/// Merges the compiled template's metadata path into `tags`, for backends (microsandbox in eve;
/// none of adam's built-in backends today) that snapshot dev sessions across restarts by reading
/// that path back. Left as a no-op outside a dev run, matching `withDevelopmentSandboxTags`.
pub fn with_development_sandbox_metadata_path_tag(
    tags: Option<SandboxBackendTags>,
    metadata_path: &str,
    env: &dyn SandboxEnv,
) -> Option<SandboxBackendTags> {
    if development_sandbox_run_id(env).is_none() {
        return tags;
    }
    let mut tags: BTreeMap<String, String> = tags.unwrap_or_default();
    tags.insert(
        DEVELOPMENT_SANDBOX_METADATA_PATH_TAG.to_string(),
        metadata_path.to_string(),
    );
    Some(tags)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapSandboxEnv;

    fn env_with_run_id(id: &str) -> MapSandboxEnv {
        let mut map = std::collections::HashMap::new();
        map.insert(DEVELOPMENT_SANDBOX_RUN_ID_ENV.to_string(), id.to_string());
        MapSandboxEnv(map)
    }

    #[test]
    fn tags_untouched_outside_dev_run() {
        let env = MapSandboxEnv(Default::default());
        assert_eq!(with_development_sandbox_tags(None, &env), None);
        let existing = BTreeMap::from([("agent".to_string(), "root".to_string())]);
        assert_eq!(
            with_development_sandbox_tags(Some(existing.clone()), &env),
            Some(existing),
            "authored tags survive outside a dev run"
        );
    }

    #[test]
    fn merges_run_id_tag_during_dev_run() {
        let env = env_with_run_id("run-1");
        let tags = with_development_sandbox_tags(None, &env).unwrap();
        assert_eq!(
            tags.get(DEVELOPMENT_SANDBOX_RUN_ID_TAG),
            Some(&"run-1".to_string())
        );
    }

    #[test]
    fn preserves_existing_tags() {
        let env = env_with_run_id("run-1");
        let mut existing = BTreeMap::new();
        existing.insert("agent".to_string(), "root".to_string());
        let tags = with_development_sandbox_tags(Some(existing), &env).unwrap();
        assert_eq!(tags.get("agent"), Some(&"root".to_string()));
        assert_eq!(
            tags.get(DEVELOPMENT_SANDBOX_RUN_ID_TAG),
            Some(&"run-1".to_string())
        );
    }
}
