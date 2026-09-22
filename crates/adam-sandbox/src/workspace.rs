//! Workspace seeding: writes a sandbox's compiled workspace resources into a live session.
//!
//! eve's `materializeWorkspaceDirectory` (`runtime/workspace/seed-files.ts`) walks the compiled
//! manifest's on-disk workspace resource root and produces `{path, content}` pairs; that walk
//! needs `adam-compiler`'s manifest types, so it belongs to the runtime layer, not here (see
//! `crate::prewarm` for the equivalent scoping decision on the prewarm orchestrator). This
//! module owns the other half both prewarm bootstrap and per-session `onSession` hooks need:
//! actually writing already-materialized [`SandboxSeedFile`]s into a sandbox session.
//!
//! A seed file's `path` may carry a literal, model-facing `$HOME/.agents/skills/...` prefix
//! (from [`crate::skills::SKILL_ROOT_MODEL_PATH`], the target root
//! `runtime::workspace::materialize_workspace_directory` uses for a compiled skill's whole
//! directory tree, `scripts/` included). No [`SandboxSession`] backend understands `$HOME`
//! itself, so that prefix has to be resolved to a real absolute path before the write — eve's
//! `writeSandboxSeedFiles` (`execution/sandbox/bindings/local-backend-utils.ts`) does the same
//! per-file `resolveSandboxModelPath` call before `writeBinaryFile`/`writeTextFile`.

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxSeedFile, SandboxSession};
use futures::stream::{FuturesUnordered, StreamExt};

use crate::skills::{SKILL_ROOT_MODEL_PATH, resolve_skill_root};

/// Writes every seed file into `session`, relative to `/workspace`. Runs concurrently; the first
/// failure is returned once every write has settled (mirrors `Promise.all` semantics closely
/// enough for a bootstrap-time seed step, where partial writes are surfaced as one clear error).
pub async fn seed_workspace(
    session: &dyn SandboxSession,
    files: &[SandboxSeedFile],
) -> Result<(), BoxError> {
    let skill_root = if files.iter().any(|file| is_model_skill_path(&file.path)) {
        Some(resolve_skill_root(session).await)
    } else {
        None
    };

    let mut pending: FuturesUnordered<_> = files
        .iter()
        .map(|file| {
            let path = resolve_seed_file_path(&file.path, skill_root.as_deref());
            session.write_binary_file(&path, file.content.clone())
        })
        .collect();

    let mut first_error = None;
    while let Some(result) = pending.next().await {
        if let Err(error) = result
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn is_model_skill_path(path: &str) -> bool {
    path == SKILL_ROOT_MODEL_PATH || path.starts_with(&format!("{SKILL_ROOT_MODEL_PATH}/"))
}

/// Resolves a seed file's `$HOME`-prefixed model path (`SKILL_ROOT_MODEL_PATH`) to the sandbox's
/// real, already-probed skill root. Leaves every other path (already absolute, e.g. `/workspace/
/// ...`) untouched.
fn resolve_seed_file_path(path: &str, skill_root: Option<&str>) -> String {
    if let Some(root) = skill_root
        && let Some(rest) = path.strip_prefix(SKILL_ROOT_MODEL_PATH)
    {
        return format!("{root}{rest}");
    }
    path.to_string()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use adam_definitions::BoxFuture;
    use adam_definitions::sandbox::{
        InternalSandboxSession, SandboxNetworkPolicy, SandboxProcess, SandboxRemovePathOptions,
        SandboxSpawnOptions,
    };
    use bytes::Bytes;
    use parking_lot::Mutex;

    use super::*;
    use crate::session_builder::build_sandbox_session;

    struct RecordingPrimitives {
        written: Arc<Mutex<std::collections::BTreeMap<String, Bytes>>>,
        /// `$HOME` the fake sandbox reports to a probe (`printf '%s\n' "$HOME"`); `None` fails
        /// the probe outright, like a backend with no usable home.
        home: Option<&'static str>,
    }
    impl InternalSandboxSession for RecordingPrimitives {
        fn id(&self) -> &str {
            "s1"
        }
        fn resolve_path(&self, path: &str) -> String {
            if path.starts_with('/') {
                path.to_string()
            } else {
                format!("/workspace/{path}")
            }
        }
        fn spawn(
            &self,
            _options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            match self.home {
                Some(home) => {
                    let process: Box<dyn SandboxProcess> = Box::new(FakeHomeProcess {
                        stdout: format!("{home}\n"),
                    });
                    Box::pin(async move { Ok(process) })
                }
                None => Box::pin(async { Err("no usable $HOME in this fake sandbox".into()) }),
            }
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<
            '_,
            Result<Option<adam_definitions::BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>,
        > {
            Box::pin(async { Ok(None) })
        }
        fn write_file(
            &self,
            path: &str,
            data: adam_definitions::BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            let path = path.to_string();
            let written = self.written.clone();
            Box::pin(async move {
                let bytes = crate::session_builder::stream_to_bytes(data).await?;
                written.lock().insert(path, bytes);
                Ok(())
            })
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn set_network_policy(
            &self,
            _policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// Fake `$HOME` probe process: prints a fixed line of stdout and exits 0.
    struct FakeHomeProcess {
        stdout: String,
    }
    impl SandboxProcess for FakeHomeProcess {
        fn stdout(&self) -> adam_definitions::BoxStream<'_, Result<Bytes, BoxError>> {
            let bytes = Bytes::from(self.stdout.clone());
            futures::stream::once(async move { Ok(bytes) }).boxed()
        }
        fn stderr(&self) -> adam_definitions::BoxStream<'_, Result<Bytes, BoxError>> {
            futures::stream::empty().boxed()
        }
        fn write_stdin(&self, _bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
            Box::pin(async { Ok(0) })
        }
        fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn writes_every_seed_file_relative_to_workspace() {
        let written = Arc::new(Mutex::new(std::collections::BTreeMap::new()));
        let session = build_sandbox_session(Arc::new(RecordingPrimitives {
            written: written.clone(),
            home: None,
        }));
        let files = vec![
            SandboxSeedFile {
                path: "skills/foo/SKILL.md".into(),
                content: Bytes::from_static(b"# foo"),
            },
            SandboxSeedFile {
                path: "README.md".into(),
                content: Bytes::from_static(b"hello"),
            },
        ];
        seed_workspace(session.as_ref(), &files).await.unwrap();
        let written = written.lock();
        assert_eq!(
            written
                .get("/workspace/skills/foo/SKILL.md")
                .map(|b| b.as_ref()),
            Some(&b"# foo"[..])
        );
        assert_eq!(
            written.get("/workspace/README.md").map(|b| b.as_ref()),
            Some(&b"hello"[..])
        );
    }

    /// Ports eve's `vercel.test.ts` "writes seed files before bootstrap" assertion that a
    /// `$HOME/.agents/skills/...` seed path resolves against the sandbox's real, probed home
    /// (there `/home/vercel-sandbox`) instead of being written with a literal `$HOME` segment.
    #[tokio::test]
    async fn resolves_the_model_skill_root_against_a_usable_home() {
        let written = Arc::new(Mutex::new(std::collections::BTreeMap::new()));
        let session = build_sandbox_session(Arc::new(RecordingPrimitives {
            written: written.clone(),
            home: Some("/home/tester"),
        }));
        let files = vec![
            SandboxSeedFile {
                path: "/workspace/assets/fixture.bin".into(),
                content: Bytes::from_static(&[0, 1, 2, 3]),
            },
            SandboxSeedFile {
                path: format!("{SKILL_ROOT_MODEL_PATH}/toolkit__toolkit-guide/SKILL.md"),
                content: Bytes::from_static(b"# guide"),
            },
            SandboxSeedFile {
                path: format!(
                    "{SKILL_ROOT_MODEL_PATH}/toolkit__toolkit-guide/scripts/resource-token.sh"
                ),
                content: Bytes::from_static(b"#!/bin/sh\necho token\n"),
            },
        ];
        seed_workspace(session.as_ref(), &files).await.unwrap();
        let written = written.lock();
        assert_eq!(
            written.get("/workspace/assets/fixture.bin").map(|b| &b[..]),
            Some(&[0u8, 1, 2, 3][..])
        );
        assert_eq!(
            written
                .get("/home/tester/.agents/skills/toolkit__toolkit-guide/SKILL.md")
                .map(|b| b.as_ref()),
            Some(&b"# guide"[..])
        );
        assert_eq!(
            written
                .get("/home/tester/.agents/skills/toolkit__toolkit-guide/scripts/resource-token.sh")
                .map(|b| b.as_ref()),
            Some(&b"#!/bin/sh\necho token\n"[..])
        );
    }

    /// When the sandbox has no usable `$HOME` (e.g. the process backend's scrubbed env), the
    /// model skill root falls back to `SKILL_ROOT_FALLBACK`, matching `skills::resolve_skill_root`
    /// and the `load_skill` tool's own read-side resolution.
    #[tokio::test]
    async fn falls_back_to_the_workspace_skill_root_without_a_usable_home() {
        let written = Arc::new(Mutex::new(std::collections::BTreeMap::new()));
        let session = build_sandbox_session(Arc::new(RecordingPrimitives {
            written: written.clone(),
            home: None,
        }));
        let files = vec![SandboxSeedFile {
            path: format!(
                "{SKILL_ROOT_MODEL_PATH}/toolkit__toolkit-guide/scripts/resource-token.sh"
            ),
            content: Bytes::from_static(b"#!/bin/sh\necho token\n"),
        }];
        seed_workspace(session.as_ref(), &files).await.unwrap();
        let written = written.lock();
        assert_eq!(
            written
                .get("/workspace/skills/toolkit__toolkit-guide/scripts/resource-token.sh")
                .map(|b| b.as_ref()),
            Some(&b"#!/bin/sh\necho token\n"[..])
        );
    }
}
