//! Workspace seeding: writes a sandbox's compiled workspace resources into a live session.
//!
//! eve's `materializeWorkspaceDirectory` (`runtime/workspace/seed-files.ts`) walks the compiled
//! manifest's on-disk workspace resource root and produces `{path, content}` pairs; that walk
//! needs `adam-compiler`'s manifest types, so it belongs to the runtime layer, not here (see
//! `crate::prewarm` for the equivalent scoping decision on the prewarm orchestrator). This
//! module owns the other half both prewarm bootstrap and per-session `onSession` hooks need:
//! actually writing already-materialized [`SandboxSeedFile`]s into a sandbox session.

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxSeedFile, SandboxSession};
use futures::stream::{FuturesUnordered, StreamExt};

/// Writes every seed file into `session`, relative to `/workspace`. Runs concurrently; the first
/// failure is returned once every write has settled (mirrors `Promise.all` semantics closely
/// enough for a bootstrap-time seed step, where partial writes are surfaced as one clear error).
pub async fn seed_workspace(
    session: &dyn SandboxSession,
    files: &[SandboxSeedFile],
) -> Result<(), BoxError> {
    let mut pending: FuturesUnordered<_> = files
        .iter()
        .map(|file| session.write_binary_file(&file.path, file.content.clone()))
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
            Box::pin(async { Err("unused".into()) })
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

    #[tokio::test]
    async fn writes_every_seed_file_relative_to_workspace() {
        let written = Arc::new(Mutex::new(std::collections::BTreeMap::new()));
        let session = build_sandbox_session(Arc::new(RecordingPrimitives {
            written: written.clone(),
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
}
