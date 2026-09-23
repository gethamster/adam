//! The parent-owned runtime-artifacts control routes (`addDevelopmentControlHandler` in eve's
//! `internal/nitro/host/start-development-server.ts`) and the watcher-suspension leases behind
//! them (`dev-authored-source-watcher.ts`'s `suspend`/`resume`).
//!
//! `POST /eve/v1/dev/runtime-artifacts/suspend?lease=<id>` pauses the supervisor's reaction to
//! authored-source changes; `POST .../resume?lease=<id>` releases that lease. Leases are
//! idempotent, so a retried release cannot resume another holder early. Changes the watcher
//! reports while any lease is held are kept, and the release of the last lease hands them to
//! the rebuild coordinator at once instead of waiting for the next change's debounce.
//!
//! Both the control plane workers reach through `EVE_DEV_CONTROL_URL` and the public proxy
//! answer these routes; either way the request becomes a [`ControlCommand`] for the supervisor
//! loop, which owns the watcher batches and the coordinator.
//!
//! One adaptation: eve's release answers after its forced rebuild. A structural rebuild here
//! swaps and drains the worker generation whose tool is waiting on the release, so the release
//! answers first (with the current generation's revision) and the rebuild follows.

use std::collections::HashSet;
use std::path::PathBuf;

use adam_protocol::routes::{
    EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

/// A control request the supervisor loop answers.
#[derive(Debug)]
pub enum ControlCommand {
    Suspend {
        lease: String,
        reply: oneshot::Sender<()>,
    },
    Resume {
        lease: String,
        /// The runtime-artifacts revision the release answers with.
        reply: oneshot::Sender<String>,
    },
}

/// The route half of the control: turns suspend/resume requests into [`ControlCommand`]s.
#[derive(Clone, Debug)]
pub struct RuntimeArtifactsControl {
    sender: mpsc::UnboundedSender<ControlCommand>,
}

impl RuntimeArtifactsControl {
    /// A control and the receiver the supervisor loop drains.
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<ControlCommand>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Self { sender }, receiver)
    }

    /// Whether `method path` is one of the routes this control answers.
    pub fn owns(method: &str, path: &str) -> bool {
        method.eq_ignore_ascii_case("POST")
            && (path == EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH
                || path == EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH)
    }

    /// Answers a suspend/resume request as `(status, body)`, or `None` for any other route.
    pub async fn handle(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
    ) -> Option<(u16, Value)> {
        if !Self::owns(method, path) {
            return None;
        }
        let lease = query
            .into_iter()
            .flat_map(|query| url::form_urlencoded::parse(query.as_bytes()))
            .find(|(name, _)| name == "lease")
            .map(|(_, value)| value.into_owned())
            .filter(|lease| !lease.is_empty());
        let Some(lease) = lease else {
            return Some((400, json!({ "error": "A suspension lease is required." })));
        };
        let starting = || {
            (
                503,
                json!({ "error": "The development server is still starting." }),
            )
        };
        if path == EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH {
            let (reply, answered) = oneshot::channel();
            if self
                .sender
                .send(ControlCommand::Suspend { lease, reply })
                .is_err()
            {
                return Some(starting());
            }
            return Some(match answered.await {
                Ok(()) => (200, json!({ "suspended": true })),
                Err(_) => starting(),
            });
        }
        let (reply, answered) = oneshot::channel();
        if self
            .sender
            .send(ControlCommand::Resume { lease, reply })
            .is_err()
        {
            return Some(starting());
        }
        Some(match answered.await {
            Ok(revision) => (200, json!({ "revision": revision })),
            Err(_) => starting(),
        })
    }
}

/// The suspension leases the supervisor loop holds, and the changes deferred while any is held.
#[derive(Debug, Default)]
pub struct SourceSuspension {
    leases: HashSet<String>,
    deferred: Vec<PathBuf>,
}

impl SourceSuspension {
    pub fn is_suspended(&self) -> bool {
        !self.leases.is_empty()
    }

    /// Acquires `lease`; acquiring a held lease again is a no-op.
    pub fn suspend(&mut self, lease: String) {
        self.leases.insert(lease);
    }

    /// Keeps a watcher batch that arrived while suspended.
    pub fn defer(&mut self, paths: &[PathBuf]) {
        for path in paths {
            if !self.deferred.contains(path) {
                self.deferred.push(path.clone());
            }
        }
    }

    /// Releases `lease`. When that was the last one held, returns the deferred changes (possibly
    /// none) for the coordinator; an unknown lease, or one still shared, returns `None`.
    pub fn resume(&mut self, lease: &str) -> Option<Vec<PathBuf>> {
        if !self.leases.remove(lease) || !self.leases.is_empty() {
            return None;
        }
        Some(std::mem::take(&mut self.deferred))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defers_changes_until_the_last_lease_is_released() {
        let mut suspension = SourceSuspension::default();
        assert!(!suspension.is_suspended());
        suspension.suspend("a".into());
        suspension.suspend("b".into());
        suspension.suspend("a".into());
        suspension.defer(&[PathBuf::from("agent/tools/x.rs")]);
        suspension.defer(&[
            PathBuf::from("agent/tools/x.rs"),
            PathBuf::from("Cargo.toml"),
        ]);
        assert_eq!(suspension.resume("unknown"), None);
        assert_eq!(suspension.resume("a"), None);
        assert!(suspension.is_suspended());
        assert_eq!(
            suspension.resume("a"),
            None,
            "a released lease is idempotent"
        );
        assert_eq!(
            suspension.resume("b"),
            Some(vec![
                PathBuf::from("agent/tools/x.rs"),
                PathBuf::from("Cargo.toml")
            ])
        );
        assert!(!suspension.is_suspended());
        suspension.suspend("c".into());
        assert_eq!(suspension.resume("c"), Some(Vec::new()));
    }

    #[tokio::test]
    async fn answers_suspend_and_resume_through_the_supervisor_loop() {
        let (control, mut commands) = RuntimeArtifactsControl::channel();
        let loop_task = tokio::spawn(async move {
            let mut seen = Vec::new();
            while let Some(command) = commands.recv().await {
                match command {
                    ControlCommand::Suspend { lease, reply } => {
                        seen.push(format!("suspend {lease}"));
                        let _ = reply.send(());
                    }
                    ControlCommand::Resume { lease, reply } => {
                        seen.push(format!("resume {lease}"));
                        let _ = reply.send("generation-3".into());
                    }
                }
            }
            seen
        });

        assert_eq!(
            control
                .handle(
                    "POST",
                    EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
                    Some("lease=l1")
                )
                .await,
            Some((200, json!({ "suspended": true })))
        );
        assert_eq!(
            control
                .handle(
                    "POST",
                    EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
                    Some("lease=l1&silent=1")
                )
                .await,
            Some((200, json!({ "revision": "generation-3" })))
        );
        assert_eq!(
            control
                .handle("POST", EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH, None)
                .await,
            Some((400, json!({ "error": "A suspension lease is required." })))
        );
        assert_eq!(
            control
                .handle(
                    "GET",
                    EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
                    Some("lease=l1")
                )
                .await,
            None
        );
        assert_eq!(control.handle("POST", "/eve/v1/health", None).await, None);

        drop(control);
        assert_eq!(loop_task.await.unwrap(), ["suspend l1", "resume l1"]);
    }

    #[tokio::test]
    async fn reports_a_server_that_is_not_listening_for_control_yet() {
        let (control, commands) = RuntimeArtifactsControl::channel();
        drop(commands);
        assert_eq!(
            control
                .handle(
                    "POST",
                    EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
                    Some("lease=l1")
                )
                .await,
            Some((
                503,
                json!({ "error": "The development server is still starting." })
            ))
        );
    }
}
