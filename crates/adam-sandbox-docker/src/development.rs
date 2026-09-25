//! Development-run sandbox cleanup and local template pruning
//! (`execution/sandbox/development-cleanup.ts`, `execution/sandbox/bindings/local.ts`).
//!
//! `adam dev` mints one run id per supervisor process and hands it to every worker generation
//! through [`DEVELOPMENT_SANDBOX_RUN_ID_ENV`]; [`crate::DockerBackend`] stamps it onto each
//! container it starts as the `adam.sandbox.tag.devRunId` label. When the dev run ends (or the
//! next `adam dev` finds a crashed run's cleanup intent), [`stop_development_sandbox_resources`]
//! stops exactly the running containers carrying that run id. Like eve it only *stops* them:
//! session state lives in the container filesystem, so the next create restarts the stopped
//! container with state intact.
//!
//! eve's microsandbox branch (snapshot-before-stop) has no adam counterpart: adam's microVM
//! backend runs Firecracker as child processes of the worker, which the dev supervisor already
//! drains with the worker's process group.
//!
//! eve has no retention policy for stopped session containers (they are removed only by an
//! explicit session `delete`), so neither does adam; only template images are pruned
//! ([`prune_local_sandbox_templates`], called at `adam dev` start like eve's
//! `pruneLocalSandboxTemplatesInBackground`).

use adam_definitions::{BoxError, BoxFuture};
use bollard::Docker;
use bollard::query_parameters::ListContainersOptionsBuilder;
use std::collections::HashMap;

use crate::backend::DOCKER_SANDBOX_LABEL;
use crate::templates::{PruneDockerSandboxTemplatesInput, prune_docker_sandbox_templates};

pub use adam_sandbox::development::{
    DEVELOPMENT_SANDBOX_RUN_ID_ENV, DEVELOPMENT_SANDBOX_RUN_ID_TAG,
};

/// The two label filters selecting one dev run's containers: every adam sandbox container, and
/// the run's `devRunId` tag.
pub fn development_container_label_filters(dev_run_id: &str) -> Vec<String> {
    vec![
        format!("{DOCKER_SANDBOX_LABEL}=1"),
        format!("{DOCKER_SANDBOX_LABEL}.tag.{DEVELOPMENT_SANDBOX_RUN_ID_TAG}={dev_run_id}"),
    ]
}

/// The two daemon operations dev cleanup needs (`docker ps -q --filter ...`, `docker stop -t 0`),
/// behind a seam so the cleanup is testable without a daemon.
pub trait DevelopmentContainerApi: Send + Sync {
    /// Ids of the *running* containers matching every `label` filter.
    fn list_running<'a>(
        &'a self,
        labels: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<String>, BoxError>>;
    /// Stops one container immediately.
    fn stop<'a>(&'a self, container_id: &'a str) -> BoxFuture<'a, Result<(), BoxError>>;
}

impl DevelopmentContainerApi for Docker {
    fn list_running<'a>(
        &'a self,
        labels: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<String>, BoxError>> {
        Box::pin(async move {
            let filters = HashMap::from([("label".to_string(), labels.to_vec())]);
            let containers = self
                .list_containers(Some(
                    ListContainersOptionsBuilder::new()
                        .filters(&filters)
                        .build(),
                ))
                .await?;
            Ok(containers.into_iter().filter_map(|c| c.id).collect())
        })
    }

    fn stop<'a>(&'a self, container_id: &'a str) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(crate::backend::stop_container_now(self, container_id))
    }
}

/// Stops every running container tagged with `dev_run_id` (`stopDevelopmentDockerResources`).
/// A container that fails to stop is skipped, like eve's `stopDockerContainerIfRunning`.
/// Returns the ids it tried to stop.
pub async fn stop_development_docker_resources(
    api: &dyn DevelopmentContainerApi,
    dev_run_id: &str,
) -> Result<Vec<String>, BoxError> {
    let labels = development_container_label_filters(dev_run_id);
    let ids = api.list_running(&labels).await?;
    futures::future::join_all(ids.iter().map(|id| async move {
        api.stop(id).await.ok();
    }))
    .await;
    Ok(ids)
}

/// Input for [`stop_development_sandbox_resources`].
pub struct StopDevelopmentSandboxResourcesInput<'a> {
    /// The authored app root (eve's microsandbox branch reads session metadata under it; no adam
    /// backend needs it today).
    pub app_root: &'a str,
    pub dev_run_id: &'a str,
    /// Receives a line for each failure; failures never propagate.
    pub log: Option<&'a (dyn Fn(&str) + Send + Sync)>,
}

/// Stops the local sandbox resources one dev run created (`stopDevelopmentSandboxResources`).
/// Silently does nothing when no Docker daemon is reachable.
pub async fn stop_development_sandbox_resources(input: StopDevelopmentSandboxResourcesInput<'_>) {
    if !crate::daemon::is_docker_daemon_available() {
        return;
    }
    let Ok(docker) = crate::daemon::connect() else {
        return;
    };
    if docker.ping().await.is_err() {
        return;
    }
    if let Err(error) = stop_development_docker_resources(&docker, input.dev_run_id).await
        && let Some(log) = input.log
    {
        log(&format!(
            "failed to stop development sandbox resources: {error}"
        ));
    }
}

/// Removes stale local sandbox template state for one application (`pruneLocalSandboxTemplates`):
/// the Docker template images tracked through per-app marker files. Silently skips when no Docker
/// daemon is reachable so docker-less setups stay quiet. Returns the pruned image tags.
pub async fn prune_local_sandbox_templates(app_root: &str) -> Result<Vec<String>, BoxError> {
    if !crate::daemon::is_docker_daemon_available() {
        return Ok(Vec::new());
    }
    let Ok(docker) = crate::daemon::connect() else {
        return Ok(Vec::new());
    };
    if docker.ping().await.is_err() {
        return Ok(Vec::new());
    }
    prune_docker_sandbox_templates(
        &docker,
        PruneDockerSandboxTemplatesInput {
            app_root: app_root.to_string(),
            ..Default::default()
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    /// Records every call; `list_running` answers with `running` (port of eve's mocked
    /// `docker ps` / `docker stop`).
    #[derive(Default)]
    struct FakeApi {
        running: Vec<String>,
        fail_list: bool,
        fail_stop: Vec<String>,
        listed: Mutex<Vec<Vec<String>>>,
        stopped: Mutex<Vec<String>>,
    }

    impl DevelopmentContainerApi for FakeApi {
        fn list_running<'a>(
            &'a self,
            labels: &'a [String],
        ) -> BoxFuture<'a, Result<Vec<String>, BoxError>> {
            Box::pin(async move {
                self.listed.lock().push(labels.to_vec());
                if self.fail_list {
                    return Err("daemon exploded".into());
                }
                Ok(self.running.clone())
            })
        }

        fn stop<'a>(&'a self, container_id: &'a str) -> BoxFuture<'a, Result<(), BoxError>> {
            Box::pin(async move {
                self.stopped.lock().push(container_id.to_string());
                if self.fail_stop.iter().any(|id| id == container_id) {
                    return Err("already gone".into());
                }
                Ok(())
            })
        }
    }

    /// eve: "stops Docker containers and snapshots microsandbox sessions tagged with the dev
    /// run id" (Docker half; adam has no microsandbox backend, see the module doc).
    #[tokio::test]
    async fn stops_docker_containers_tagged_with_the_dev_run_id() {
        let api = FakeApi {
            running: vec!["docker-container".into()],
            ..Default::default()
        };
        let stopped = stop_development_docker_resources(&api, "run-123")
            .await
            .unwrap();
        assert_eq!(stopped, ["docker-container"]);
        assert_eq!(
            *api.listed.lock(),
            [vec![
                "adam.sandbox=1".to_string(),
                "adam.sandbox.tag.devRunId=run-123".to_string(),
            ]]
        );
        assert_eq!(*api.stopped.lock(), ["docker-container"]);
    }

    /// eve: "stops Docker containers and snapshots microsandbox sessions tagged with the dev
    /// run id" (Docker half: a container that fails to stop does not block the rest).
    #[tokio::test]
    async fn keeps_stopping_the_rest_when_one_container_fails_to_stop() {
        let api = FakeApi {
            running: vec!["a".into(), "b".into()],
            fail_stop: vec!["a".into()],
            ..Default::default()
        };
        stop_development_docker_resources(&api, "run-1")
            .await
            .unwrap();
        let mut stopped = api.stopped.lock().clone();
        stopped.sort();
        assert_eq!(stopped, ["a", "b"]);
    }

    /// eve: "stops Docker containers and snapshots microsandbox sessions tagged with the dev
    /// run id" (Docker half: a listing failure stops nothing rather than stopping unrelated
    /// containers).
    #[tokio::test]
    async fn surfaces_a_listing_failure() {
        let api = FakeApi {
            fail_list: true,
            ..Default::default()
        };
        assert!(
            stop_development_docker_resources(&api, "run-1")
                .await
                .is_err()
        );
        assert!(api.stopped.lock().is_empty());
    }
}
