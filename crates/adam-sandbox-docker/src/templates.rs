//! Template image bookkeeping (`execution/sandbox/bindings/docker-templates.ts`): per-app usage
//! markers and stale-template pruning.
//!
//! Docker images carry only an immutable creation time, so template usage is tracked through
//! per-app marker files under `<appRoot>/.adam/cache/sandbox/docker/templates/<image tag>`,
//! touched on prewarm (built or reused) and on every templated session create.
//! [`prune_docker_sandbox_templates`] untags the images of markers beyond the retain count and
//! recency window; a marker is kept when the removal fails (for example while a session
//! container still references the image) so the template stays managed.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use adam_definitions::BoxError;
use adam_sandbox::local_template_prune::{
    LOCAL_SANDBOX_TEMPLATE_RECENT_WINDOW_MS, LOCAL_SANDBOX_TEMPLATE_RETAIN_COUNT,
    StaleTemplateSelection, TemplateEntry, select_stale_template_entries,
};
use adam_sandbox::template_prewarm_lock::resolve_sandbox_cache_directory;
use bollard::Docker;
use bollard::query_parameters::RemoveImageOptions;

/// Local image repository holding prewarmed sandbox template images. One tag per template key;
/// sessions run containers from these images.
pub const DOCKER_TEMPLATE_IMAGE_REPOSITORY: &str = "adam-sandbox-template";

/// The marker directory for one application's Docker templates.
pub fn resolve_docker_template_markers_directory(app_root: &str) -> PathBuf {
    resolve_sandbox_cache_directory(app_root)
        .join("docker")
        .join("templates")
}

/// The marker file for one template image tag.
pub fn resolve_docker_template_marker_path(app_root: &str, image_tag: &str) -> PathBuf {
    resolve_docker_template_markers_directory(app_root).join(image_tag)
}

/// `adam-sandbox-template:<tag>`.
pub fn docker_template_image_reference_from_tag(image_tag: &str) -> String {
    format!("{DOCKER_TEMPLATE_IMAGE_REPOSITORY}:{image_tag}")
}

/// Marks a template as used now, creating the marker (holding the image reference) when absent.
pub fn touch_docker_template_marker(
    marker_path: &Path,
    image_reference: &str,
) -> Result<(), BoxError> {
    if let Some(parent) = marker_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    match std::fs::OpenOptions::new().write(true).open(marker_path) {
        Ok(file) => file.set_modified(SystemTime::now())?,
        Err(_) => std::fs::write(marker_path, format!("{image_reference}\n"))?,
    }
    Ok(())
}

/// Input for [`prune_docker_sandbox_templates`]; `None` fields take eve's defaults.
#[derive(Clone, Debug, Default)]
pub struct PruneDockerSandboxTemplatesInput {
    pub app_root: String,
    /// Epoch milliseconds; defaults to the wall clock.
    pub now: Option<i64>,
    pub recent_window_ms: Option<i64>,
    pub retain_count: Option<usize>,
}

#[derive(Clone, Debug)]
struct Marker {
    image_tag: String,
    mtime_ms: i64,
    path: PathBuf,
}

impl TemplateEntry for Marker {
    fn mtime_ms(&self) -> i64 {
        self.mtime_ms
    }
}

/// Removes stale Docker sandbox template images for one application. Returns the image tags
/// whose images were removed (or were already gone) and whose markers were deleted.
pub async fn prune_docker_sandbox_templates(
    docker: &Docker,
    input: PruneDockerSandboxTemplatesInput,
) -> Result<Vec<String>, BoxError> {
    let directory = resolve_docker_template_markers_directory(&input.app_root);
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };

    let mut markers = Vec::new();
    for entry in entries {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if !metadata.is_file() {
            continue;
        }
        markers.push(Marker {
            image_tag: entry.file_name().to_string_lossy().into_owned(),
            mtime_ms: epoch_ms(metadata.modified()?),
            path: entry.path(),
        });
    }

    let stale = select_stale_template_entries(
        &markers,
        StaleTemplateSelection {
            now: input.now.unwrap_or_else(|| epoch_ms(SystemTime::now())),
            recent_window_ms: input
                .recent_window_ms
                .unwrap_or(LOCAL_SANDBOX_TEMPLATE_RECENT_WINDOW_MS),
            retain_count: input
                .retain_count
                .unwrap_or(LOCAL_SANDBOX_TEMPLATE_RETAIN_COUNT),
        },
    );

    let mut pruned = Vec::new();
    for marker in stale {
        let result = docker
            .remove_image(
                &docker_template_image_reference_from_tag(&marker.image_tag),
                None::<RemoveImageOptions>,
                None,
            )
            .await;
        let removed = match result {
            Ok(_) => true,
            // Already gone: the marker is stale bookkeeping.
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => true,
            // In use by a container (409) or any other failure: keep the marker so the template
            // stays managed and a later prune retries.
            Err(_) => false,
        };
        if removed {
            std::fs::remove_file(&marker.path).ok();
            pruned.push(marker.image_tag);
        }
    }
    Ok(pruned)
}

fn epoch_ms(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as i64
}
