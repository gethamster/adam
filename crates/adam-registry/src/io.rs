//! Hermetic filesystem + network abstraction the registry client runs every read/write through
//! (no direct eve file — eve's Node/fetch primitives are ambient; adam makes them an explicit
//! seam so tests run without touching disk or the network).

use std::io;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;

use async_trait::async_trait;

use crate::error::IoError;

/// A boxed, `Send` future, local alias matching the shape described in the task brief.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Filesystem + network primitives the registry client runs through, so tests can run hermetically
/// against an in-memory filesystem and a `wiremock` server instead of the real disk and network.
#[async_trait]
pub trait Io: Send + Sync {
    /// Pins the filesystem root used throughout an installation, including rollback.
    /// Implementations with a real filesystem must confine all operations to this root.
    /// The default refuses installation rather than making ambient writes.
    fn for_install(&self, _root: &Path) -> io::Result<Box<dyn Io + '_>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "registry I/O does not support confined installation",
        ))
    }
    /// Reads a file; `Ok(None)` when it does not exist.
    async fn read_file(&self, path: &Path) -> io::Result<Option<Vec<u8>>>;
    /// Writes a file, creating parent directories as needed.
    async fn write_file(&self, path: &Path, contents: &[u8]) -> io::Result<()>;
    /// Removes a file; `Ok(())` even when it was already missing.
    async fn remove_file(&self, path: &Path) -> io::Result<()>;
    /// Creates a directory and all missing parents.
    async fn create_dir_all(&self, path: &Path) -> io::Result<()>;
    /// Fetches and parses one JSON document over HTTP(S).
    async fn fetch_json(&self, url: &str) -> Result<serde_json::Value, IoError>;
}

/// Production [`Io`]: `tokio::fs` for the filesystem, `reqwest` for the network, and the
/// official registry served from this binary ([`crate::embedded`]) or from the local registry
/// directory [`crate::address::ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV`] names.
#[derive(Clone, Debug, Default)]
pub struct RealIo {
    client: reqwest::Client,
}

impl RealIo {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }

    pub fn with_client(client: reqwest::Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl Io for RealIo {
    fn for_install(&self, root: &Path) -> io::Result<Box<dyn Io + '_>> {
        let dir = cap_std::fs::Dir::open_ambient_dir(root, cap_std::ambient_authority())?;
        Ok(Box::new(InstallIo {
            root: root.to_path_buf(),
            dir,
            network: self,
        }))
    }

    async fn read_file(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        match tokio::fs::read(path).await {
            Ok(contents) => Ok(Some(contents)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn write_file(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::write(path, contents).await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        match tokio::fs::remove_file(path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        tokio::fs::create_dir_all(path).await
    }

    async fn fetch_json(&self, url: &str) -> Result<serde_json::Value, IoError> {
        let local_base = crate::address::official_registry_base()
            .ok()
            .filter(|base| base.starts_with(crate::embedded::LOCAL_REGISTRY_SCHEME));
        if let Some(served) = crate::embedded::serve(url, local_base.as_deref()) {
            return served;
        }
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|error| IoError::Other(error.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            let message = response.text().await.unwrap_or_else(|_| status.to_string());
            return Err(IoError::Http {
                status: status.as_u16(),
                message,
            });
        }
        response
            .json::<serde_json::Value>()
            .await
            .map_err(|error| IoError::Other(error.to_string()))
    }
}

/// A root pinned once for the complete transaction. Directory-relative operations
/// keep symlink resolution inside the root, even if a parent changes during installation.
struct InstallIo<'a> {
    root: PathBuf,
    dir: cap_std::fs::Dir,
    network: &'a RealIo,
}

impl InstallIo<'_> {
    fn relative<'a>(&self, path: &'a Path) -> io::Result<&'a Path> {
        let relative = path.strip_prefix(&self.root).map_err(|_| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "registry target is outside the application root",
            )
        })?;
        validate_target(relative)?;
        Ok(relative)
    }
}

#[async_trait]
impl Io for InstallIo<'_> {
    async fn read_file(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        match self.dir.read(self.relative(path)?) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn write_file(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        let relative = self.relative(path)?;
        if let Some(parent) = relative.parent() {
            self.dir.create_dir_all(parent)?;
        }
        self.dir.write(relative, contents)
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        match self.dir.remove_file(self.relative(path)?) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.dir.create_dir_all(self.relative(path)?)
    }

    async fn fetch_json(&self, url: &str) -> Result<serde_json::Value, IoError> {
        self.network.fetch_json(url).await
    }
}

/// Manifest destinations must be nonempty, relative paths without parent traversal.
/// This also rejects Windows-style path separators and drive prefixes on Unix hosts,
/// so one manifest has the same destination semantics on every supported host.
pub(crate) fn validate_target(path: &Path) -> io::Result<()> {
    let text = path.to_string_lossy();
    if text.is_empty()
        || text.contains('\\')
        || text.contains(':')
        || !path
            .components()
            .any(|part| matches!(part, Component::Normal(_)))
        || path
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "registry target must stay inside the application root",
        ));
    }
    Ok(())
}

/// Convenience: reads a UTF-8 text file.
pub async fn read_text_file(io: &dyn Io, path: &Path) -> io::Result<Option<String>> {
    match io.read_file(path).await? {
        None => Ok(None),
        Some(bytes) => String::from_utf8(bytes)
            .map(Some)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error)),
    }
}

/// In-memory [`Io`] for hermetic tests: filesystem state lives in a `Mutex<BTreeMap>`; network
/// calls go through the real HTTP path (point a [`RealIo`] at a `wiremock::MockServer`'s base URL
/// instead) unless a fixed response is preloaded here.
#[derive(Default)]
pub struct FakeIo {
    files: std::sync::Mutex<std::collections::BTreeMap<PathBuf, Vec<u8>>>,
    json_responses: std::sync::Mutex<std::collections::BTreeMap<String, serde_json::Value>>,
    fail_writes_once: std::sync::Mutex<std::collections::BTreeSet<PathBuf>>,
}

impl FakeIo {
    pub fn new() -> Self {
        Self::default()
    }

    /// Seeds a file's contents, as if it had already been written.
    pub fn seed_file(&self, path: impl Into<PathBuf>, contents: impl Into<Vec<u8>>) {
        self.files
            .lock()
            .unwrap()
            .insert(path.into(), contents.into());
    }

    /// Seeds a fixed JSON response for one URL.
    pub fn seed_json(&self, url: impl Into<String>, value: serde_json::Value) {
        self.json_responses
            .lock()
            .unwrap()
            .insert(url.into(), value);
    }

    /// Snapshots every file currently stored, for assertions.
    pub fn files(&self) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        self.files.lock().unwrap().clone()
    }

    /// Makes the next `write_file` call for `path` fail (as if the disk were full), then succeed
    /// normally after — one-shot, like eve's `writeFile.mockRejectedValueOnce`. Used to test
    /// rollback restoration that cannot fully complete.
    pub fn fail_next_write(&self, path: impl Into<PathBuf>) {
        self.fail_writes_once.lock().unwrap().insert(path.into());
    }
}

#[async_trait]
impl Io for FakeIo {
    fn for_install(&self, _root: &Path) -> io::Result<Box<dyn Io + '_>> {
        Ok(Box::new(self))
    }

    async fn read_file(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        Ok(self.files.lock().unwrap().get(path).cloned())
    }

    async fn write_file(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        if self.fail_writes_once.lock().unwrap().remove(path) {
            return Err(io::Error::other("disk full"));
        }
        self.files
            .lock()
            .unwrap()
            .insert(path.to_path_buf(), contents.to_vec());
        Ok(())
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.files.lock().unwrap().remove(path);
        Ok(())
    }

    async fn create_dir_all(&self, _path: &Path) -> io::Result<()> {
        Ok(())
    }

    async fn fetch_json(&self, url: &str) -> Result<serde_json::Value, IoError> {
        self.json_responses
            .lock()
            .unwrap()
            .get(url)
            .cloned()
            .ok_or_else(|| IoError::Other(format!("FakeIo has no seeded response for {url}")))
    }
}

#[async_trait]
impl Io for &FakeIo {
    fn for_install(&self, _root: &Path) -> io::Result<Box<dyn Io + '_>> {
        Ok(Box::new(*self))
    }
    async fn read_file(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        (**self).read_file(path).await
    }
    async fn write_file(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        (**self).write_file(path, contents).await
    }
    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        (**self).remove_file(path).await
    }
    async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        (**self).create_dir_all(path).await
    }
    async fn fetch_json(&self, url: &str) -> Result<serde_json::Value, IoError> {
        (**self).fetch_json(url).await
    }
}

#[cfg(test)]
mod confinement_tests {
    use super::*;

    #[tokio::test]
    async fn confined_io_preserves_nested_install_and_rollback_operations() {
        let root = tempfile::tempdir().unwrap();
        let io = RealIo::new();
        let confined = io.for_install(root.path()).unwrap();
        let path = root.path().join("tools/nested/item.rs");
        confined.write_file(&path, b"safe").await.unwrap();
        assert_eq!(confined.read_file(&path).await.unwrap().unwrap(), b"safe");
        confined.remove_file(&path).await.unwrap();
        assert!(confined.read_file(&path).await.unwrap().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn confined_io_rejects_symlink_parents_and_leafs() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let sentinel = outside.path().join("sentinel");
        std::fs::write(&sentinel, b"original").unwrap();
        symlink(outside.path(), root.path().join("escape")).unwrap();
        symlink(&sentinel, root.path().join("leaf")).unwrap();
        let io = RealIo::new();
        let confined = io.for_install(root.path()).unwrap();
        for path in [
            root.path().join("escape/sentinel"),
            root.path().join("leaf"),
        ] {
            assert!(confined.read_file(&path).await.is_err());
            assert!(confined.write_file(&path, b"attack").await.is_err());
        }
        assert!(
            confined
                .write_file(&root.path().join("escape/new"), b"attack")
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"original");
        assert!(!outside.path().join("new").exists());
    }
}
