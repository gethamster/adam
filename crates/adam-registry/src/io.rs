//! Hermetic filesystem + network abstraction the registry client runs every read/write through
//! (no direct eve file — eve's Node/fetch primitives are ambient; adam makes them an explicit
//! seam so tests run without touching disk or the network).

use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use async_trait::async_trait;

use crate::error::IoError;

/// A boxed, `Send` future, local alias matching the shape described in the task brief.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Filesystem + network primitives the registry client runs through, so tests can run hermetically
/// against an in-memory filesystem and a `wiremock` server instead of the real disk and network.
#[async_trait]
pub trait Io: Send + Sync {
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
