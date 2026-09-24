//! The filesystem seam `output_publication`'s functions write and rename through, so tests can
//! inject faults the way eve's tests `vi.mock` `#shared/atomic-write-file.js` and
//! `node:fs/promises`' `rename`/`rm`.

use std::io;
use std::path::Path;
use std::sync::Mutex;

/// The three filesystem operations output publication performs that can fail mid-publication:
/// an atomic (write-temp-then-rename) journal write, a rename (backup/install/rollback), and a
/// forced recursive remove (backup cleanup, scratch directory removal).
pub trait Fs: Send + Sync {
    fn atomic_write(&self, path: &Path, contents: &[u8]) -> io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    /// Force-removes a file or directory tree; a missing path is not an error (`rm(path, {
    /// force: true, recursive: true })`).
    fn remove(&self, path: &Path) -> io::Result<()>;
}

/// The real filesystem.
#[derive(Debug, Default, Clone, Copy)]
pub struct RealFs;

impl Fs for RealFs {
    fn atomic_write(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp_name = match path.file_name().and_then(|name| name.to_str()) {
            Some(name) => format!("{name}.tmp-{}", uuid::Uuid::new_v4()),
            None => format!("tmp-{}", uuid::Uuid::new_v4()),
        };
        let tmp_path = path.with_file_name(tmp_name);
        std::fs::write(&tmp_path, contents)?;
        std::fs::rename(&tmp_path, path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        let result = match std::fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(path),
            Ok(_) => std::fs::remove_file(path),
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}

type PathFault = Box<dyn FnMut(&Path) -> Option<io::Error> + Send>;
type RenameFault = Box<dyn FnMut(&Path, &Path) -> Option<io::Error> + Send>;

/// Wraps [`RealFs`] with per-operation fault hooks a test can install and clear (mirrors eve's
/// `fileSystemFaults.{atomicWrite,rename,rm}`, one `Option<closure>` slot per operation). A hook
/// receives the target path(s) and returns `Some(error)` to fail that call instead of performing
/// it; a hook that wants to fire only once typically clears its own slot (through interior
/// mutability it captures) before returning the error.
#[derive(Default)]
pub struct FaultInjectingFs {
    inner: RealFs,
    pub atomic_write: Mutex<Option<PathFault>>,
    pub rename: Mutex<Option<RenameFault>>,
    pub remove: Mutex<Option<PathFault>>,
}

impl Fs for FaultInjectingFs {
    fn atomic_write(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        let injected = self
            .atomic_write
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|fault| fault(path));
        if let Some(error) = injected {
            return Err(error);
        }
        self.inner.atomic_write(path, contents)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let injected = self
            .rename
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|fault| fault(from, to));
        if let Some(error) = injected {
            return Err(error);
        }
        self.inner.rename(from, to)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        let injected = self
            .remove
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|fault| fault(path));
        if let Some(error) = injected {
            return Err(error);
        }
        self.inner.remove(path)
    }
}
