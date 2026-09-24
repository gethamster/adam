//! The filesystem seam `output_publication`'s functions write and rename through, so tests can
//! inject faults the way eve's tests `vi.mock` `#shared/atomic-write-file.js` and
//! `node:fs/promises`' `rename`/`rm`. [`RealFs::atomic_write`] ports eve's `atomicWriteFile`
//! (`shared/atomic-write-file.ts`) plus the retrying rename it calls,
//! `renameWithTransientBusyRetry` (`shared/rename-with-retry.ts`).

use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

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
        atomic_write_with(
            path,
            contents,
            &tmp_path,
            |p, c| std::fs::write(p, c),
            |from, to| std::fs::rename(from, to),
            |p| match std::fs::remove_file(p) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            },
            std::thread::sleep,
        )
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

/// The delays `rename_with_transient_busy_retry` sleeps between attempts (mirrors eve's
/// `TRANSIENT_RENAME_RETRY_DELAYS_MS`): one attempt per delay, then one final unconditional
/// attempt after the loop, for 8 rename calls total if every one is transiently busy.
const TRANSIENT_RENAME_RETRY_DELAYS: [Duration; 7] = [
    Duration::from_millis(10),
    Duration::from_millis(20),
    Duration::from_millis(40),
    Duration::from_millis(80),
    Duration::from_millis(160),
    Duration::from_millis(320),
    Duration::from_millis(640),
];

fn is_transient_rename_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::ResourceBusy
    )
}

/// Renames `from` to `to`, retrying transient busy-handle failures (`EPERM`/`EACCES`/`EBUSY`,
/// the errors Windows can report while another process briefly has either path open) with the
/// backoff `TRANSIENT_RENAME_RETRY_DELAYS`, then makes one final unconditional attempt whose
/// error (transient or not) is returned as-is. Ports eve's `renameWithTransientBusyRetry`
/// (`shared/rename-with-retry.ts`).
fn rename_with_transient_busy_retry(
    from: &Path,
    to: &Path,
    mut rename_fn: impl FnMut(&Path, &Path) -> io::Result<()>,
    mut sleep_fn: impl FnMut(Duration),
) -> io::Result<()> {
    for delay in TRANSIENT_RENAME_RETRY_DELAYS {
        match rename_fn(from, to) {
            Ok(()) => return Ok(()),
            Err(error) if is_transient_rename_error(&error) => sleep_fn(delay),
            Err(error) => return Err(error),
        }
    }
    rename_fn(from, to)
}

/// Writes `contents` to `tmp_path` then renames it onto `path` through
/// [`rename_with_transient_busy_retry`], force-removing `tmp_path` (ignoring the removal's own
/// result) if the rename ultimately fails. Ports eve's `atomicWriteFile`
/// (`shared/atomic-write-file.ts`) with its write/rename/remove/sleep calls as injected seams.
fn atomic_write_with(
    path: &Path,
    contents: &[u8],
    tmp_path: &Path,
    mut write_fn: impl FnMut(&Path, &[u8]) -> io::Result<()>,
    rename_fn: impl FnMut(&Path, &Path) -> io::Result<()>,
    mut remove_fn: impl FnMut(&Path) -> io::Result<()>,
    sleep_fn: impl FnMut(Duration),
) -> io::Result<()> {
    write_fn(tmp_path, contents)?;
    match rename_with_transient_busy_retry(tmp_path, path, rename_fn, sleep_fn) {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = remove_fn(tmp_path);
            Err(error)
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

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::path::PathBuf;

    use super::*;

    const TARGET: &str = "/app/owner.json";
    const TMP: &str = "/app/owner.json.tmp";

    /// Runs `atomic_write_with` against a fake rename that fails with `failure_kind` for the
    /// first `failures` calls, then succeeds; a no-op write; and a remove/sleep that just
    /// record their calls (mirrors eve's `vi.mock`ed `rename`/`rm`/`writeFile`).
    fn run(
        failure_kind: io::ErrorKind,
        failures: u32,
    ) -> (io::Result<()>, Vec<PathBuf>, Vec<PathBuf>) {
        let remaining = Cell::new(failures);
        let renames: RefCell<Vec<PathBuf>> = RefCell::new(Vec::new());
        let removes: RefCell<Vec<PathBuf>> = RefCell::new(Vec::new());

        let result = atomic_write_with(
            Path::new(TARGET),
            b"journal",
            Path::new(TMP),
            |_, _| Ok(()),
            |from, to| {
                renames.borrow_mut().push(from.to_path_buf());
                assert_eq!(to, Path::new(TARGET));
                if remaining.get() > 0 {
                    remaining.set(remaining.get() - 1);
                    Err(io::Error::from(failure_kind))
                } else {
                    Ok(())
                }
            },
            |path| {
                removes.borrow_mut().push(path.to_path_buf());
                Ok(())
            },
            |_delay| {},
        );

        (result, renames.into_inner(), removes.into_inner())
    }

    /// Ports eve's "retries a Windows-style busy replace until it succeeds".
    #[test]
    fn retries_a_windows_style_busy_replace_until_it_succeeds() {
        let (result, renames, removes) = run(io::ErrorKind::PermissionDenied, 2);

        assert!(result.is_ok());
        assert_eq!(renames.len(), 3);
        assert!(removes.is_empty());
    }

    /// Ports eve's "gives up after bounded retries and removes the temp file".
    #[test]
    fn gives_up_after_bounded_retries_and_removes_the_temp_file() {
        let (result, renames, removes) = run(io::ErrorKind::PermissionDenied, u32::MAX);

        let error = result.expect_err("exhausted retries must fail");
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(renames.len(), 8);
        assert_eq!(removes, vec![renames[0].clone()]);
    }

    /// Ports eve's "does not retry failure codes that a repeated rename cannot fix".
    #[test]
    fn does_not_retry_failure_codes_that_a_repeated_rename_cannot_fix() {
        let (result, renames, removes) = run(io::ErrorKind::IsADirectory, 1);

        let error = result.expect_err("a non-transient failure must not be retried");
        assert_eq!(error.kind(), io::ErrorKind::IsADirectory);
        assert_eq!(renames.len(), 1);
        assert_eq!(removes, vec![renames[0].clone()]);
    }
}
