//! Nonblocking regular-file opens: untrusted special-file substitutions cannot trap a worker.
#[cfg(unix)]
use cap_std::fs::OpenOptionsExt as _;
use cap_std::fs::{Dir, File, OpenOptions};
use std::path::Path;

pub(super) fn regular_file(dir: &Dir, path: &Path, writing: bool) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    if writing {
        options.write(true).create(true).truncate(true);
    } else {
        options.read(true);
    }
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = dir.open_with(path, &options)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Pi file operations require a regular file",
        ));
    }
    Ok(file)
}
