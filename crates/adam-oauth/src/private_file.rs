//! Owner-only storage for dotenv credentials and OAuth vault keys.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

/// Creates or tightens a vault directory without following its final symlink.
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
            .open(path)?;
        directory.set_permissions(std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    {
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(io::Error::other(
                "vault path must be a directory, not a symlink",
            ));
        }
    }
    Ok(())
}

/// Reads a regular secret file and tightens existing Unix permissions before use.
/// A symlink is never accepted as the secret file.
pub fn read_private_file(path: &Path) -> io::Result<Option<String>> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(not(unix))]
    if let Ok(metadata) = std::fs::symlink_metadata(path)
        && metadata.file_type().is_symlink()
    {
        return Err(io::Error::other("secret file must not be a symlink"));
    }
    let mut file = match options.open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("secret path is not a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(Some(contents))
}

fn temporary_private_file(path: &Path, contents: &[u8]) -> io::Result<std::path::PathBuf> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let temporary = parent.join(format!(".adam-secret-{}", crate::pkce::random_token(24)));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file: File = options.open(&temporary)?;
    let result = file.write_all(contents).and_then(|()| file.sync_all());
    if let Err(error) = result {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    Ok(temporary)
}

/// Atomically replaces a credential file with an owner-only regular file.
/// A preexisting final symlink is replaced rather than followed.
pub fn write_private_file(path: &Path, contents: &[u8]) -> io::Result<()> {
    let temporary = temporary_private_file(path, contents)?;
    let result = std::fs::rename(&temporary, path);
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result
}

/// Loads or atomically creates a vault key, without replacing a concurrent creator's key.
pub fn load_or_create_secret(path: &Path) -> io::Result<String> {
    if let Some(existing) = read_private_file(path)? {
        return nonempty_secret(existing);
    }
    let generated = crate::pkce::random_token(32);
    let temporary = temporary_private_file(path, generated.as_bytes())?;
    // A same-directory hard link publishes the fully written key atomically without clobber.
    let result = std::fs::hard_link(&temporary, path);
    let _ = std::fs::remove_file(&temporary);
    match result {
        Ok(()) => Ok(generated),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => nonempty_secret(
            read_private_file(path)?.ok_or_else(|| io::Error::other("vault key disappeared"))?,
        ),
        Err(error) => Err(error),
    }
}

fn nonempty_secret(contents: String) -> io::Result<String> {
    let secret = contents.trim();
    if secret.is_empty() {
        return Err(io::Error::other("vault key is empty"));
    }
    Ok(secret.to_string())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn credentials_and_existing_vault_storage_are_owner_only() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join(".adam");
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        ensure_private_dir(&dir).unwrap();
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let path = dir.join("oauth.secret");
        let key = load_or_create_secret(&path).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
        assert_eq!(load_or_create_secret(&path).unwrap(), key);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        write_private_file(&path, b"replacement").unwrap();
        assert_eq!(read_private_file(&path).unwrap().unwrap(), "replacement");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn concurrent_creators_keep_one_complete_key() {
        let root = tempfile::tempdir().unwrap();
        let path = std::sync::Arc::new(root.path().join("oauth.secret"));
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    load_or_create_secret(&path).unwrap()
                })
            })
            .collect();
        let keys: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        assert!(keys.iter().all(|key| key == &keys[0]));
        assert_eq!(read_private_file(&path).unwrap().unwrap(), keys[0]);
    }

    #[test]
    fn secret_symlinks_are_not_read_or_followed_by_writes() {
        let root = tempfile::tempdir().unwrap();
        let sentinel = root.path().join("sentinel");
        std::fs::write(&sentinel, b"outside").unwrap();
        let link = root.path().join("secret");
        symlink(&sentinel, &link).unwrap();
        assert!(read_private_file(&link).is_err());
        assert!(load_or_create_secret(&link).is_err());
        write_private_file(&link, b"new").unwrap();
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"outside");
        assert_eq!(std::fs::read(&link).unwrap(), b"new");
        assert!(
            !std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
}
