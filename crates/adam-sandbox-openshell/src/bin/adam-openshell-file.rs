//! Scoped file transport for OpenShell workload images. Never follows symlinks.
use rustix::fs::{AtFlags, Mode, OFlags, mkdirat, open, openat, renameat, unlinkat};
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::path::Path;

const LIMIT: u64 = 8 * 1024 * 1024;

fn parent(root: &Path, path: &str, create: bool) -> io::Result<(OwnedFd, String)> {
    let parts: Vec<_> = path.split('/').collect();
    if parts
        .iter()
        .any(|s| s.is_empty() || matches!(*s, "." | "..") || s.contains('\0'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid scoped file path",
        ));
    }
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut dir = open(root, flags, Mode::empty())?;
    for part in &parts[..parts.len() - 1] {
        if create {
            match mkdirat(&dir, *part, Mode::RWXU) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
        }
        dir = openat(&dir, *part, flags, Mode::empty())?;
    }
    Ok((dir, parts[parts.len() - 1].to_owned()))
}

fn run(
    root: &Path,
    action: &str,
    path: &str,
    input: &mut dyn Read,
    output: &mut dyn Write,
) -> io::Result<()> {
    let (dir, leaf) = parent(root, path, action == "write")?;
    match action {
        "read" => {
            let fd = openat(
                &dir,
                leaf.as_str(),
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )?;
            let file = File::from(fd);
            if !file.metadata()?.is_file() {
                return Err(io::Error::other("not a regular file"));
            }
            let mut bytes = Vec::new();
            file.take(LIMIT + 1).read_to_end(&mut bytes)?;
            if bytes.len() as u64 > LIMIT {
                return Err(io::Error::other("file exceeds 8 MiB"));
            }
            output.write_all(&bytes)
        }
        "write" => {
            // Finish receiving bounded input before touching the destination.
            let mut bytes = Vec::new();
            input.take(LIMIT + 1).read_to_end(&mut bytes)?;
            if bytes.len() as u64 > LIMIT {
                return Err(io::Error::other("file exceeds 8 MiB"));
            }
            let temporary = format!(".adam-write-{}", std::process::id());
            let fd = openat(
                &dir,
                temporary.as_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?;
            let result = (|| {
                let mut file = File::from(fd);
                file.write_all(&bytes)?;
                file.sync_all()?;
                // Renaming replaces a leaf symlink itself, never its target.
                renameat(&dir, temporary.as_str(), &dir, leaf.as_str())?;
                File::from(dir.try_clone()?).sync_all()
            })();
            if result.is_err() {
                let _ = unlinkat(&dir, temporary.as_str(), AtFlags::empty());
            }
            result
        }
        "remove" => Ok(unlinkat(&dir, leaf.as_str(), AtFlags::empty())?),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unknown file operation",
        )),
    }
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let result = match args.as_slice() {
        [_, action, path] => run(
            Path::new("/sandbox"),
            action,
            path,
            &mut io::stdin().lock(),
            &mut io::stdout().lock(),
        ),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected operation and relative path",
        )),
    };
    if let Err(error) = result {
        eprintln!("scoped file operation failed: {error}");
        std::process::exit(if error.kind() == io::ErrorKind::NotFound {
            44
        } else {
            1
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn parent_symlinks_cannot_escape_and_leaf_writes_do_not_touch_targets() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        std::fs::write(outside.path().join("secret"), b"private")?;
        symlink(outside.path(), root.path().join("escape"))?;
        for action in ["read", "write", "remove"] {
            assert!(
                run(
                    root.path(),
                    action,
                    "escape/secret",
                    &mut &b"changed"[..],
                    &mut Vec::new()
                )
                .is_err(),
                "{action} followed directory symlink"
            );
        }
        symlink(outside.path().join("secret"), root.path().join("leaf"))?;
        assert!(
            run(
                root.path(),
                "read",
                "leaf",
                &mut io::empty(),
                &mut Vec::new()
            )
            .is_err()
        );
        run(
            root.path(),
            "write",
            "leaf",
            &mut &b"new"[..],
            &mut Vec::new(),
        )?;
        assert_eq!(std::fs::read(outside.path().join("secret"))?, b"private");
        assert_eq!(std::fs::read(root.path().join("leaf"))?, b"new");
        Ok(())
    }

    #[test]
    fn oversized_write_preserves_existing_file() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        std::fs::write(root.path().join("file"), b"original")?;
        assert!(
            run(
                root.path(),
                "write",
                "file",
                &mut io::repeat(0),
                &mut Vec::new()
            )
            .is_err()
        );
        assert_eq!(std::fs::read(root.path().join("file"))?, b"original");
        Ok(())
    }
}
