//! Explicit host-mirror path mapping. The caller supplies the authorized mirror capability.
use adam_definitions::{BoxError, sandbox_filesystem::SandboxPathPolicy};
use cap_std::fs::Dir;
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::Arc,
};

const MAX_PATH_BYTES: usize = 64 * 1024;
const MAX_COMPONENT_WORK: usize = 8192;
const MAX_LINKS: usize = 40;

pub struct PiPathMapper {
    host: PathBuf,
    root: Arc<Dir>,
    policy: SandboxPathPolicy,
}
impl PiPathMapper {
    /// The caller binds this lexical host label to an already-authorized directory.
    /// Mapping never opens the label through ambient host authority.
    pub fn new(
        host_work_dir: PathBuf,
        root: Dir,
        policy: SandboxPathPolicy,
    ) -> Result<Self, BoxError> {
        let host = normalize(host_work_dir.to_str().ok_or("host path is not UTF-8")?)?;
        let workspace = normalize(&policy.workspace)?;
        let readable_roots = policy
            .readable_roots
            .iter()
            .map(|root| normalize(root))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            host: host.into(),
            root: Arc::new(root),
            policy: SandboxPathPolicy {
                workspace,
                readable_roots,
            },
        })
    }
    pub fn host_work_dir(&self) -> &Path {
        &self.host
    }
    pub fn sandbox_work_dir(&self) -> &str {
        &self.policy.workspace
    }
    pub fn policy(&self) -> &SandboxPathPolicy {
        &self.policy
    }
    pub fn to_sandbox_path(&self, path: &str) -> Result<String, BoxError> {
        if path.starts_with('/')
            && let Ok(path) = self.assert_sandbox_path(path)
        {
            return Ok(path);
        }
        validate(path)?;
        let host = self.host.to_str().ok_or("host path is not UTF-8")?;
        let target = normalize(&if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("{host}/{path}")
        })?;
        let relative = relative_inside(host, &target)?;
        self.validate_mirror(relative)?;
        Ok(if relative.is_empty() {
            self.policy.workspace.clone()
        } else {
            normalize(&format!("{}/{relative}", self.policy.workspace))?
        })
    }
    pub fn to_readable_sandbox_path(&self, path: &str) -> Result<String, BoxError> {
        if path.starts_with('/')
            && let Ok(path) = self.assert_readable_sandbox_path(path)
        {
            return Ok(path);
        }
        self.to_sandbox_path(path)
    }
    pub fn assert_sandbox_path(&self, path: &str) -> Result<String, BoxError> {
        let path = normalize(path)?;
        relative_inside(&self.policy.workspace, &path)?;
        Ok(path)
    }
    pub fn assert_readable_sandbox_path(&self, path: &str) -> Result<String, BoxError> {
        let path = normalize(path)?;
        if std::iter::once(&self.policy.workspace)
            .chain(self.policy.readable_roots.iter())
            .any(|root| relative_inside(root, &path).is_ok())
        {
            Ok(path)
        } else {
            Err("Pi path escapes the readable roots".into())
        }
    }
    pub fn to_relative_path(&self, path: &str) -> Result<String, BoxError> {
        let target = normalize(&if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("{}/{path}", self.policy.workspace)
        })?;
        let from: Vec<_> = self
            .policy
            .workspace
            .split('/')
            .filter(|s| !s.is_empty())
            .collect();
        let to: Vec<_> = target.split('/').filter(|s| !s.is_empty()).collect();
        let common = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
        let relative = std::iter::repeat_n("..", from.len() - common)
            .chain(to[common..].iter().copied())
            .collect::<Vec<_>>()
            .join("/");
        Ok(if relative.is_empty() {
            ".".into()
        } else {
            relative
        })
    }

    fn validate_mirror(&self, relative: &str) -> Result<(), BoxError> {
        let mut pending = components(relative);
        // A missing suffix has no authority. Retain its depth so a later parent component
        // can resume inspection from the same previously opened directory capability.
        let mut directories = vec![Some(self.root.try_clone()?)];
        let mut links = 0;
        let mut work = 0;
        while let Some(name) = pending.pop_front() {
            work += 1;
            if work > MAX_COMPONENT_WORK {
                return Err("host mirror component limit exceeded".into());
            }
            match name.as_str() {
                "" | "." => continue,
                ".." => {
                    if directories.len() == 1 {
                        return Err("host mirror link escapes root".into());
                    }
                    directories.pop();
                    continue;
                }
                _ => {}
            }
            let Some(dir) = directories.last().and_then(Option::as_ref) else {
                directories.push(None);
                continue;
            };
            let metadata = match dir.symlink_metadata(&name) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    directories.push(None);
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            if metadata.file_type().is_symlink() {
                links += 1;
                if links > MAX_LINKS {
                    return Err("host mirror symlink limit exceeded".into());
                }
                let target = dir.read_link_contents(&name)?;
                let target = target
                    .to_str()
                    .ok_or("host mirror link target is not UTF-8")?;
                validate(target)?;
                let target = if target.starts_with('/') {
                    let host = self.host.to_str().ok_or("host path is not UTF-8")?;
                    // Admit a normalized copy, then traverse the ORIGINAL target order.
                    relative_inside(host, &normalize(target)?)?;
                    let target = relative_inside(host, target)?;
                    directories.truncate(1);
                    target
                } else {
                    target
                };
                let target = components(target);
                if target.len() + pending.len() + work > MAX_COMPONENT_WORK {
                    return Err("host mirror component limit exceeded".into());
                }
                pending = target.into_iter().chain(pending).collect();
            } else if !pending.is_empty() {
                // No-follow EVERY opened component: a concurrent link swap fails closed.
                let parent = dir.try_clone()?.into_std_file();
                let child = cap_primitives::fs::open_dir_nofollow(&parent, Path::new(&name))?;
                directories.push(Some(Dir::from_std_file(child)));
            }
        }
        Ok(())
    }
}

fn validate(path: &str) -> Result<(), BoxError> {
    if path.contains('\0') || path.len() > MAX_PATH_BYTES {
        return Err("Pi path contains NUL or exceeds the path admission limit".into());
    }
    Ok(())
}
fn normalize(path: &str) -> Result<String, BoxError> {
    validate(path)?;
    if !path.starts_with('/') {
        return Err("Pi path must be absolute".into());
    }
    let mut output = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                output.pop();
            }
            _ => output.push(part),
        }
    }
    Ok(format!("/{}", output.join("/")))
}
fn relative_inside<'a>(root: &str, path: &'a str) -> Result<&'a str, BoxError> {
    if path == root {
        Ok("")
    } else if root == "/" {
        Ok(path.trim_start_matches('/'))
    } else {
        path.strip_prefix(root)
            .and_then(|s| s.strip_prefix('/'))
            .ok_or_else(|| "Pi path escapes the workspace".into())
    }
}
fn components(path: &str) -> VecDeque<String> {
    path.split('/')
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}
