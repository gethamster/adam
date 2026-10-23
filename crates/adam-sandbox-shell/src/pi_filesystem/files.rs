use std::io::{Read as _, Write as _};

use adam_definitions::sandbox_filesystem::{
    SandboxEditResult, SandboxFileChange, SandboxFileChangeKind, SandboxFileOps, SandboxGrepOptions,
};
use adam_definitions::{BoxError, BoxFuture};
use bytes::Bytes;

use super::{ScopedFiles, nonempty};

impl ScopedFiles {
    fn read(&self, path: &str) -> Result<Bytes, BoxError> {
        let resolved = self.resolve(path, false)?;
        self.check()?;
        let mut file =
            super::io::regular_file(&resolved.root.dir, nonempty(&resolved.relative), false)?;
        let mut content = Vec::new();
        let mut buffer = [0; 65_536];
        loop {
            self.check()?;
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            content.extend_from_slice(&buffer[..count]);
        }
        Ok(content.into())
    }

    fn write(&self, path: &str, content: String) -> Result<SandboxFileChange, BoxError> {
        let resolved = self.resolve(path, true)?;
        self.check()?;
        let kind = match super::io::regular_file(&resolved.root.dir, &resolved.relative, false) {
            Ok(_) => SandboxFileChangeKind::Modify,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                SandboxFileChangeKind::Create
            }
            Err(error) => return Err(error.into()),
        };
        self.check()?;
        if let Some(parent) = resolved.relative.parent() {
            resolved.root.dir.create_dir_all(nonempty(parent))?;
        }
        self.check()?;
        let mut file = super::io::regular_file(&resolved.root.dir, &resolved.relative, true)?;
        for chunk in content.as_bytes().chunks(65_536) {
            self.check()?;
            file.write_all(chunk)?;
        }
        self.check()?;
        file.flush()?;
        let relative =
            std::path::Path::new(&resolved.canonical).strip_prefix(&self.workspace.logical)?;
        Ok(SandboxFileChange {
            kind,
            relative_path: relative.to_str().ok_or("invalid UTF-8 path")?.into(),
            content: content.into(),
        })
    }
}

impl SandboxFileOps for ScopedFiles {
    fn read_buffer(&self, path: String) -> BoxFuture<'_, Result<Bytes, BoxError>> {
        self.blocking(move |scoped| scoped.read(&path))
    }
    fn write_file(
        &self,
        path: String,
        content: String,
    ) -> BoxFuture<'_, Result<SandboxFileChange, BoxError>> {
        self.blocking(move |scoped| scoped.write(&path, content))
    }
    fn edit_file(
        &self,
        path: String,
        old_text: String,
        new_text: String,
    ) -> BoxFuture<'_, Result<SandboxEditResult, BoxError>> {
        self.blocking(move |scoped| {
            let current = scoped.read(&path)?;
            let current = String::from_utf8_lossy(&current);
            if !current.contains(&old_text) {
                return Err(format!("Text to replace was not found in {path}").into());
            }
            let content = current.replacen(&old_text, &new_text, 1);
            let change = scoped.write(&path, content.clone())?;
            Ok(SandboxEditResult { content, change })
        })
    }
    fn list_directory(
        &self,
        path: String,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<String>, BoxError>> {
        self.blocking(move |scoped| scoped.list(&path, limit))
    }
    fn find_files(
        &self,
        pattern: String,
        path: String,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<String>, BoxError>> {
        self.blocking(move |scoped| scoped.find(&pattern, &path, limit))
    }
    fn grep_files(
        &self,
        pattern: String,
        options: SandboxGrepOptions,
    ) -> BoxFuture<'_, Result<String, BoxError>> {
        self.blocking(move |scoped| scoped.grep(&pattern, &options))
    }
}
