//! Capability passthrough for the existing bootstrap logging wrapper; never log file content.
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::SandboxLogFn;
use adam_definitions::sandbox_filesystem::*;
use adam_definitions::{BoxError, BoxFuture};
use bytes::Bytes;
use std::sync::Arc;

struct LoggingFactory {
    inner: Arc<dyn SandboxFileSystem>,
    log: Option<SandboxLogFn>,
}
struct LoggingFiles {
    inner: Arc<dyn SandboxFileOps>,
    log: Option<SandboxLogFn>,
}

pub(crate) fn wrap(
    inner: Arc<dyn SandboxFileSystem>,
    log: Option<SandboxLogFn>,
) -> Arc<dyn SandboxFileSystem> {
    Arc::new(LoggingFactory { inner, log })
}

impl SandboxFileSystem for LoggingFactory {
    fn restrict(
        &self,
        policy: SandboxPathPolicy,
        abort: Vec<CancelToken>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxFileOps>, BoxError>> {
        Box::pin(async move {
            let inner = self.inner.restrict(policy, abort).await?;
            Ok(Arc::new(LoggingFiles {
                inner,
                log: self.log.clone(),
            }) as Arc<dyn SandboxFileOps>)
        })
    }
}

impl LoggingFiles {
    fn mutation(&self, method: &str, path: &str) {
        if let Some(log) = &self.log {
            log(&format!(
                "bootstrap {method}: {}",
                crate::logging_session::truncate_one_line(path)
            ));
        }
    }
}

impl SandboxFileOps for LoggingFiles {
    fn read_buffer(&self, path: String) -> BoxFuture<'_, Result<Bytes, BoxError>> {
        self.inner.read_buffer(path)
    }
    fn write_file(
        &self,
        path: String,
        content: String,
    ) -> BoxFuture<'_, Result<SandboxFileChange, BoxError>> {
        self.mutation("write_file", &path);
        self.inner.write_file(path, content)
    }
    fn edit_file(
        &self,
        path: String,
        old: String,
        new: String,
    ) -> BoxFuture<'_, Result<SandboxEditResult, BoxError>> {
        self.mutation("edit_file", &path);
        self.inner.edit_file(path, old, new)
    }
    fn list_directory(
        &self,
        path: String,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<String>, BoxError>> {
        self.inner.list_directory(path, limit)
    }
    fn find_files(
        &self,
        pattern: String,
        path: String,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<String>, BoxError>> {
        self.inner.find_files(pattern, path, limit)
    }
    fn grep_files(
        &self,
        pattern: String,
        options: SandboxGrepOptions,
    ) -> BoxFuture<'_, Result<String, BoxError>> {
        self.inner.grep_files(pattern, options)
    }
}
