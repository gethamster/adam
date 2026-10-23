//! Optional typed filesystem capability for sandbox consumers. No wire or durable state.

use std::sync::Arc;

use bytes::Bytes;

use crate::context::CancelToken;
use crate::{BoxError, BoxFuture};

/// Workspace writes plus explicitly approved read-only roots, all logical sandbox paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxPathPolicy {
    pub workspace: String,
    pub readable_roots: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxFileChangeKind {
    Create,
    Modify,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxFileChange {
    pub kind: SandboxFileChangeKind,
    pub relative_path: String,
    pub content: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxEditResult {
    pub content: String,
    pub change: SandboxFileChange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxGrepOptions {
    pub path: String,
    pub glob: Option<String>,
    pub ignore_case: bool,
    pub literal: bool,
    pub context: usize,
    pub limit: usize,
}

impl Default for SandboxGrepOptions {
    fn default() -> Self {
        Self {
            path: ".".into(),
            glob: None,
            ignore_case: false,
            literal: false,
            context: 0,
            limit: 100,
        }
    }
}

/// Factory narrows an existing authorized sandbox capability. Implementations must retain
/// scoped root handles and gate every later operation/effect against all supplied tokens.
pub trait SandboxFileSystem: Send + Sync {
    fn restrict(
        &self,
        policy: SandboxPathPolicy,
        abort: Vec<CancelToken>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxFileOps>, BoxError>>;
}

/// Typed paths and entry names are lossless UTF-8; invalid native path bytes must fail before
/// any file access. This capability does not authorize arbitrary shell execution.
pub trait SandboxFileOps: Send + Sync {
    fn read_buffer(&self, path: String) -> BoxFuture<'_, Result<Bytes, BoxError>>;
    fn write_file(
        &self,
        path: String,
        content: String,
    ) -> BoxFuture<'_, Result<SandboxFileChange, BoxError>>;
    fn edit_file(
        &self,
        path: String,
        old_text: String,
        new_text: String,
    ) -> BoxFuture<'_, Result<SandboxEditResult, BoxError>>;
    fn list_directory(
        &self,
        path: String,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<String>, BoxError>>;
    fn find_files(
        &self,
        pattern: String,
        path: String,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<String>, BoxError>>;
    fn grep_files(
        &self,
        pattern: String,
        options: SandboxGrepOptions,
    ) -> BoxFuture<'_, Result<String, BoxError>>;
}
