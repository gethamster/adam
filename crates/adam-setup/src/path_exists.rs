//! `setup/path-exists.ts`.

use std::path::Path;

/// Whether anything exists at `path`.
pub async fn path_exists(path: impl AsRef<Path>) -> bool {
    tokio::fs::metadata(path.as_ref()).await.is_ok()
}

/// The blocking form, for pure-sync call sites (ancestor walks in a builder).
pub fn path_exists_sync(path: impl AsRef<Path>) -> bool {
    std::fs::metadata(path.as_ref()).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reports_an_existing_path() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("a");
        std::fs::write(&file, "x").expect("write");
        assert!(path_exists(&file).await);
        assert!(path_exists(dir.path()).await);
    }

    #[tokio::test]
    async fn reports_a_missing_path() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(!path_exists(dir.path().join("missing")).await);
    }
}
