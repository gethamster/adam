use crate::{NotionAdapter, NotionError};
use http::Method;
use serde_json::Value;

pub const NOTION_VERSION: &str = "2026-03-11";

impl NotionAdapter {
    pub(crate) async fn api(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        query: &[(&str, String)],
    ) -> Result<Value, NotionError> {
        // Paths are built exclusively from fixed segments and normalized UUIDs.
        if !path.starts_with('/') || path.contains(['?', '#', '\\']) || path.contains("..") {
            return Err(NotionError::InvalidId);
        }
        let url = self
            .base
            .join(path.trim_start_matches('/'))
            .map_err(|_| NotionError::Configuration)?;
        if url.origin() != self.base.origin() || !url.path().starts_with(self.base.path()) {
            return Err(NotionError::Configuration);
        }
        let mut request = self
            .client
            .request(method, url)
            .bearer_auth(&self.config.token)
            .header("notion-version", NOTION_VERSION)
            .query(query);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let mut response = request.send().await.map_err(|_| NotionError::Transport)?;
        let status = response.status();
        if status.as_u16() == 429 {
            return Err(NotionError::RateLimited);
        }
        if !status.is_success() {
            return Err(NotionError::Api(status.as_u16()));
        }
        if response
            .content_length()
            .is_some_and(|size| size > 4 * 1024 * 1024)
        {
            return Err(NotionError::Response);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| NotionError::Transport)? {
            if chunk.len() > (4 * 1024 * 1024usize).saturating_sub(bytes.len()) {
                return Err(NotionError::Response);
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&bytes).map_err(|_| NotionError::Response)
    }

    pub(crate) async fn retrieve_comment(&self, id: &str) -> Result<Option<Value>, NotionError> {
        let id = crate::normalize_uuid(id)?;
        match self
            .api(Method::GET, &format!("/comments/{id}"), None, &[])
            .await
        {
            Ok(comment) if comment.is_object() => Ok(Some(comment)),
            Ok(_) => Err(NotionError::Response),
            Err(NotionError::Api(404)) => Ok(None),
            Err(error) => Err(error),
        }
    }
}
