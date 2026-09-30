//! Project-scoped GitHub contribution and release-publication operations.
use super::{ReconcileError, ReleasesClient, StatusCode, Value, valid_scope_id};

impl ReleasesClient {
    /// Read imported GitHub contributions, or retry publication without promotion.
    pub async fn synchronization(
        &self,
        tenant_id: &str,
        project_id: &str,
        retry_release_id: Option<&str>,
    ) -> Result<Value, ReconcileError> {
        if !valid_scope_id(tenant_id)
            || !valid_scope_id(project_id)
            || retry_release_id.is_some_and(|id| !valid_scope_id(id))
        {
            return Err(ReconcileError::InvalidReleasesConfig);
        }
        let mut url = self.base.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| ReconcileError::InvalidReleasesConfig)?;
            segments.extend(["v1", "sync"]);
            if let Some(id) = retry_release_id {
                segments.extend([id, "retry"]);
            }
        }
        url.query_pairs_mut()
            .append_pair("tenant_id", tenant_id)
            .append_pair("project_id", project_id);
        let request = if retry_release_id.is_some() {
            self.client.post(url)
        } else {
            self.client.get(url)
        };
        let response = request
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|_| ReconcileError::ReleasesUnavailable)?;
        if !response.status().is_success() {
            return Err(
                if response.status().is_server_error()
                    || response.status() == StatusCode::TOO_MANY_REQUESTS
                {
                    ReconcileError::ReleasesUnavailable
                } else {
                    ReconcileError::ReleasesRejected
                },
            );
        }
        let value: Value = response
            .json()
            .await
            .map_err(|_| ReconcileError::ReleasesInvalidResponse)?;
        if value["schema_version"].as_u64() != Some(1)
            || value["tenant_id"].as_str() != Some(tenant_id)
            || value["project_id"].as_str() != Some(project_id)
        {
            return Err(ReconcileError::ReleasesInvalidResponse);
        }
        Ok(value)
    }
}
