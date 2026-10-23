use crate::{NotionAdapter, NotionError};
use serde_json::Value;

impl NotionAdapter {
    #[expect(
        clippy::disallowed_methods,
        reason = "Provider self-event admission is outside durable workflow bodies and uses a monotonic cache clock"
    )]
    pub(crate) fn remember_post(&self, comment: &Value) {
        if let Some(id) = comment["id"]
            .as_str()
            .and_then(|id| crate::normalize_uuid(id).ok())
        {
            let mut recent = self.posted.lock();
            recent.retain(|_, at| at.elapsed() < std::time::Duration::from_secs(300));
            if recent.len() >= 4096 {
                recent.clear();
            }
            recent.insert(id, std::time::Instant::now());
        }
        if let Some(id) = comment["created_by"]["id"]
            .as_str()
            .filter(|id| !id.is_empty())
        {
            let _ = self.bot_id.set(id.into());
        }
    }

    pub(crate) fn is_posted(&self, id: &str) -> bool {
        crate::normalize_uuid(id)
            .ok()
            .and_then(|id| self.posted.lock().get(&id).copied())
            .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(300))
    }

    pub(crate) async fn current_user_id(&self) -> Result<&str, NotionError> {
        if let Some(id) = self.bot_id.get() {
            return Ok(id);
        }
        let _attempt = self.identity_attempt.lock().await;
        if self.bot_id.get().is_none() {
            let data = self.api(http::Method::GET, "/users/me", None, &[]).await?;
            let id = data["id"]
                .as_str()
                .filter(|id| !id.is_empty() && id.len() <= 256)
                .ok_or(NotionError::Response)?;
            let _ = self.bot_id.set(id.into());
        }
        self.bot_id
            .get()
            .map(String::as_str)
            .ok_or(NotionError::Response)
    }
}
