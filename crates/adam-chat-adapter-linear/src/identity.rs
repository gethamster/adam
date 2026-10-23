use crate::{LinearAdapter, LinearError};
use serde_json::{Value, json};

impl LinearAdapter {
    #[expect(
        clippy::disallowed_methods,
        reason = "Provider self-event admission is outside durable workflow bodies and uses a monotonic cache clock"
    )]
    pub(crate) fn remember_post(&self, comment: &Value) {
        if let Some(id) = comment["id"].as_str() {
            let mut recent = self.posted.lock();
            recent.retain(|_, at| at.elapsed() < std::time::Duration::from_secs(300));
            if recent.len() >= 4096 {
                recent.clear();
            }
            recent.insert(id.to_ascii_lowercase(), std::time::Instant::now());
        }
        if let Some(id) = comment["user"]["id"].as_str().filter(|id| !id.is_empty()) {
            let _ = self.bot_id.set(id.into());
        }
    }

    pub(crate) fn is_posted(&self, id: &str) -> bool {
        self.posted
            .lock()
            .get(&id.to_ascii_lowercase())
            .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(300))
    }

    pub(crate) async fn current_user_id(&self) -> Result<&str, LinearError> {
        if let Some(id) = self.bot_id.get() {
            return Ok(id);
        }
        let _attempt = self.identity_attempt.lock().await;
        if self.bot_id.get().is_none() {
            let data = self
                .graphql("Viewer", "query Viewer { viewer { id } }", json!({}))
                .await?;
            let id = data["viewer"]["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or(LinearError::Response)?;
            crate::types::entity_id(id)?;
            let _ = self.bot_id.set(id.into());
        }
        self.bot_id
            .get()
            .map(String::as_str)
            .ok_or(LinearError::Response)
    }
}
