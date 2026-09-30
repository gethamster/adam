//! Browser-owned review state. Every mutation retains the checkpoint displayed when requested.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Project {
    pub tenant_id: String,
    pub project_id: String,
    pub display_name: String,
    #[serde(default)]
    pub permissions: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Checkpoint {
    pub commit_sha: String,
    pub validation_id: String,
    pub preview_id: String,
    pub artifact_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionSnapshot {
    pub value: Value,
}
impl SessionSnapshot {
    pub fn from_value(value: Value) -> Result<Self, String> {
        if !value.is_object() {
            return Err("The work status could not be read.".into());
        }
        Ok(Self { value })
    }
    pub fn checkpoint(&self) -> Option<Checkpoint> {
        let run = &self.value["run"];
        let preview = &run["preview"];
        let head = run["head_commit_sha"].as_str()?;
        let pipeline = self.pipeline();
        if pipeline["phase"]
            .as_str()
            .is_some_and(|phase| phase != "succeeded")
            || pipeline["commit_sha"]
                .as_str()
                .is_some_and(|commit| commit != head)
        {
            return None;
        }
        if head.is_empty()
            || run["validated_sha"].as_str() != Some(head)
            || preview["commit_sha"].as_str() != Some(head)
            || preview["stale"].as_bool() != Some(false)
            || !matches!(
                preview["access_state"].as_str(),
                Some("ready" | "available" | "local-loopback")
            )
            || run["preview_error"].as_str().is_some_and(|s| !s.is_empty())
        {
            return None;
        }
        let c = Checkpoint {
            commit_sha: head.into(),
            validation_id: run["validation_id"].as_str()?.into(),
            preview_id: preview["preview_id"].as_str()?.into(),
            artifact_digest: preview["artifact_digest"].as_str()?.into(),
        };
        if [&c.validation_id, &c.preview_id, &c.artifact_digest]
            .iter()
            .any(|s| s.is_empty())
        {
            return None;
        }
        Some(c)
    }
    pub fn pending_feedback(&self) -> bool {
        self.value["run"]["feedback"]
            .as_array()
            .is_some_and(|items| {
                items.iter().any(|f| {
                    f["delivery_state"] == "pending"
                        || f["target_commit_sha"] == self.value["run"]["head_commit_sha"]
                })
            })
    }
    pub fn permitted(&self, action: &str) -> bool {
        self.value["permissions"][action].as_bool() == Some(true)
    }
    pub fn can_accept(&self) -> bool {
        self.permitted("accept")
            && self.value["run"]["state"] == "open"
            && self.checkpoint().is_some()
            && !self.pending_feedback()
    }
    pub fn can_feedback(&self) -> bool {
        self.permitted("feedback")
            && self.value["run"]["state"] == "open"
            && self.checkpoint().is_some()
            && !self.pending_feedback()
    }
    pub fn can_release(&self) -> bool {
        if !self.permitted("release")
            || self.value["run"]["state"] != "open"
            || self.pending_feedback()
            || self.value["main_head"].as_str().is_none()
        {
            return false;
        }
        let Some(c) = self.checkpoint() else {
            return false;
        };
        let a = &self.value["acceptance"];
        a["idempotency_key"].as_str().is_some_and(|s| !s.is_empty())
            && a["commit_sha"] == c.commit_sha
            && a["validation_id"] == c.validation_id
            && a["preview_id"] == c.preview_id
            && a["artifact_digest"] == c.artifact_digest
    }
    pub fn preview_url(&self) -> Option<String> {
        let url = self.value["run"]["preview"]["url"].as_str()?;
        if self.value["run"]["preview"]["access_state"] == "local-loopback" {
            let parsed = url::Url::parse(url).ok()?;
            if parsed.scheme() == "http"
                && parsed.host_str() == Some("127.0.0.1")
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && parsed.port().is_some()
            {
                return Some(parsed.to_string());
            }
        }
        (url.starts_with('/') && !url.starts_with("//") && !url.contains(['\\', '\r', '\n']))
            .then(|| url.into())
    }
    pub fn progress(&self) -> String {
        let run = &self.value["run"];
        if run.is_null() {
            return "Describe the change you want in the conversation.".into();
        }
        if run["state"] == "released" {
            return "Released".into();
        }
        let pipeline = self.pipeline();
        if pipeline["phase"] == "held" {
            return pipeline["error"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|error| {
                    format!("Work is held: {error}. Continue the conversation to resolve it.")
                })
                .unwrap_or_else(|| {
                    "Work is held. Continue the conversation to resolve it.".into()
                });
        }
        if self.pending_feedback() {
            return "Your feedback is being delivered and the revision is in progress.".into();
        }
        if run["preview_error"].as_str().is_some_and(|s| !s.is_empty()) {
            return "The preview needs attention. Continue the conversation to resolve it.".into();
        }
        if let Some(phase) = pipeline["phase"].as_str() {
            let message = match phase {
                "queued" => Some("Your change is queued for preview preparation."),
                "waiting_for_review" | "reviewing" => Some("Your change is being reviewed."),
                "integrating" | "preparing" => Some("Your change is being brought up to date."),
                "validating" => Some("Your change is being validated."),
                "publishing" => Some("Your preview is being built and published."),
                "checkpointing" => Some("The verified preview is being recorded."),
                "publishing_branch" => Some("Your reviewed change is being saved."),
                "superseded" => Some("A newer revision is replacing this work."),
                _ => None,
            };
            if let Some(message) = message {
                return message.into();
            }
        }
        if self.can_release() {
            return "Preview accepted. Release when you are ready.".into();
        }
        if self.checkpoint().is_some() {
            return "Your preview is ready to review.".into();
        }
        "Work is in progress. The preview will appear after validation.".into()
    }
    fn pipeline(&self) -> &Value {
        if self.value["pipeline"].is_object() {
            &self.value["pipeline"]
        } else {
            &self.value["run"]["preview_pipeline"]
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct PendingMutation {
    pub key: String,
    pub kind: String,
    pub body: Value,
}
impl PendingMutation {
    /// Terminal receipts acknowledge this exact operation. Uncertain outcomes retain its key.
    pub fn outcome(&self, snapshot: &SessionSnapshot) -> Option<Result<(), String>> {
        let receipt = snapshot.value["operations"]
            .as_array()?
            .iter()
            .find(|value| value["idempotency_key"] == self.key && value["kind"] == self.kind)?;
        match receipt["state"].as_str()? {
            "succeeded" => Some(Ok(())),
            "rejected" => Some(Err(match receipt["result"]["status"].as_u64() {
                Some(409) => "The preview changed before this request could complete. Review the current preview and try again.",
                Some(403) => "Your project access changed. Check your access before trying again.",
                _ => "This request was rejected. Review the current preview before trying again.",
            }.into())),
            _ => None,
        }
    }
    pub fn from_operation(value: &Value) -> Option<Self> {
        if !matches!(
            value["state"].as_str(),
            Some("pending" | "running" | "unknown")
        ) {
            return None;
        }
        let kind = value["kind"].as_str()?;
        if !matches!(kind, "feedback" | "accept" | "promote") {
            return None;
        }
        let key = value["idempotency_key"].as_str()?;
        let body = value["request"].clone();
        if key.is_empty() || !body.is_object() || body["idempotency_key"] != key {
            return None;
        }
        Some(Self {
            key: key.into(),
            kind: kind.into(),
            body,
        })
    }
    pub fn chat(key: &str, message: &str, session: Option<&str>, steer: bool) -> Self {
        Self {
            key: key.into(),
            kind: "chat".into(),
            body: json!({"message":message,"session_id":session,"turn_policy":if steer{Some("steer")}else{None}}),
        }
    }
    pub fn chat_headers(&self) -> Vec<(String, String)> {
        let mut headers = vec![("X-Adam-Operation".into(), self.key.clone())];
        if self.body["session_id"].is_null() {
            headers.push(("X-Adam-Initial".into(), "1".into()));
        }
        headers
    }
    pub fn review(key: &str, kind: &str, checkpoint: &Checkpoint, message: Option<&str>) -> Self {
        let mut body = serde_json::to_value(checkpoint).expect("checkpoint serializes");
        body["idempotency_key"] = json!(key);
        if let Some(message) = message {
            body["message"] = json!(message);
        }
        Self {
            key: key.into(),
            kind: kind.into(),
            body,
        }
    }
    pub fn promote(key: &str, snapshot: &SessionSnapshot) -> Option<Self> {
        if !snapshot.can_release() {
            return None;
        }
        Some(Self {
            key: key.into(),
            kind: "promote".into(),
            body: json!({"idempotency_key":key,"acceptance_idempotency_key":snapshot.value["acceptance"]["idempotency_key"],"expected_main_head":snapshot.value["main_head"]}),
        })
    }
}
