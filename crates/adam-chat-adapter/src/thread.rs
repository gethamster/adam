//! `SerializedThread` and the live `Thread` handle channels operate on (`chat`'s `Thread`,
//! `ThreadImpl`, `SerializedThread`, `ThreadInfo`), used throughout `chatSdkChannel.ts` as
//! `channel.thread`.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::adapter::ChatAdapter;
use crate::message::Message;
use crate::postable::AdapterPostableMessage;

/// Discriminates a serialized thread from arbitrary JSON (`SerializedThread["_type"]`).
pub const SERIALIZED_THREAD_TYPE: &str = "chat:Thread";

/// Where a thread is visible, when the adapter can determine it (`chat`'s `ChannelVisibility`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelVisibility {
    Workspace,
    Private,
    External,
    Unknown,
}

/// Adapter-reported facts about a thread (`chat`'s `ThreadInfo`, returned by
/// `ChatAdapter::fetch_thread`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadInfo {
    pub id: String,
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_visibility: Option<ChannelVisibility>,
    #[serde(default, rename = "isDM", alias = "isDm")]
    pub is_dm: bool,
    #[serde(default)]
    pub metadata: serde_json::Map<String, serde_json::Value>,
}

/// The JSON-durable form of a [`Thread`], round-tripped through `ChatSdkChannelState.thread`
/// exactly as eve's `chatSdkChannel.ts` does (`threadFromState`/`serializeThread`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedThread {
    #[serde(rename = "_type")]
    pub type_marker: String,
    pub adapter_name: String,
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_visibility: Option<ChannelVisibility>,
    pub id: String,
    /// eve's wire key is `isDM` (not the camel-cased `isDm`); `isDm` is still read for state
    /// persisted before the rename.
    #[serde(default, rename = "isDM", alias = "isDm")]
    pub is_dm: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_message: Option<Message>,
}

impl SerializedThread {
    pub fn new(
        adapter_name: impl Into<String>,
        channel_id: impl Into<String>,
        id: impl Into<String>,
    ) -> Self {
        Self {
            type_marker: SERIALIZED_THREAD_TYPE.to_string(),
            adapter_name: adapter_name.into(),
            channel_id: channel_id.into(),
            channel_visibility: None,
            id: id.into(),
            is_dm: false,
            current_message: None,
        }
    }
}

/// A live, adapter-bound thread handle (`chat`'s `Thread`/`ThreadImpl`), the value eve exposes
/// as `channel.thread`.
#[derive(Clone)]
pub struct Thread {
    pub adapter: Arc<dyn ChatAdapter>,
    pub id: String,
    pub channel_id: String,
    pub channel_visibility: Option<ChannelVisibility>,
    pub is_dm: bool,
    pub current_message: Option<Message>,
    pub(crate) owner: Option<crate::restoration::ThreadOwner>,
    pub(crate) streaming_overrides: crate::TextStreamOptions,
    pub(crate) serialized_adapter_name: String,
}

impl Thread {
    pub fn from_serialized(adapter: Arc<dyn ChatAdapter>, serialized: &SerializedThread) -> Self {
        Self {
            serialized_adapter_name: serialized.adapter_name.clone(),
            owner: None,
            streaming_overrides: crate::TextStreamOptions::default(),
            adapter,
            id: serialized.id.clone(),
            channel_id: serialized.channel_id.clone(),
            channel_visibility: serialized.channel_visibility,
            is_dm: serialized.is_dm,
            current_message: serialized.current_message.clone(),
        }
    }

    /// `thread.toJSON()`.
    pub fn to_json(&self) -> SerializedThread {
        SerializedThread {
            type_marker: SERIALIZED_THREAD_TYPE.to_string(),
            adapter_name: self.serialized_adapter_name.clone(),
            channel_id: self.channel_id.clone(),
            channel_visibility: self.channel_visibility,
            id: self.id.clone(),
            is_dm: self.is_dm,
            current_message: self.current_message.clone(),
        }
    }

    /// `thread.post(message)`.
    pub async fn post(
        &self,
        message: impl Into<AdapterPostableMessage>,
    ) -> Result<crate::adapter::RawMessage, BoxError> {
        self.adapter
            .post_message(&self.id, message.into())
            .await
            .map_err(Into::into)
    }

    /// `thread.startTyping(status)`.
    pub async fn start_typing(&self, status: Option<&str>) -> Result<(), BoxError> {
        self.adapter
            .start_typing_with_options(
                &self.id,
                crate::adapter::TypingOptions {
                    status: status.map(str::to_string),
                    message_id: self
                        .current_message
                        .as_ref()
                        .map(|message| message.id.clone())
                        .filter(|id| !id.is_empty()),
                },
            )
            .await
            .map_err(Into::into)
    }

    /// `thread.subscribe()`.
    pub async fn subscribe(&self, state: &dyn crate::state::StateAdapter) -> Result<(), BoxError> {
        state.subscribe(&self.id).await
    }
}

impl std::fmt::Debug for Thread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Thread")
            .field("adapter", &self.adapter.name())
            .field("id", &self.id)
            .field("is_dm", &self.is_dm)
            .finish()
    }
}
