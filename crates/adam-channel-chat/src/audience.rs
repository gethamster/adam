//! Audience classification and instrumentation metadata for the Chat SDK channel
//! (`public/channels/chat-sdk/audience.ts`).

use adam_channel::audience::AudienceContext;
use adam_chat_adapter::{ChannelVisibility, SerializedThread};
use adam_protocol::ChannelAudience;

use crate::channel::ChatSdkChannelState;

/// `chatSdkInstrumentationMetadata(state)`.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatSdkInstrumentationMetadata {
    pub adapter_name: Option<String>,
    pub channel_id: Option<String>,
    #[serde(rename = "isDM")]
    pub is_dm: Option<bool>,
    pub thread_id: Option<String>,
}

pub fn chat_sdk_instrumentation_metadata(
    state: &ChatSdkChannelState,
) -> ChatSdkInstrumentationMetadata {
    ChatSdkInstrumentationMetadata {
        adapter_name: state.thread.as_ref().map(|t| t.adapter_name.clone()),
        channel_id: state.thread.as_ref().map(|t| t.channel_id.clone()),
        is_dm: state.thread.as_ref().map(|t| t.is_dm),
        thread_id: state.thread.as_ref().map(|t| t.id.clone()),
    }
}

/// `chatSdkAudience(thread)`.
pub fn chat_sdk_audience(thread: Option<&SerializedThread>) -> ChannelAudience {
    let Some(thread) = thread else {
        return ChannelAudience::Unknown;
    };
    if thread.is_dm {
        return ChannelAudience::Private;
    }
    match thread.channel_visibility {
        Some(ChannelVisibility::Workspace) => ChannelAudience::Public,
        Some(ChannelVisibility::Private) | Some(ChannelVisibility::External) => {
            ChannelAudience::Private
        }
        Some(ChannelVisibility::Unknown) | None => ChannelAudience::Unknown,
    }
}

/// `chatSdkInstrumentation.audience`.
pub fn chat_sdk_classify_audience(input: &AudienceContext) -> ChannelAudience {
    let thread = input
        .state
        .as_ref()
        .and_then(|state| state.get("thread"))
        .cloned()
        .and_then(|value| serde_json::from_value::<Option<SerializedThread>>(value).ok())
        .flatten();
    chat_sdk_audience(thread.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn thread(is_dm: bool, visibility: Option<ChannelVisibility>) -> SerializedThread {
        let mut thread = SerializedThread::new("test", "C01", "test:C01:1");
        thread.is_dm = is_dm;
        thread.channel_visibility = visibility;
        thread
    }

    #[test]
    fn classifies_by_dm_then_visibility() {
        assert_eq!(chat_sdk_audience(None), ChannelAudience::Unknown);
        assert_eq!(
            chat_sdk_audience(Some(&thread(true, None))),
            ChannelAudience::Private
        );
        assert_eq!(
            chat_sdk_audience(Some(&thread(false, Some(ChannelVisibility::Workspace)))),
            ChannelAudience::Public
        );
        assert_eq!(
            chat_sdk_audience(Some(&thread(false, Some(ChannelVisibility::Private)))),
            ChannelAudience::Private
        );
        assert_eq!(
            chat_sdk_audience(Some(&thread(false, None))),
            ChannelAudience::Unknown
        );
    }
}
