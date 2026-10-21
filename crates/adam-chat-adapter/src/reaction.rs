//! Provider reaction ingress and adapter-bound Chat reaction events.
use crate::{Author, Message, Thread};
use serde_json::Value;
/// Provider-normalized input. Adapters set their own registered name, never take it from payload data.
#[derive(Clone, Debug)]
pub struct ReactionInput {
    pub adapter_name: String,
    pub added: bool,
    /// Canonical Chat emoji name (for example `heart` or `thumbs_up`), or an unknown provider glyph.
    pub emoji: String,
    pub raw_emoji: String,
    pub message_id: String,
    pub thread_id: String,
    pub user: Author,
    pub raw: Value,
    pub message: Option<Message>,
}
/// Event delivered to reaction handlers. The thread is rebuilt from the owning registered adapter.
#[derive(Clone, Debug)]
pub struct ReactionEvent {
    pub adapter_name: String,
    pub added: bool,
    pub emoji: String,
    pub raw_emoji: String,
    pub message_id: String,
    pub thread_id: String,
    pub user: Author,
    pub raw: Value,
    pub message: Option<Message>,
    pub thread: Thread,
}

/// A single Unicode emoji grapheme, matching the pinned iMessage tapback validation.
pub fn is_single_emoji(value: &str) -> bool {
    use unicode_segmentation::UnicodeSegmentation;
    static EMOJI: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    value.len() <= 128
        && value.graphemes(true).count() == 1
        && EMOJI
            .get_or_init(|| {
                regex::Regex::new(r"\p{Extended_Pictographic}|\p{Regional_Indicator}")
                    .expect("static emoji property expression")
            })
            .is_match(value)
}
