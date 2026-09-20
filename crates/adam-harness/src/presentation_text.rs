//! `shared/presentation-text.ts`.

pub const MAX_ACTIVITY_TEXT_LENGTH: usize = 500;

/// Normalizes bounded untrusted presentation text before it reaches a renderer.
pub fn normalize_presentation_text(text: &str) -> String {
    let replaced: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let collapsed = replaced.split_whitespace().collect::<Vec<_>>().join(" ");
    // `slice(0, 500)` counts UTF-16 units; adam counts chars, which never cuts a scalar.
    collapsed.chars().take(MAX_ACTIVITY_TEXT_LENGTH).collect()
}
