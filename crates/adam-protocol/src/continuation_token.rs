//! Continuation token helpers (`shared/continuation-token.ts`).

/// Removes the runtime-owned channel namespace from a continuation token.
pub fn to_channel_local_continuation_token(namespaced_token: &str) -> &str {
    match namespaced_token.find(':') {
        Some(index) => &namespaced_token[index + 1..],
        None => namespaced_token,
    }
}

#[cfg(test)]
mod tests {
    /// eve: "removes only the runtime channel namespace", "preserves an unnamespaced token"
    /// (`shared/continuation-token.test.ts`).
    #[test]
    fn strips_the_first_namespace_segment_only() {
        assert_eq!(
            super::to_channel_local_continuation_token("slack:C1:T1"),
            "C1:T1"
        );
        assert_eq!(
            super::to_channel_local_continuation_token("eve:eve:token"),
            "eve:token"
        );
        assert_eq!(super::to_channel_local_continuation_token("token"), "token");
        assert_eq!(super::to_channel_local_continuation_token("bare"), "bare");
        assert_eq!(super::to_channel_local_continuation_token(""), "");
    }
}
