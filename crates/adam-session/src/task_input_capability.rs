//! The task-input capability token (`execution/task-input-capability.ts`).
//!
//! A child parked on HITL is answered through `POST /eve/v1/task-input/:token` without opening a
//! parent turn: the capability narrows one private create-once session token to input delivery
//! only. The route itself lives in `adam-subagents`, which owns remote dispatch.

const OPERATION_TOKEN_PREFIX: &str = "eve:eve:op:";
const TASK_INPUT_TOKEN_PREFIX: &str = "eve:task-input:";

fn is_token_digest(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn read_token_digest<'a>(token: &'a str, prefix: &str) -> Option<&'a str> {
    let digest = token.strip_prefix(prefix)?;
    is_token_digest(digest).then_some(digest)
}

/// Narrows one private create-once session token to task-input delivery only.
pub fn create_task_input_capability_token(operation_token: &str) -> Result<String, String> {
    let Some(digest) = read_token_digest(operation_token, OPERATION_TOKEN_PREFIX) else {
        return Err("Remote task input requires an eve create-once session capability.".into());
    };
    Ok(format!("{TASK_INPUT_TOKEN_PREFIX}{digest}"))
}

/// Resolves a task-input capability to the create-once session hook it may address.
pub fn read_task_input_target_token(capability_token: &str) -> Option<String> {
    read_token_digest(capability_token, TASK_INPUT_TOKEN_PREFIX)
        .map(|digest| format!("{OPERATION_TOKEN_PREFIX}{digest}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_capability_round_trips_to_its_operation_token() {
        let operation = format!("{OPERATION_TOKEN_PREFIX}{}", "a".repeat(32));
        let capability = create_task_input_capability_token(&operation).unwrap();
        assert_eq!(
            read_task_input_target_token(&capability).as_deref(),
            Some(operation.as_str())
        );
    }

    #[test]
    fn a_non_create_once_token_has_no_capability() {
        assert!(create_task_input_capability_token("eve:session:abc").is_err());
    }

    const DIGEST: &str = "0123456789abcdef0123456789abcdef";

    /// eve: "round-trips only an eve create-once session hook".
    #[test]
    fn round_trips_only_an_eve_create_once_session_hook() {
        let capability =
            create_task_input_capability_token(&format!("{OPERATION_TOKEN_PREFIX}{DIGEST}"))
                .expect("capability");
        assert_eq!(capability, format!("{TASK_INPUT_TOKEN_PREFIX}{DIGEST}"));
        assert_eq!(
            read_task_input_target_token(&capability).as_deref(),
            Some(format!("{OPERATION_TOKEN_PREFIX}{DIGEST}").as_str())
        );
    }

    /// eve: "does not mint a task-input capability for %s"
    /// (`eve:session:victim:inbox`, `task:task_1:0123456789abcdef0123456789abcdef`).
    #[test]
    fn does_not_mint_a_task_input_capability_for() {
        for token in [
            "eve:session:victim:inbox",
            "task:task_1:0123456789abcdef0123456789abcdef",
        ] {
            let error = create_task_input_capability_token(token).unwrap_err();
            assert!(
                error.contains("requires an eve create-once session capability"),
                "unexpected error for {token}: {error}"
            );
        }
    }

    /// eve: "rejects malformed task-input capabilities".
    #[test]
    fn rejects_malformed_task_input_capabilities() {
        assert_eq!(
            read_task_input_target_token("eve:task-input:not-a-digest"),
            None
        );
    }
}
