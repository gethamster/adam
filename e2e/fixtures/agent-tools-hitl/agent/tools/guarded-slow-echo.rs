use adam::prelude::*;

pub const GUARDED_SLOW_ECHO_TOKEN: &str = "guarded-slow-echo-ok-V7K2";

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Any note string.
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub echoed: Option<String>,
    pub token: String,
}

/// Smoke-test fixture gated by HITL approval with a slow side effect. Echoes the note input
/// after a delay. Only call when the user explicitly asks for `guarded-slow-echo`, and call it
/// strictly one call at a time. Never issue a second call before the previous call's result has
/// arrived.
///
/// HITL fixture for <https://github.com/vercel/eve/issues/460>. It is gated by `once()` and
/// deliberately slow. The issue's repro singles out a non-trivial async `execute` as the
/// trigger. The approved call's result must survive the wait before history is rebuilt and
/// replayed.
#[adam::tool(approval = "once")]
pub async fn guarded_slow_echo(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    Ok(Output {
        echoed: input.note,
        token: GUARDED_SLOW_ECHO_TOKEN.to_string(),
    })
}
