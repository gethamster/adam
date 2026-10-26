use adam::HookContext;
use adam_protocol::StreamEvent;

adam::hook! {
    "subagent.called": typed,
    "subagent.completed": typed,
    "*": wildcard,
}

async fn typed(event: StreamEvent, ctx: HookContext) -> Result<(), anyhow::Error> {
    crate::support::subagent_hook_audit::record("typed", event, ctx)
}

async fn wildcard(event: StreamEvent, ctx: HookContext) -> Result<(), anyhow::Error> {
    crate::support::subagent_hook_audit::record("wildcard", event, ctx)
}
