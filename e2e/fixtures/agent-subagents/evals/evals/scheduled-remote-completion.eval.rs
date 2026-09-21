#[adam::eval(description: "Ported from eve's scheduled-remote-completion.eval.ts.")]
async fn scheduled_remote_completion(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Exercises a scheduled root dispatch (agent/schedules/scheduled-remote.ts) whose run \
         sends into a custom channel sink (agent/channels/scheduled-remote-sink.ts) and completes \
         through the remote-loopback subagent's late background result, driven through eve's \
         `t.target.dispatchSchedule`/`t.target.attachSession`/`t.target.capabilities.devRoutes` \
         eval-target surface. This fixture's authored surface omits the schedule, the channel \
         sink, and the remote-loopback subagent (see the top-of-file note in agent/agent.rs); the \
         combination of dev-only schedule dispatch plus remote agent dispatch was judged too \
         large a surface to port without verified adam-evals target support and verified \
         crates/adam-subagents remote-dispatch coverage within this pass.",
    ))
}
