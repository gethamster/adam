//! The root-only `agent_router` workflow tool (eve's `agent/tools/agent.ts`, `import { agentRouter }
//! from "eve/tools/agent-router"`). `adam_tools::tools::agent_router::agent_router()` is adam's
//! built-in equivalent: it marks itself `available_in_subagents: false` internally (eve's
//! `agentRouter()` sets `availableInSubagents: false` in `tools/provided/agent-router.ts`), so the
//! recursive root-copy child invoked below never sees an `agent` tool of its own — the mock model
//! checks exactly that (`request.tools.some((tool) => tool.name === "agent")`).
//!
//! The tool name is path-derived (`tools/agent.rs` -> `agent`), matching eve's `tools/agent.ts`.
//!
//! TODO(adam-session): at runtime this tool currently fails with "agentRouter requires at least
//! one available agent with a description." because `WorkflowBodyContext::agents()`
//! (`crates/adam-session/src/tools/workflow/body.rs`) is a stub returning an empty map, so the
//! reserved `"agent"` root-copy target is invisible to the router. The ported resolver
//! (`adam_subagents::tools::metadata::resolve_workflow_agent_metadata`) exists but is never
//! wired into the workflow tool run. The definition below is the correct, final authoring; only
//! `evals/evals/agent-router.eval.rs` is `t.skip`-ped on that gap.
adam::export!(adam::tools::agent_router::agent_router());
