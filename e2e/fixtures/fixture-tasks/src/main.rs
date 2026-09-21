// Shared helper modules for the tools/channel bodies (eve's `agent/lib/*.ts`). These are plain
// Rust modules, not adam slot files: putting them under `agent/lib/` would require each one to
// export `__adam_default` (adam-discover's `lib/` convention links every file into the module
// tree the same way `tools/`/`channels/` are), so the eve helpers that carry no tool/channel
// identity of their own live here instead and are reached from slot files as `crate::support::*`
// (the same pattern `e2e/fixtures/agent-workflow-tools/src/support` already established).
mod support;

adam::main!();
