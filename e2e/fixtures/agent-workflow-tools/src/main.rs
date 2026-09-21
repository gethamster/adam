// Shared helper modules for the workflow-tool bodies (`agent/lib/*.ts` in eve). These are plain
// Rust modules, not adam slot files: putting them under `agent/lib/` would require each one to
// export `__adam_default` (adam-discover's `lib/` convention links every file into the module
// tree the same way `tools/`/`channels/` are), so the eve helpers that carry no tool/channel
// identity of their own live here instead and are reached from slot files as `crate::support::*`.
mod support;

adam::main!();
