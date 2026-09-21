// Shared helper module for the fixture's own HTTP surface (`petstore.ts` in eve, which sits
// beside `agent/` rather than under it). Putting it under `agent/` would require it to export
// `__adam_default` like every other slot file (adam-discover's `agent/*` convention links every
// file into the module tree the same way `tools/`/`channels/`/`connections/` are), so this plain
// data-and-helper module lives here instead and is reached from slot files as
// `crate::support::petstore::*` (same pattern as `e2e/fixtures/agent-workflow-tools/src/support`).
mod support;

adam::main!();
