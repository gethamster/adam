//! `harness/runtime-action-settlement-state.ts`.

use indexmap::IndexMap;

adam_context::context_key!(
    /// Per-call acceptance times ferried through one internal turn step.
    pub static RUNTIME_ACTION_SETTLEMENT_TIMES_KEY: IndexMap<String, u64> = "eve.harness.runtimeActionSettlementTimes"
);
