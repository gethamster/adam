// The `extensions` e2e fixture: a consuming agent that mounts three extension crates
// (gizmo-extension bare, toolkit-extension with bound config plus a directory-mount tool
// override, js-only-extension as a distribution-only JavaScript-equivalent extension) alongside
// its own authored tool and skill.
//
// Port of eve's `e2e/fixtures/extensions/agent/agent.ts`. eve's `agent.ts` builds its mock reply
// programmatically (`e2eAgentConfig({ mock: respond })`, see `mock-responder.ts`), branching on
// `request.lastUserMessage`/`request.toolResults`. adam's mock model has no per-request branching
// (`mock.json` is one ordered, name-scoped queue — see `crates/adam/src/models.rs`), so this
// fixture's `mock.json` instead scripts the exact call sequence every eval drives, in the
// alphabetical discovery order `evals/evals.config.rs`'s `max_concurrency: 1` guarantees.
adam::agent! {
    description: "Mounts gizmo, toolkit and JavaScript-only extensions alongside a local tool and skill.",
    model: e2e_config::e2e_model("extensions"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
    reasoning: "high",
}
