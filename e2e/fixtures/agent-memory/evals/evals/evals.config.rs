// Mirrors eve's `evals.config.ts`. eve also binds `judge: { model: e2eJudgeModel() }`, but none of
// this fixture's evals call `t.judge(..)`, so the binding is left out. The model is now eve's
// programmatic, request-aware responder (`agent/agent.rs`, `adam::models::mock_fn`), so evals no
// longer share a positional reply queue and need no serialization.
adam::eval_config! {}
