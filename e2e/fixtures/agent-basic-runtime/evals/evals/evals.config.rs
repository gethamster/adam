// eve's evals.config.ts also sets a judge model, but none of this fixture's *.eval.ts files call
// `t.judge(...)`, so per the common brief's guidance the judge binding is left out here rather
// than invented for nobody. eve's evals.config.ts also registers a custom `evalLifecycleReporter`
// (evals/reporter.ts) that validates the reporter lifecycle and W3C trace-context shape; adam-evals
// exposes an equivalent `EvalReporter` trait (crates/adam-evals/src/runner/reporters/types.rs) but
// wiring a same-crate reporter module through the generated `evals.config.rs` include boundary was
// left for time — see the fixture's final report.
adam::eval_config! {}
