// A judge model is not required by either retained eval; both assert on structured events, not
// judged text. `max_concurrency: 1` keeps the two evals sequential so they can share the root
// agent's single ordered `mock.json` queue deterministically (the fixture has one `agent.rs`, so
// its one mock model instance serves both evals in file order).
adam::eval_config! {
    max_concurrency: 1,
}
