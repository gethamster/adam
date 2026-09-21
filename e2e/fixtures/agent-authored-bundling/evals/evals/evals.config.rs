// One eval in this fixture, so concurrency doesn't matter for mock.json ordering the way it does
// in fixtures with many evals sharing one FIFO queue — kept at 1 anyway to match the fixture
// template and because `mock.json` is still authored as a single ordered sequence.
adam::eval_config! {
    max_concurrency: 1,
}
