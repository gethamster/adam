adam::hook! {
    "turn.completed": |_event, _ctx| async move { Ok::<(), anyhow::Error>(()) },
}
