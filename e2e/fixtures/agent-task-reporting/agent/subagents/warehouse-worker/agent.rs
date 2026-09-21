adam::agent! {
    description: "Nested specialist contacted by warehouse_lookup to find the third entry's inventory item. The checklist coordinator assigns all entries through agent instead.",
    model: adam::models::mock("task-reporting-warehouse-worker"),
    model_context_window_tokens: 1_000_000,
}
