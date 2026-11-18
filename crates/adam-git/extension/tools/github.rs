pub fn __adam_default() -> adam_definitions::Export {
    adam_definitions::Export::DynamicTools(
        std::sync::Arc::new(crate::native_tools::dynamic_tools()),
    )
}
