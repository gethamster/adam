//! Backing code for `docs/reference/rust-api.md`'s opening worked example.

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub city: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub city: String,
    pub condition: String,
}

/// Get the weather for a city.
#[adam::tool]
pub async fn get_weather(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        city: input.city,
        condition: "Sunny".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_exports() {
        assert!(matches!(__adam_default(), adam::Export::Tool(_)));
    }
}
