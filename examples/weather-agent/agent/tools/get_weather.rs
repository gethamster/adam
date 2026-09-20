use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// City to look up.
    pub city: String,
    /// Temperature unit; defaults to celsius.
    #[serde(default)]
    pub unit: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub city: String,
    pub temperature: f64,
    pub unit: String,
    pub condition: String,
}

/// Look up the current weather for a city.
#[adam::tool(approval = "once", label = "Weather {city}")]
pub async fn get_weather(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let unit = input.unit.unwrap_or_else(|| "celsius".to_string());
    Ok(Output {
        city: input.city,
        temperature: 21.0,
        unit,
        condition: "sunny".to_string(),
    })
}
