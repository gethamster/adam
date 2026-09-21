use std::collections::HashMap;

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Stock ticker symbol.
    pub ticker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub ticker: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change: Option<f64>,
    #[serde(rename = "changePercent", skip_serializing_if = "Option::is_none")]
    pub change_percent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

struct PriceData {
    price: f64,
    change: f64,
}

fn mock_prices() -> HashMap<&'static str, PriceData> {
    HashMap::from([
        (
            "AAPL",
            PriceData {
                price: 227.34,
                change: 1.25,
            },
        ),
        (
            "GOOG",
            PriceData {
                price: 178.92,
                change: -0.43,
            },
        ),
        (
            "MSFT",
            PriceData {
                price: 442.57,
                change: 2.18,
            },
        ),
        (
            "TSLA",
            PriceData {
                price: 248.91,
                change: -3.67,
            },
        ),
        (
            "AMZN",
            PriceData {
                price: 198.43,
                change: 0.82,
            },
        ),
        (
            "NVDA",
            PriceData {
                price: 131.28,
                change: 4.56,
            },
        ),
    ])
}

/// Get the current stock price for a ticker symbol.
#[adam::tool(approval = "once")]
pub async fn get_stock_price(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    let ticker = input.ticker.to_uppercase();
    let prices = mock_prices();
    Ok(match prices.get(ticker.as_str()) {
        Some(data) => Output {
            ticker: ticker.clone(),
            price: Some(data.price),
            change: Some(data.change),
            change_percent: Some(format!(
                "{}{:.2}%",
                if data.change >= 0.0 { "+" } else { "" },
                (data.change / data.price) * 100.0
            )),
            currency: Some("USD".to_string()),
            error: None,
        },
        None => Output {
            ticker: ticker.clone(),
            price: None,
            change: None,
            change_percent: None,
            currency: None,
            error: Some(format!("No price data available for {ticker}.")),
        },
    })
}
