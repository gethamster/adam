adam::agent! {
    description: "Look up the current stock price for a given ticker symbol. Pass the ticker symbol you want to look up in the message (e.g. \"AAPL\", \"GOOG\", or \"TSLA\").",
    model: adam::models::mock("hitl-stock-price"),
    model_context_window_tokens: 1_000_000,
    reasoning: "high",
}
