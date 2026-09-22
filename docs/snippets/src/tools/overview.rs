//! Backing code for `docs/tools/overview.md`. Each tool lives in its own module here because
//! `#[adam::tool]` expands to a module-scoped `__adam_default()`, and in a real project each of
//! these is its own file under `agent/tools/` — one `__adam_default` per file.

use adam::approval::{always, auto};

/// `agent/tools/get_weather.rs`
pub mod get_weather {
    use adam::prelude::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub city: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub city: String,
        pub condition: String,
        pub temperature_f: f64,
    }

    /// Get the current weather for a city.
    #[adam::tool]
    pub async fn get_weather(
        input: Input,
        _ctx: &dyn ToolContext,
    ) -> Result<Output, anyhow::Error> {
        Ok(Output {
            city: input.city,
            condition: "Sunny".to_string(),
            temperature_f: 72.0,
        })
    }
}

/// `agent/tools/coordinator.rs`: hidden from delegated subagent sessions.
pub mod coordinator {
    use adam::prelude::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub task: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub ok: bool,
    }

    /// Coordinate work that only the top-level root agent should start.
    #[adam::tool(available_in_subagents = false)]
    pub async fn coordinator(
        input: Input,
        _ctx: &dyn ToolContext,
    ) -> Result<Output, anyhow::Error> {
        Ok(Output {
            ok: !input.task.is_empty(),
        })
    }
}

/// `agent/tools/deploy.rs`: a user-facing activity label built from the validated input.
pub mod deploy {
    use adam::prelude::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub project: String,
        pub environment: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub ok: bool,
    }

    fn label(input: &Input) -> String {
        format!("Deploy {} to {}", input.project, input.environment)
    }

    /// Deploy a project to an environment.
    #[adam::tool(label = "label")]
    pub async fn deploy(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
        let _ = label(&input);
        Ok(Output { ok: true })
    }
}

/// `agent/tools/refund_charge.rs`: gated on approval every time it runs.
pub mod refund_charge {
    use adam::prelude::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub charge_id: String,
        pub amount: f64,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub refunded: bool,
    }

    /// Refund a charge.
    #[adam::tool(approval = "always")]
    pub async fn refund_charge(
        input: Input,
        _ctx: &dyn ToolContext,
    ) -> Result<Output, anyhow::Error> {
        let _ = input;
        Ok(Output { refunded: true })
    }
}

/// The same "always" policy built as an expression instead of a string literal.
pub fn always_policy() -> adam::Approval {
    always()
}

/// `auto()` asks an evaluation model to classify the call as clear or caution. Unlike eve's
/// `typesafe-ai/jev` default, adam's `auto()` defaults to the session's own effective model when
/// no `model` is given (`crates/adam-model/src/approval.rs`).
pub fn auto_policy() -> adam::Approval {
    auto(adam::model::AutoApprovalOptions {
        model: None,
        instructions: Some("Review whether this refund needs finance approval.".to_string()),
        clear: Some("The refund can proceed automatically.".to_string()),
        caution: Some("A person must review the refund.".to_string()),
    })
}

/// `agent/tools/search_docs.rs`: input constraints the model sees in the advertised schema and
/// adam enforces before `execute` runs ("When the model sends invalid input").
pub mod search_docs {
    use adam::prelude::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        /// The search query; must contain a non-space character.
        #[schemars(length(min = 1), regex(pattern = r"\S"))]
        pub query: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub hits: Vec<String>,
    }

    /// Search the product documentation.
    #[adam::tool]
    pub async fn search_docs(
        input: Input,
        _ctx: &dyn ToolContext,
    ) -> Result<Output, anyhow::Error> {
        Ok(Output {
            hits: vec![format!("Results for {}", input.query)],
        })
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn constrained_input_schema_carries_min_length_and_pattern() {
        let schema = serde_json::to_value(schemars::schema_for!(super::search_docs::Input))
            .expect("schema serializes");
        let query = &schema["properties"]["query"];
        assert_eq!(query["minLength"], 1);
        assert_eq!(query["pattern"], "\\S");
    }

    use super::*;

    #[test]
    fn tools_export() {
        assert!(matches!(
            get_weather::__adam_default(),
            adam::Export::Tool(_)
        ));
        assert!(matches!(
            coordinator::__adam_default(),
            adam::Export::Tool(_)
        ));
        assert!(matches!(deploy::__adam_default(), adam::Export::Tool(_)));
        assert!(matches!(
            refund_charge::__adam_default(),
            adam::Export::Tool(_)
        ));
    }
}
