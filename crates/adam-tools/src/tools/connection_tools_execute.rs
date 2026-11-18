//! Fixed tool execution keeps validation, authentication and nested observations explicit.
use super::{registry, require_connection};
use crate::{
    connection_input::validate_connection_input,
    connection_rank::closest_tool_names,
    connection_result::to_connection_tool_result,
    connections::{ConnectionRegistryAccess, ConnectionToolCall, ConnectionToolError},
};
use adam_context::nested_actions::{NestedToolAction, report_nested_tool_action};
use adam_definitions::{
    authorization::AuthorizationSignal,
    connection::{ConnectionAuthError, ConnectionProtocol},
    context::CancelToken,
    tool::{ToolContext, ToolError, ToolOutcome},
};
use adam_protocol::{JsonObject, JsonValue};
use std::sync::Arc;
use std::time::Duration;

const CONNECTION_CALL_TIMEOUT: Duration = Duration::from_secs(5 * 60);

pub(super) struct ExecuteTarget {
    pub connection: String,
    pub tool: String,
    pub input: JsonObject,
}
pub(super) fn read_target(raw: &JsonValue) -> Option<ExecuteTarget> {
    Some(ExecuteTarget {
        connection: raw.get("connection")?.as_str()?.into(),
        tool: raw.get("tool")?.as_str()?.into(),
        input: raw
            .get("input")
            .and_then(JsonValue::as_object)
            .cloned()
            .unwrap_or_default(),
    })
}
impl ExecuteTarget {
    pub fn qualified_name(&self) -> String {
        format!("{}__{}", self.connection, self.tool)
    }
}
async fn auth_error(
    registry: &dyn ConnectionRegistryAccess,
    name: &str,
    error: ConnectionToolError,
    completed: bool,
) -> Result<ToolOutcome, ToolError> {
    match error {
        ConnectionToolError::Authorization(ConnectionAuthError::Required(required)) => {
            if completed {
                return Err(ToolError::message(format!(
                    "Authorization failed for \"{name}\": the service rejected the token immediately after authorization."
                )));
            }
            match registry.start_authorization(name).await {
                Some(Ok(started)) => Ok(ToolOutcome::Authorization(AuthorizationSignal::new(
                    started.challenges,
                ))),
                Some(Err(error)) => Err(ToolError::Authorization(error)),
                None => Err(ToolError::Authorization(ConnectionAuthError::Required(
                    required,
                ))),
            }
        }
        ConnectionToolError::Authorization(error) => Err(ToolError::Authorization(error)),
        ConnectionToolError::Other(error) => Err(ToolError::Other(error)),
    }
}
pub(super) async fn execute_connection_tool(
    raw: JsonValue,
    ctx: Arc<dyn ToolContext>,
) -> Result<ToolOutcome, ToolError> {
    let target = read_target(&raw).ok_or_else(|| {
        ToolError::InvalidInput(
            "connection_execute requires string `connection` and `tool` values.".into(),
        )
    })?;
    let registry = registry()?;
    let connection = require_connection(registry.as_ref(), &target.connection)?;
    let approval = registry.connection_approval(&target.connection);
    let pin = super::approval::release(ctx.call_id(), &target, &connection, approval.as_ref())?;
    let outcome = run_connection_tool(&target, registry.as_ref(), ctx.as_ref()).await;
    if matches!(outcome, Ok(ToolOutcome::Authorization(_))) {
        super::approval::restore(ctx.call_id(), pin);
    }
    outcome
}

async fn run_connection_tool(
    target: &ExecuteTarget,
    registry: &dyn ConnectionRegistryAccess,
    ctx: &dyn ToolContext,
) -> Result<ToolOutcome, ToolError> {
    let completed = registry
        .complete_pending_authorization(&target.connection)
        .await
        .map_err(ToolError::Authorization)?;
    let tools = match registry.tool_metadata(&target.connection).await {
        Ok(tools) => tools,
        Err(error) => {
            return auth_error(registry, &target.connection, error, completed).await;
        }
    };
    let tool = tools
        .iter()
        .find(|t| t.name == target.tool)
        .ok_or_else(|| {
            let suggestions = closest_tool_names(&target.tool, &tools, 5);
            let hint = if suggestions.is_empty() {
                " Use connection_search to find its tools.".into()
            } else {
                format!(" Closest tools: {}.", suggestions.join(", "))
            };
            ToolError::message(format!(
                "Connection \"{}\" has no tool named \"{}\".{hint}",
                target.connection, target.tool
            ))
        })?;
    // Application-owned keys are absent from the advertised schema. Discard model values
    // before validating it; the connection client resolves the real values only at execution.
    let provided = registry.provided_argument_names(&target.connection);
    let model_input = target
        .input
        .iter()
        .filter(|(key, _)| !provided.contains(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let input =
        validate_connection_input(&target.connection, tool, &JsonValue::Object(model_input))?;
    let report = |output, is_error| {
        report_nested_tool_action(
            ctx.call_id(),
            NestedToolAction {
                input: input.clone(),
                is_error,
                output,
                tool_name: target.qualified_name(),
            },
        )
    };
    let turn = ctx.abort();
    if turn.is_cancelled() {
        return Err(ToolError::Cancelled);
    }
    // The fresh signal can abort this remote call without cancelling its owning turn.
    let abort = CancelToken::any([turn.clone()]);
    let outcome = tokio::select! {
        biased;
        _ = turn.cancelled() => return Err(ToolError::Cancelled),
        result = registry.execute_tool(
            &target.connection,
            &tool.name,
            JsonValue::Object(input.clone()),
            ConnectionToolCall {
                abort: abort.clone(),
                call_id: ctx.call_id().into(),
            },
        ) => result,
        _ = tokio::time::sleep(CONNECTION_CALL_TIMEOUT) => {
            if turn.is_cancelled() {
                return Err(ToolError::Cancelled);
            }
            abort.cancel();
            let error = ToolError::message(format!(
                "\"{}\" did not answer {} within {} minutes. It may still have run, so check before you retry.",
                target.connection, tool.name, CONNECTION_CALL_TIMEOUT.as_secs() / 60,
            ));
            report(JsonValue::String(error.to_string()), true);
            return Err(error);
        }
    };
    let raw = match outcome {
        Ok(raw) => raw,
        Err(error) => {
            if matches!(
                error,
                ConnectionToolError::Authorization(ConnectionAuthError::Required(_))
            ) {
                return auth_error(registry, &target.connection, error, completed).await;
            }
            report(JsonValue::String(error.to_string()), true);
            return auth_error(registry, &target.connection, error, completed).await;
        }
    };
    let protocol = if registry.projects_model_output(&target.connection) {
        ConnectionProtocol::Mcp
    } else {
        ConnectionProtocol::OpenApi
    };
    match to_connection_tool_result(protocol, tool, &raw) {
        Ok(output) => {
            report(output.clone(), false);
            Ok(ToolOutcome::Value(output))
        }
        Err(error) => {
            report(JsonValue::String(error.clone()), true);
            Err(ToolError::message(error))
        }
    }
}
