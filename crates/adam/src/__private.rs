//! Helpers the authoring macros expand to. Not part of the public API.

use std::sync::Arc;

use adam_definitions::dynamic::{DynamicResolveContext, DynamicResolver};
use adam_definitions::extension::{ExtensionPackage, MountedExtension};
use adam_definitions::hook::{HookContext, HookEventKey, HookHandler};
use adam_definitions::schedule::{ScheduleHandlerArgs, ScheduleRunFn};
use adam_definitions::subagent::HeadersValue;
use adam_definitions::tool::{
    ToModelOutputFn, ToolError, ToolExecuteFn, ToolLabel, ToolModelOutput, ToolOutcome,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, JsonValue, StreamEvent};
use futures::StreamExt;
use indexmap::IndexMap;
use schemars::JsonSchema;
pub use serde_json::json;

pub use adam_definitions::subagent::dynamic_remote_agent_credentials_step_id;
pub use adam_runtime::dynamic_remote_credentials::{
    DynamicRemoteAgentCredentials, DynamicRemoteCredentialsRegistration,
};
pub use inventory;

/// Stamps a hoisted credentials step id on a definition built inside `adam::dynamic!` (eve: the
/// transform's `Object.defineProperty(call, "__eveResolveRemoteAgentCredentials", ..)`).
pub fn with_dynamic_remote_credentials_step_id(
    mut definition: adam_definitions::subagent::RemoteAgentDefinition,
    step_id: String,
) -> adam_definitions::subagent::RemoteAgentDefinition {
    if definition.auth.is_some() || definition.headers.is_some() {
        definition.credentials_step_id = Some(step_id);
    }
    definition
}

/// Deserializes validated tool input.
pub fn parse_tool_input<T: serde::de::DeserializeOwned>(input: JsonValue) -> Result<T, ToolError> {
    serde_json::from_value(input).map_err(|error| ToolError::InvalidInput(error.to_string()))
}

/// Projects any error into a tool error.
pub fn tool_error<E: Into<BoxError> + 'static>(error: E) -> ToolError {
    // An authored body typically returns `anyhow::Error`, and `ctx.require_auth(..)?` /
    // `ctx.get_token(..).await?` travel through it. The typed error must survive the trip:
    // `ToolError::Authorization` is what parks the turn for sign-in, and a stringified copy of
    // it would fail the call instead. `anyhow::Error` boxes to its own opaque wrapper, so it is
    // inspected before the generic conversion.
    use adam_definitions::connection::ConnectionAuthError;
    use std::any::{Any, TypeId};

    if TypeId::of::<E>() == TypeId::of::<anyhow::Error>() {
        let error: Box<dyn Any> = Box::new(error);
        let error = *error
            .downcast::<anyhow::Error>()
            .expect("type id matched anyhow::Error");
        let error = match error.downcast::<ToolError>() {
            Ok(tool) => return tool,
            Err(error) => error,
        };
        return match error.downcast::<ConnectionAuthError>() {
            Ok(auth) => ToolError::Authorization(auth),
            Err(error) => ToolError::Other(error.into()),
        };
    }
    let boxed: BoxError = error.into();
    let boxed = match boxed.downcast::<ToolError>() {
        Ok(tool) => return *tool,
        Err(boxed) => boxed,
    };
    match boxed.downcast::<ConnectionAuthError>() {
        Ok(auth) => ToolError::Authorization(*auth),
        Err(boxed) => ToolError::Other(boxed),
    }
}

/// Wraps a serializable value as the tool outcome.
pub fn value_outcome<T: serde::Serialize>(value: T) -> Result<ToolOutcome, ToolError> {
    Ok(ToolOutcome::Value(
        serde_json::to_value(value).map_err(|error| ToolError::Other(error.into()))?,
    ))
}

/// Wraps a stream of serializable snapshots as the tool outcome.
pub fn stream_outcome<S, T, E>(stream: S) -> Result<ToolOutcome, ToolError>
where
    S: futures::Stream<Item = Result<T, E>> + Send + 'static,
    T: serde::Serialize,
    E: Into<BoxError>,
{
    Ok(ToolOutcome::Stream(Box::pin(stream.map(|item| {
        item.map_err(|error| ToolError::Other(error.into()))
            .and_then(|value| {
                serde_json::to_value(value).map_err(|error| ToolError::Other(error.into()))
            })
    }))))
}

fn schema_object<T: JsonSchema>() -> JsonObject {
    let schema = schemars::schema_for!(T);
    let mut object = match serde_json::to_value(&schema) {
        Ok(JsonValue::Object(object)) => object,
        _ => JsonObject::new(),
    };
    object.shift_remove("$schema");
    object.shift_remove("title");
    object
}

/// The JSON Schema of a tool input type.
pub fn input_schema<T: JsonSchema>() -> JsonObject {
    schema_object::<T>()
}

/// The JSON Schema of a tool output type.
pub fn output_schema<T: JsonSchema>() -> JsonObject {
    schema_object::<T>()
}

/// `{ "type": "object" }` for tools without input.
pub fn empty_object_schema() -> JsonObject {
    let mut object = JsonObject::new();
    object.insert("type".into(), json!("object"));
    object
}

/// A placeholder executor replaced right after construction.
pub fn noop_execute() -> ToolExecuteFn {
    Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) }))
}

/// A start label from a `"Verb {field}"` template over the JSON input.
pub fn template_label(template: &'static str) -> ToolLabel {
    ToolLabel {
        start: Some(Arc::new(move |input| format_template(template, input))),
        ..Default::default()
    }
}

fn format_template(template: &str, input: &JsonValue) -> String {
    let mut out = String::new();
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let after = &rest[start + 1..];
        match after.find('}') {
            Some(end) => {
                let key = &after[..end];
                match input.get(key) {
                    Some(JsonValue::String(text)) => out.push_str(text),
                    Some(JsonValue::Null) | None => {}
                    Some(other) => out.push_str(&other.to_string()),
                }
                rest = &after[end + 1..];
            }
            None => {
                out.push_str(&rest[start..]);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Wraps a `Fn(T) -> ToolModelOutput`-style projection.
pub fn to_model_output<T, F, R>(projection: F) -> ToModelOutputFn
where
    T: serde::de::DeserializeOwned,
    F: Fn(T) -> R + Send + Sync + 'static,
    R: Into<ToolModelOutput>,
{
    let projection = Arc::new(projection);
    Arc::new(move |output| {
        let projection = Arc::clone(&projection);
        Box::pin(async move {
            let typed: T = parse_tool_input(output)?;
            Ok(projection(typed).into())
        })
    })
}

/// Stable durable workflow identity for a workflow tool in `module_path` of crate `package`.
pub fn workflow_id(package: &str, module_path: &str) -> String {
    let slot = module_path
        .split("::")
        .skip_while(|segment| *segment != "__adam_modules")
        .skip(1)
        .collect::<Vec<_>>()
        .join("/");
    let slot = if slot.is_empty() {
        module_path.replace("::", "/")
    } else {
        slot
    };
    format!("workflow//{package}/{slot}//execute")
}

/// `provider_options: { ns: { .. } }` → the typed map.
pub fn provider_options(value: JsonValue) -> std::collections::BTreeMap<String, JsonObject> {
    match value {
        JsonValue::Object(object) => object
            .into_iter()
            .filter_map(|(key, value)| match value {
                JsonValue::Object(inner) => Some((key, inner)),
                _ => None,
            })
            .collect(),
        _ => Default::default(),
    }
}

/// Skill metadata entries in declaration order.
pub fn metadata_map<const N: usize>(entries: [(String, String); N]) -> IndexMap<String, String> {
    entries.into_iter().collect()
}

/// Wraps a schedule handler.
pub fn schedule_run<F, Fut, E>(handler: F) -> ScheduleRunFn
where
    F: Fn(Box<dyn ScheduleHandlerArgs>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), E>> + Send + 'static,
    E: Into<BoxError>,
{
    Arc::new(move |args| {
        let future = handler(args);
        Box::pin(async move { future.await.map_err(Into::into) })
    })
}

/// Validates an authored hook event key.
pub fn hook_event_key(key: &str) -> HookEventKey {
    HookEventKey::parse(key).unwrap_or_else(|| {
        panic!("unknown hook event {key:?}; expected one of the stream event types or \"*\"")
    })
}

/// Wraps a hook handler.
pub fn hook_handler<F, Fut, E>(handler: F) -> HookHandler
where
    F: Fn(StreamEvent, HookContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), E>> + Send + 'static,
    E: Into<BoxError>,
{
    Arc::new(move |event, ctx| {
        let future = handler(event, ctx);
        Box::pin(async move { future.await.map_err(Into::into) })
    })
}

/// Wraps a dynamic resolver handler.
pub fn dynamic_resolver<R, F, Fut, E>(handler: F) -> DynamicResolver<R>
where
    R: Send + 'static,
    F: Fn(JsonValue, DynamicResolveContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<R, E>> + Send + 'static,
    E: Into<BoxError>,
{
    Arc::new(move |event, ctx| {
        let future = handler(event, ctx);
        Box::pin(async move { future.await.map_err(Into::into) })
            as BoxFuture<'static, Result<R, BoxError>>
    })
}

/// Mounts an extension without configuration.
pub fn mount(package: &'static ExtensionPackage) -> MountedExtension {
    MountedExtension {
        package,
        config_json: json!({}),
        config: Arc::new(()),
    }
}

/// Mounts an extension with typed configuration.
pub fn mount_with_config<C>(package: &'static ExtensionPackage, config: C) -> MountedExtension
where
    C: serde::Serialize + std::any::Any + Send + Sync + 'static,
{
    MountedExtension {
        package,
        config_json: serde_json::to_value(&config).unwrap_or_else(|_| json!({})),
        config: Arc::new(config),
    }
}

/// Static headers from a `{ name: value }` literal.
pub fn static_headers(value: JsonValue) -> HeadersValue {
    let map: std::collections::BTreeMap<String, String> = match value {
        JsonValue::Object(object) => object
            .into_iter()
            .map(|(key, value)| match value {
                JsonValue::String(text) => (key, text),
                other => (key, other.to_string()),
            })
            .collect(),
        _ => Default::default(),
    };
    HeadersValue::Static(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_labels() {
        let input = json!({"command": " ls -la ", "n": 3});
        assert_eq!(format_template("Run {command}", &input), "Run ls -la");
        assert_eq!(format_template("Count {n} {missing}", &input), "Count 3");
    }

    #[test]
    fn workflow_ids() {
        assert_eq!(
            workflow_id("weather", "weather::__adam_modules::tools::sleep"),
            "workflow//weather/tools/sleep//execute"
        );
        assert_eq!(
            workflow_id("x", "x::lib::t"),
            "workflow//x/x/lib/t//execute"
        );
    }
}
