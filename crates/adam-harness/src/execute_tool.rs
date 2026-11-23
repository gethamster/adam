//! Unified harness-owned tool definition (`harness/execute-tool.ts`) and the prepared behavior
//! types the runtime stamps on it (`tools/behavior.ts`, prepared half).

use std::sync::Arc;

use adam_definitions::approval::Approval;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{
    RequestInputKind, ToolAvailabilityCondition, ToolError, ToolLabel, ToolOutcome,
    ToolPresentation, WebSearchProvider,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, JsonValue, ModelMessage};
use serde::{Deserialize, Serialize};

/// Grouped durable workflow metadata for one prepared harness tool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedRuntimeWorkflowTask {
    /// Runtime graph id of the agent definition this tool delegates to; absent for authored
    /// workflow tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Registered workflow definition to execute.
    pub workflow_id: String,
}

/// Concrete dispatch identity prepared before a tool reaches the harness.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum PreparedDispatchTarget {
    RemoteAgentCall {
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "remoteAgentName")]
        remote_agent_name: String,
    },
    SelfAgentCall {
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "subagentName")]
        subagent_name: String,
    },
    SubagentCall {
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "subagentName")]
        subagent_name: String,
    },
    TaskCancel,
    TaskWait,
    WorkflowToolCall {
        #[serde(rename = "workflowId")]
        workflow_id: String,
    },
}

/// Runtime-prepared handling consumed by the harness and execution boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum PreparedToolHandling {
    Inline {
        #[serde(rename = "completionOnAbortMs")]
        completion_on_abort_ms: u32,
    },
    Dispatch {
        target: PreparedDispatchTarget,
    },
    ProviderTool {
        provider: WebSearchProvider,
    },
    RequestInput {
        request: RequestInputKind,
    },
}

/// Runtime-prepared behavior carried by one harness-visible tool.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedToolBehavior {
    pub availability: Vec<ToolAvailabilityCondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handling: Option<PreparedToolHandling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<ToolPresentation>,
}

impl PreparedToolBehavior {
    pub fn has_availability(&self, condition: ToolAvailabilityCondition) -> bool {
        self.availability.contains(&condition)
    }
}

/// Runtime-owned action metadata attached to one harness-visible tool.
///
/// `TaskControl` marks `task_cancel`: it carries no child address of its own; the dispatch step
/// resolves targets through the session task index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum HarnessRuntimeActionDefinition {
    TaskControl,
}

/// Framework action a tool projects into instead of a plain tool call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FrameworkAction {
    LoadSkill,
}

/// `execution: "background"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolExecutionMode {
    Background,
}

/// Options passed to a harness tool's `execute` (the AI SDK `ToolExecuteOptions`).
#[derive(Clone, Debug)]
pub struct ToolExecuteOptions {
    pub tool_call_id: String,
    pub abort: CancelToken,
    /// Private native completion acknowledgement, supplied only after durable admission.
    pub completion_lease: Option<Arc<dyn adam_definitions::tool::ToolCompletionLease>>,
    /// Model-visible messages of the current step, up to the tool call.
    pub messages: Vec<ModelMessage>,
}

/// Executes one harness tool: the raw value, a stream of preliminary snapshots, or an
/// authorization signal.
pub type HarnessExecuteFn = Arc<
    dyn Fn(JsonValue, ToolExecuteOptions) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
/// Substitutes the JSON input a workflow body receives.
pub type ExecuteInputFn = Arc<dyn Fn(&JsonValue) -> JsonValue + Send + Sync>;
/// Derives the input-scoped approval key.
pub type HarnessApprovalKeyFn = Arc<dyn Fn(&JsonObject) -> Result<String, BoxError> + Send + Sync>;
/// Projects a tool output into the model-facing value (validated later by
/// `normalize_tool_model_output`).
pub type HarnessToModelOutputFn =
    Arc<dyn Fn(JsonValue) -> BoxFuture<'static, Result<JsonValue, BoxError>> + Send + Sync>;

/// Unified harness-owned tool definition.
#[derive(Clone)]
pub struct HarnessToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: JsonObject,
    pub output_schema: Option<JsonObject>,
    pub available_in_subagents: Option<bool>,
    pub label: Option<ToolLabel>,
    pub approval: Option<Approval>,
    /// Projects an agent policy onto the resource inside a framework wrapper.
    pub approval_target: Option<adam_definitions::approval::ApprovalTarget>,
    pub approval_key: Option<HarnessApprovalKeyFn>,
    pub behavior: Option<PreparedToolBehavior>,
    pub execute: Option<HarnessExecuteFn>,
    /// Optional JSON input substituted when this tool starts its workflow body.
    pub execute_input: Option<ExecuteInputFn>,
    pub execution: Option<ToolExecutionMode>,
    pub framework_action: Option<FrameworkAction>,
    /// Selected agent definition's runtime graph id; absent for authored workflow tools.
    pub node_id: Option<String>,
    /// Advertise only to the root session (the injected `agent` self-delegation tool).
    pub root_only: Option<bool>,
    pub runtime_action: Option<HarnessRuntimeActionDefinition>,
    pub to_model_output: Option<HarnessToModelOutputFn>,
    /// Present when this tool starts an associated durable workflow.
    pub workflow_id: Option<String>,
}

/// Validates a tool call's arguments against the tool's advertised `inputSchema` (JSON Schema),
/// mirroring the AI SDK's `parseToolCall` step that eve's harness relies on: the model's tool
/// call is parsed against the tool's `inputSchema` (`safeParseJSON({ text, schema })`, zod's
/// `safeParse` for eve's zod schemas) and a failed parse throws `InvalidToolInputError`, which
/// marks the call `invalid` so it never reaches `execute`, never becomes an `action.requested`
/// / `action.result` (eve `harness/emission.ts` `emitToolCall` / `case "tool-error"`), and is
/// answered with a synthesized `tool-error` the model sees on its next step. adam tools carry a
/// plain JSON Schema rather than a zod schema, so this stage enforces the same structural
/// constraints (`type`, `required`, `pattern`, `minLength`, ...) with the `jsonschema` crate.
///
/// Returns `None` when the input satisfies the schema, or `Some(message)` otherwise, where
/// `message` is the full AI SDK error text (see [`invalid_tool_input_message`]). An empty schema
/// (`{}`, the default for tools that declare no constraints) and a schema that does not compile
/// never reject: there is nothing enforceable, just as the AI SDK skips validation for a schema
/// without a `validate` function.
pub fn validate_tool_input_schema(
    tool_name: &str,
    schema: &JsonObject,
    input: &JsonValue,
) -> Option<String> {
    if schema.is_empty() {
        return None;
    }
    let schema_value = JsonValue::Object(schema.clone());
    let validator = jsonschema::validator_for(&schema_value).ok()?;
    let issues: Vec<JsonValue> = validator
        .iter_errors(input)
        .map(|error| {
            let path: Vec<JsonValue> = error
                .instance_path()
                .segments()
                .map(|segment| match segment {
                    jsonschema::paths::LocationSegment::Property(name) => {
                        JsonValue::String(name.into_owned())
                    }
                    jsonschema::paths::LocationSegment::Index(index) => JsonValue::from(index),
                })
                .collect();
            serde_json::json!({ "path": path, "message": error.to_string() })
        })
        .collect();
    if issues.is_empty() {
        return None;
    }
    let cause = serde_json::to_string_pretty(&issues).unwrap_or_default();
    Some(invalid_tool_input_message(tool_name, input, &cause))
}

/// Standalone calls reject an invalid compiled schema before invoking an executor. Ordinary
/// model-call schema behavior stays unchanged.
pub fn validate_standalone_tool_input_schema(
    tool_name: &str,
    schema: &JsonObject,
    input: &JsonValue,
) -> Result<Option<String>, crate::HarnessError> {
    jsonschema::validator_for(&JsonValue::Object(schema.clone()))
        .map_err(|_| crate::HarnessError::message("The compiled tool input schema is invalid."))?;
    Ok(validate_tool_input_schema(tool_name, schema, input))
}

/// The text of the `tool-error` the AI SDK synthesizes for a schema-invalid tool call, which is
/// what eve's model sees as the `error-text` tool result on its next step:
/// `getErrorMessage(new InvalidToolInputError({ toolName, cause: TypeValidationError }))`, i.e.
/// `Error.prototype.toString()` of the outer error (`"<name>: <message>"`) whose message embeds
/// the `TypeValidationError`'s own `toString()`. `cause` stands in for zod's issue list (a
/// pretty-printed JSON array of `{ path, message }` issues, like `ZodError.message`).
pub fn invalid_tool_input_message(tool_name: &str, input: &JsonValue, cause: &str) -> String {
    let value = serde_json::to_string(input).unwrap_or_default();
    format!(
        "AI_InvalidToolInputError: Invalid input for tool {tool_name}: \
         AI_TypeValidationError: Type validation failed: Value: {value}.\n\
         Error message: {cause}"
    )
}

/// The text of the `tool-error` the AI SDK synthesizes for a call to a tool the model was not
/// given: `getErrorMessage(new NoSuchToolError({ toolName, availableTools: Object.keys(tools) }))`
/// (ai v7 `error/no-such-tool-error.ts`, thrown by `parseToolCall`'s `doParseToolCall`). eve
/// always hands `ToolLoopAgent` a tools object, so the SDK's `No tools are available.` branch
/// (`tools == null`) never applies and an empty tool set lists nothing.
pub fn no_such_tool_message<'a>(
    tool_name: &str,
    available_tools: impl IntoIterator<Item = &'a str>,
) -> String {
    let available: Vec<&str> = available_tools.into_iter().collect();
    format!(
        "AI_NoSuchToolError: Model tried to call unavailable tool '{tool_name}'. \
         Available tools: {}.",
        available.join(", ")
    )
}

/// The text of the `tool-error` the AI SDK synthesizes when a tool call's argument text is not
/// JSON: `InvalidToolInputError` wrapping provider-utils' `JSONParseError`, whose cause is the
/// `SyntaxError` `JSON.parse` threw (`safeParseJSON` → `secureJsonParse`). The `SyntaxError`
/// message is V8's, reproduced by [`js_json_parse_error_message`]; `fallback` (the model layer's
/// own parse error) is used only for text V8 would accept but serde rejects (e.g. `1e400`).
pub fn invalid_tool_input_json_message(tool_name: &str, text: &str, fallback: &str) -> String {
    let syntax_error = js_json_parse_error_message(text).unwrap_or_else(|| fallback.to_string());
    format!(
        "AI_InvalidToolInputError: Invalid input for tool {tool_name}: \
         AI_JSONParseError: JSON parsing failed: Text: {text}.\n\
         Error message: SyntaxError: {syntax_error}"
    )
}

/// The message of the `SyntaxError` V8's `JSON.parse(text)` throws (Node 22+ wording, with the
/// `(line N column M)` suffix), or `None` when V8 would parse `text`. Positions and context
/// excerpts are in UTF-16 code units, as in V8 (`json-parser.cc` `ReportUnexpectedToken`).
pub fn js_json_parse_error_message(text: &str) -> Option<String> {
    let units: Vec<u16> = text.encode_utf16().collect();
    let mut scanner = JsJsonScanner {
        units: &units,
        pos: 0,
    };
    let error = match scanner.parse_value() {
        Ok(()) => {
            scanner.skip_whitespace();
            if scanner.pos == units.len() {
                return None;
            }
            JsJsonError::At(JsJsonErrorKind::NonWhitespaceAfterJson, scanner.pos)
        }
        Err(error) => error,
    };
    Some(scanner.describe(text, error))
}

/// V8 `JsonParser` context window: excerpts show up to 10 units either side of the offending
/// token, and sources shorter than 21 units are quoted whole.
const JS_JSON_MAX_CONTEXT: usize = 10;
const JS_JSON_MIN_SOURCE_FOR_CONTEXT: usize = JS_JSON_MAX_CONTEXT * 2 + 1;

#[derive(Clone, Copy)]
enum JsJsonErrorKind {
    UnexpectedNumber,
    ExpectedPropNameOrRBrace,
    ExpectedCommaOrRBrace,
    ExpectedDoubleQuotedPropertyName,
    ExpectedColonAfterPropertyName,
    ExpectedCommaOrRBrack,
    UnterminatedString,
    BadControlCharacter,
    BadEscapedCharacter,
    BadUnicodeEscape,
    NoNumberAfterMinusSign,
    ExponentPartMissingNumber,
    UnterminatedFractionalNumber,
    NonWhitespaceAfterJson,
}

enum JsJsonError {
    /// `Unexpected end of JSON input`.
    EndOfInput,
    /// `Unexpected token 'c', "<source or excerpt>" is not valid JSON` at a unit offset.
    UnexpectedToken(usize),
    /// A positioned message: `<text> in JSON at position N (line L column C)`.
    At(JsJsonErrorKind, usize),
}

struct JsJsonScanner<'a> {
    units: &'a [u16],
    pos: usize,
}

impl JsJsonScanner<'_> {
    fn peek(&self) -> Option<u16> {
        self.units.get(self.pos).copied()
    }

    fn skip_whitespace(&mut self) {
        while matches!(self.peek(), Some(0x20 | 0x09 | 0x0A | 0x0D)) {
            self.pos += 1;
        }
    }

    fn is_digit(unit: Option<u16>) -> bool {
        matches!(unit, Some(u) if (u16::from(b'0')..=u16::from(b'9')).contains(&u))
    }

    fn parse_value(&mut self) -> Result<(), JsJsonError> {
        self.skip_whitespace();
        match self.peek() {
            None => Err(JsJsonError::EndOfInput),
            Some(0x22) => self.parse_string(),
            Some(0x7B) => self.parse_object(),
            Some(0x5B) => self.parse_array(),
            Some(0x2D) => self.parse_number(),
            unit if Self::is_digit(unit) => self.parse_number(),
            Some(0x74) => self.parse_literal("true"),
            Some(0x66) => self.parse_literal("false"),
            Some(0x6E) => self.parse_literal("null"),
            Some(_) => Err(JsJsonError::UnexpectedToken(self.pos)),
        }
    }

    fn parse_literal(&mut self, literal: &str) -> Result<(), JsJsonError> {
        for expected in literal.encode_utf16() {
            match self.peek() {
                None => return Err(JsJsonError::EndOfInput),
                Some(unit) if unit == expected => self.pos += 1,
                Some(_) => return Err(JsJsonError::UnexpectedToken(self.pos)),
            }
        }
        Ok(())
    }

    fn parse_string(&mut self) -> Result<(), JsJsonError> {
        self.pos += 1;
        loop {
            match self.peek() {
                None => {
                    return Err(JsJsonError::At(
                        JsJsonErrorKind::UnterminatedString,
                        self.pos,
                    ));
                }
                Some(0x22) => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(0x5C) => {
                    self.pos += 1;
                    match self.peek() {
                        None => return Err(JsJsonError::EndOfInput),
                        Some(0x22 | 0x5C | 0x2F | 0x62 | 0x66 | 0x6E | 0x72 | 0x74) => {
                            self.pos += 1;
                        }
                        Some(0x75) => {
                            self.pos += 1;
                            for _ in 0..4 {
                                match self.peek() {
                                    Some(unit)
                                        if char::from_u32(u32::from(unit))
                                            .is_some_and(|c| c.is_ascii_hexdigit()) =>
                                    {
                                        self.pos += 1;
                                    }
                                    _ => {
                                        return Err(JsJsonError::At(
                                            JsJsonErrorKind::BadUnicodeEscape,
                                            self.pos,
                                        ));
                                    }
                                }
                            }
                        }
                        Some(_) => {
                            return Err(JsJsonError::At(
                                JsJsonErrorKind::BadEscapedCharacter,
                                self.pos,
                            ));
                        }
                    }
                }
                Some(unit) if unit < 0x20 => {
                    return Err(JsJsonError::At(
                        JsJsonErrorKind::BadControlCharacter,
                        self.pos,
                    ));
                }
                Some(_) => self.pos += 1,
            }
        }
    }

    fn skip_digits(&mut self) {
        while Self::is_digit(self.peek()) {
            self.pos += 1;
        }
    }

    fn parse_number(&mut self) -> Result<(), JsJsonError> {
        if self.peek() == Some(0x2D) {
            self.pos += 1;
            if !Self::is_digit(self.peek()) {
                return Err(JsJsonError::At(
                    JsJsonErrorKind::NoNumberAfterMinusSign,
                    self.pos,
                ));
            }
        }
        if self.peek() == Some(0x30) {
            self.pos += 1;
            if Self::is_digit(self.peek()) {
                return Err(JsJsonError::At(JsJsonErrorKind::UnexpectedNumber, self.pos));
            }
        } else {
            self.skip_digits();
        }
        if self.peek() == Some(0x2E) {
            self.pos += 1;
            if !Self::is_digit(self.peek()) {
                return Err(JsJsonError::At(
                    JsJsonErrorKind::UnterminatedFractionalNumber,
                    self.pos,
                ));
            }
            self.skip_digits();
        }
        if matches!(self.peek(), Some(0x65 | 0x45)) {
            self.pos += 1;
            if matches!(self.peek(), Some(0x2B | 0x2D)) {
                self.pos += 1;
            }
            if !Self::is_digit(self.peek()) {
                return Err(JsJsonError::At(
                    JsJsonErrorKind::ExponentPartMissingNumber,
                    self.pos,
                ));
            }
            self.skip_digits();
        }
        Ok(())
    }

    fn parse_object(&mut self) -> Result<(), JsJsonError> {
        self.pos += 1;
        self.skip_whitespace();
        match self.peek() {
            Some(0x7D) => {
                self.pos += 1;
                return Ok(());
            }
            Some(0x22) => {}
            _ => {
                return Err(JsJsonError::At(
                    JsJsonErrorKind::ExpectedPropNameOrRBrace,
                    self.pos,
                ));
            }
        }
        loop {
            self.parse_string()?;
            self.skip_whitespace();
            if self.peek() != Some(0x3A) {
                return Err(JsJsonError::At(
                    JsJsonErrorKind::ExpectedColonAfterPropertyName,
                    self.pos,
                ));
            }
            self.pos += 1;
            self.parse_value()?;
            self.skip_whitespace();
            match self.peek() {
                Some(0x2C) => {
                    self.pos += 1;
                    self.skip_whitespace();
                    if self.peek() != Some(0x22) {
                        return Err(JsJsonError::At(
                            JsJsonErrorKind::ExpectedDoubleQuotedPropertyName,
                            self.pos,
                        ));
                    }
                }
                Some(0x7D) => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => {
                    return Err(JsJsonError::At(
                        JsJsonErrorKind::ExpectedCommaOrRBrace,
                        self.pos,
                    ));
                }
            }
        }
    }

    fn parse_array(&mut self) -> Result<(), JsJsonError> {
        self.pos += 1;
        self.skip_whitespace();
        if self.peek() == Some(0x5D) {
            self.pos += 1;
            return Ok(());
        }
        loop {
            self.parse_value()?;
            self.skip_whitespace();
            match self.peek() {
                Some(0x2C) => self.pos += 1,
                Some(0x5D) => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => {
                    return Err(JsJsonError::At(
                        JsJsonErrorKind::ExpectedCommaOrRBrack,
                        self.pos,
                    ));
                }
            }
        }
    }

    /// V8 `CalculateFileLocation`: 1-based line and column, where `\n`, `\r` and `\r\n` each end
    /// a line.
    fn line_and_column(&self, pos: usize) -> (usize, usize) {
        let mut line = 1;
        let mut line_start = 0;
        let mut index = 0;
        while index < pos {
            match self.units[index] {
                0x0D => {
                    if self.units.get(index + 1) == Some(&0x0A) && index + 1 < pos {
                        index += 1;
                    }
                    line += 1;
                    line_start = index + 1;
                }
                0x0A => {
                    line += 1;
                    line_start = index + 1;
                }
                _ => {}
            }
            index += 1;
        }
        (line, pos - line_start + 1)
    }

    fn describe(&self, text: &str, error: JsJsonError) -> String {
        let (kind, pos) = match error {
            JsJsonError::EndOfInput => return "Unexpected end of JSON input".to_string(),
            JsJsonError::UnexpectedToken(pos) => return self.describe_unexpected_token(text, pos),
            JsJsonError::At(kind, pos) => (kind, pos),
        };
        let lead = match kind {
            JsJsonErrorKind::UnexpectedNumber => "Unexpected number in",
            JsJsonErrorKind::ExpectedPropNameOrRBrace => "Expected property name or '}' in",
            JsJsonErrorKind::ExpectedCommaOrRBrace => "Expected ',' or '}' after property value in",
            JsJsonErrorKind::ExpectedDoubleQuotedPropertyName => {
                "Expected double-quoted property name in"
            }
            JsJsonErrorKind::ExpectedColonAfterPropertyName => {
                "Expected ':' after property name in"
            }
            JsJsonErrorKind::ExpectedCommaOrRBrack => "Expected ',' or ']' after array element in",
            JsJsonErrorKind::UnterminatedString => "Unterminated string in",
            JsJsonErrorKind::BadControlCharacter => "Bad control character in string literal in",
            JsJsonErrorKind::BadEscapedCharacter => "Bad escaped character in",
            JsJsonErrorKind::BadUnicodeEscape => "Bad Unicode escape in",
            JsJsonErrorKind::NoNumberAfterMinusSign => "No number after minus sign in",
            JsJsonErrorKind::ExponentPartMissingNumber => "Exponent part is missing a number in",
            JsJsonErrorKind::UnterminatedFractionalNumber => "Unterminated fractional number in",
            JsJsonErrorKind::NonWhitespaceAfterJson => "Unexpected non-whitespace character after",
        };
        let (line, column) = self.line_and_column(pos);
        format!("{lead} JSON at position {pos} (line {line} column {column})")
    }

    /// V8 `LookUpErrorMessageForJsonToken`'s default branch.
    fn describe_unexpected_token(&self, text: &str, pos: usize) -> String {
        if matches!(text, "NaN" | "Infinity" | "undefined" | "[object Object]") {
            return format!("\"{text}\" is not valid JSON");
        }
        let token = String::from_utf16_lossy(&self.units[pos..pos + 1]);
        let length = self.units.len();
        if length < JS_JSON_MIN_SOURCE_FOR_CONTEXT {
            return format!("Unexpected token '{token}', \"{text}\" is not valid JSON");
        }
        let excerpt = |start: usize, end: usize| String::from_utf16_lossy(&self.units[start..end]);
        if pos < JS_JSON_MAX_CONTEXT {
            let context = excerpt(0, pos + JS_JSON_MAX_CONTEXT);
            format!("Unexpected token '{token}', \"{context}\"... is not valid JSON")
        } else if pos < length - JS_JSON_MAX_CONTEXT {
            let context = excerpt(pos - JS_JSON_MAX_CONTEXT, pos + JS_JSON_MAX_CONTEXT);
            format!("Unexpected token '{token}', ...\"{context}\"... is not valid JSON")
        } else {
            let context = excerpt(pos - JS_JSON_MAX_CONTEXT, length);
            format!("Unexpected token '{token}', ...\"{context}\" is not valid JSON")
        }
    }
}

impl HarnessToolDefinition {
    /// A definition with the required fields and every optional hook absent.
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: JsonObject,
    ) -> Self {
        HarnessToolDefinition {
            name: name.into(),
            description: description.into(),
            input_schema,
            output_schema: None,
            available_in_subagents: None,
            label: None,
            approval: None,
            approval_target: None,
            approval_key: None,
            behavior: None,
            execute: None,
            execute_input: None,
            execution: None,
            framework_action: None,
            node_id: None,
            root_only: None,
            runtime_action: None,
            to_model_output: None,
            workflow_id: None,
        }
    }
    pub fn with_execute(mut self, execute: HarnessExecuteFn) -> Self {
        self.execute = Some(execute);
        self
    }
    pub fn is_background(&self) -> bool {
        self.execution == Some(ToolExecutionMode::Background)
    }
    pub fn handling(&self) -> Option<&PreparedToolHandling> {
        self.behavior.as_ref()?.handling.as_ref()
    }
    pub fn availability(&self) -> &[ToolAvailabilityCondition] {
        self.behavior
            .as_ref()
            .map(|behavior| behavior.availability.as_slice())
            .unwrap_or(&[])
    }
    /// Wraps a plain async closure over `(input, options)` as the execute function.
    pub fn execute_fn<F, Fut>(f: F) -> HarnessExecuteFn
    where
        F: Fn(JsonValue, ToolExecuteOptions) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<ToolOutcome, ToolError>> + Send + 'static,
    {
        Arc::new(move |input, options| Box::pin(f(input, options)))
    }
}

impl std::fmt::Debug for HarnessToolDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarnessToolDefinition")
            .field("name", &self.name)
            .field("execution", &self.execution)
            .field("has_execute", &self.execute.is_some())
            .field("workflow_id", &self.workflow_id)
            .field("runtime_action", &self.runtime_action)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use adam_protocol::JsonObject;
    use serde_json::json;

    use super::{
        invalid_tool_input_json_message, js_json_parse_error_message, no_such_tool_message,
        validate_tool_input_schema,
    };

    fn object(value: serde_json::Value) -> JsonObject {
        match value {
            serde_json::Value::Object(map) => map.into_iter().collect(),
            other => panic!("expected an object, got {other}"),
        }
    }

    /// ai v7 `NoSuchToolError` default message, as `getErrorMessage` renders it for the
    /// synthesized `tool-error` (`Error.prototype.toString()`: `"<name>: <message>"`).
    #[test]
    fn no_such_tool_message_lists_the_available_tools_in_order() {
        assert_eq!(
            no_such_tool_message("missing", ["search", "read_file"]),
            "AI_NoSuchToolError: Model tried to call unavailable tool 'missing'. \
             Available tools: search, read_file."
        );
        assert_eq!(
            no_such_tool_message("missing", []),
            "AI_NoSuchToolError: Model tried to call unavailable tool 'missing'. Available tools: ."
        );
    }

    /// ai v7 `InvalidToolInputError` wrapping provider-utils' `JSONParseError` wrapping V8's
    /// `SyntaxError`.
    #[test]
    fn invalid_tool_input_json_message_wraps_the_json_parse_error() {
        assert_eq!(
            invalid_tool_input_json_message("search", "{\"query\": \"x\"", "serde error"),
            "AI_InvalidToolInputError: Invalid input for tool search: AI_JSONParseError: \
             JSON parsing failed: Text: {\"query\": \"x\".\n\
             Error message: SyntaxError: Expected ',' or '}' after property value in JSON at \
             position 13 (line 1 column 14)"
        );
        // Text V8 accepts but serde rejects keeps the model layer's own parse error.
        assert_eq!(
            invalid_tool_input_json_message("search", "1e400", "number out of range"),
            "AI_InvalidToolInputError: Invalid input for tool search: AI_JSONParseError: \
             JSON parsing failed: Text: 1e400.\n\
             Error message: SyntaxError: number out of range"
        );
    }

    /// Expected messages captured from Node v24.21.0's `JSON.parse` (V8).
    #[test]
    fn js_json_parse_error_message_matches_v8() {
        let cases: &[(&str, Option<&str>)] = &[
            ("", Some("Unexpected end of JSON input")),
            ("  ", Some("Unexpected end of JSON input")),
            (
                "not json",
                Some("Unexpected token 'o', \"not json\" is not valid JSON"),
            ),
            (
                "{",
                Some("Expected property name or '}' in JSON at position 1 (line 1 column 2)"),
            ),
            (
                "{\"a\":1",
                Some(
                    "Expected ',' or '}' after property value in JSON at position 6 (line 1 column 7)",
                ),
            ),
            (
                "[1",
                Some(
                    "Expected ',' or ']' after array element in JSON at position 2 (line 1 column 3)",
                ),
            ),
            (
                "\"abc",
                Some("Unterminated string in JSON at position 4 (line 1 column 5)"),
            ),
            (
                "{\"a\" 1}",
                Some("Expected ':' after property name in JSON at position 5 (line 1 column 6)"),
            ),
            (
                "{\"a\":1,}",
                Some(
                    "Expected double-quoted property name in JSON at position 7 (line 1 column 8)",
                ),
            ),
            (
                "{\"a\":1} x",
                Some(
                    "Unexpected non-whitespace character after JSON at position 8 (line 1 column 9)",
                ),
            ),
            ("NaN", Some("\"NaN\" is not valid JSON")),
            ("Infinity", Some("\"Infinity\" is not valid JSON")),
            (
                "x{\"query\": \"hello world\"}",
                Some("Unexpected token 'x', \"x{\"query\":\"... is not valid JSON"),
            ),
            (
                "{\"query\": \"hello world\", oops}",
                Some(
                    "Expected double-quoted property name in JSON at position 25 (line 1 column 26)",
                ),
            ),
            (
                "{\"query\": \"hello world\"}}",
                Some(
                    "Unexpected non-whitespace character after JSON at position 24 (line 1 column 25)",
                ),
            ),
            (
                "-",
                Some("No number after minus sign in JSON at position 1 (line 1 column 2)"),
            ),
            (
                "1e",
                Some("Exponent part is missing a number in JSON at position 2 (line 1 column 3)"),
            ),
            (
                "1e+",
                Some("Exponent part is missing a number in JSON at position 3 (line 1 column 4)"),
            ),
            (
                "1.",
                Some("Unterminated fractional number in JSON at position 2 (line 1 column 3)"),
            ),
            (
                "1.e5",
                Some("Unterminated fractional number in JSON at position 2 (line 1 column 3)"),
            ),
            (
                "{\"a\":\"\\q\"}",
                Some("Bad escaped character in JSON at position 7 (line 1 column 8)"),
            ),
            (
                "\"\\u12g4\"",
                Some("Bad Unicode escape in JSON at position 5 (line 1 column 6)"),
            ),
            (
                "\"\\u12",
                Some("Bad Unicode escape in JSON at position 5 (line 1 column 6)"),
            ),
            ("\"\\", Some("Unexpected end of JSON input")),
            (
                "\"a\nb\"",
                Some(
                    "Bad control character in string literal in JSON at position 2 (line 1 column 3)",
                ),
            ),
            ("tru", Some("Unexpected end of JSON input")),
            ("nul", Some("Unexpected end of JSON input")),
            (
                "01",
                Some("Unexpected number in JSON at position 1 (line 1 column 2)"),
            ),
            (
                "-01",
                Some("Unexpected number in JSON at position 2 (line 1 column 3)"),
            ),
            (
                "[1,]",
                Some("Unexpected token ']', \"[1,]\" is not valid JSON"),
            ),
            ("[}", Some("Unexpected token '}', \"[}\" is not valid JSON")),
            ("]", Some("Unexpected token ']', \"]\" is not valid JSON")),
            (" x", Some("Unexpected token 'x', \" x\" is not valid JSON")),
            (
                "{'a':1}",
                Some("Expected property name or '}' in JSON at position 1 (line 1 column 2)"),
            ),
            (
                "{\"a\":tru}",
                Some("Unexpected token '}', \"{\"a\":tru}\" is not valid JSON"),
            ),
            (
                "{\"a\": undefined}",
                Some("Unexpected token 'u', \"{\"a\": undefined}\" is not valid JSON"),
            ),
            (
                "{\n\"a\":1,\n x}",
                Some(
                    "Expected double-quoted property name in JSON at position 10 (line 3 column 2)",
                ),
            ),
            (
                "{\r\n\"a\":1,\r\n x}",
                Some(
                    "Expected double-quoted property name in JSON at position 12 (line 3 column 2)",
                ),
            ),
            (
                "{\r\"a\" 1}",
                Some("Expected ':' after property name in JSON at position 6 (line 2 column 5)"),
            ),
            (
                "{\"a\":1,\"b\"}",
                Some("Expected ':' after property name in JSON at position 10 (line 1 column 11)"),
            ),
            (
                "12 34",
                Some(
                    "Unexpected non-whitespace character after JSON at position 3 (line 1 column 4)",
                ),
            ),
            (
                "{\"a\":[1,2}",
                Some(
                    "Expected ',' or ']' after array element in JSON at position 9 (line 1 column 10)",
                ),
            ),
            (
                "abcdefghijklmnopqrstuvwxyz",
                Some("Unexpected token 'a', \"abcdefghij\"... is not valid JSON"),
            ),
            (
                "{\"aaaaaaaaaaaaaaaaaaa\": x}",
                Some("Unexpected token 'x', ...\"aaaaaaa\": x}\" is not valid JSON"),
            ),
            (
                "{\"é🎉\":x, \"bbbbbbbbbbbbbbbbbbbb\": 1}",
                Some("Unexpected token 'x', \"{\"é🎉\":x, \"bbbbbb\"... is not valid JSON"),
            ),
            (
                "{\"path\": \"/tmp/a\", \"mode\": ?, \"recursive\": true}",
                Some("Unexpected token '?', ...\", \"mode\": ?, \"recurs\"... is not valid JSON"),
            ),
            (
                "{\"a\":1,",
                Some(
                    "Expected double-quoted property name in JSON at position 7 (line 1 column 8)",
                ),
            ),
            (
                "[1 2]",
                Some(
                    "Expected ',' or ']' after array element in JSON at position 3 (line 1 column 4)",
                ),
            ),
            ("{\"a\":1}\n\n", None),
            (
                "{\"a\":\"\t\"}",
                Some(
                    "Bad control character in string literal in JSON at position 6 (line 1 column 7)",
                ),
            ),
        ];
        for (text, expected) in cases {
            assert_eq!(
                js_json_parse_error_message(text).as_deref(),
                *expected,
                "JSON.parse({text:?})"
            );
        }
    }

    #[test]
    fn an_empty_schema_never_rejects() {
        assert_eq!(
            validate_tool_input_schema("t", &JsonObject::new(), &json!({ "anything": 1 })),
            None
        );
    }

    #[test]
    fn a_conforming_input_passes() {
        let schema = object(json!({
            "type": "object",
            "properties": { "value": { "type": "string", "minLength": 1 } },
            "required": ["value"],
        }));
        assert_eq!(
            validate_tool_input_schema("t", &schema, &json!({ "value": "ok" })),
            None
        );
    }

    #[test]
    fn a_missing_required_property_is_rejected_with_a_message() {
        let schema = object(json!({
            "type": "object",
            "properties": { "value": { "type": "string" } },
            "required": ["value"],
        }));
        let message = validate_tool_input_schema("lookup", &schema, &json!({}))
            .expect("missing required property must be rejected");
        assert_eq!(
            message,
            "AI_InvalidToolInputError: Invalid input for tool lookup: AI_TypeValidationError: \
             Type validation failed: Value: {}.\nError message: [\n  {\n    \"path\": [],\n    \
             \"message\": \"\\\"value\\\" is a required property\"\n  }\n]"
        );
    }

    /// Nested violations carry their instance path (zod's `issue.path`), one issue per failure.
    #[test]
    fn nested_violations_report_every_issue_with_its_path() {
        let schema = object(json!({
            "type": "object",
            "properties": {
                "items": { "type": "array", "items": { "type": "integer" } },
                "name": { "type": "string" },
            },
        }));
        let message =
            validate_tool_input_schema("t", &schema, &json!({ "items": [1, "two"], "name": 3 }))
                .expect("type violations must be rejected");
        let (_, issues) = message.split_once("Error message: ").unwrap();
        let issues: serde_json::Value = serde_json::from_str(issues).unwrap();
        let paths: Vec<&serde_json::Value> = issues
            .as_array()
            .unwrap()
            .iter()
            .map(|issue| &issue["path"])
            .collect();
        assert!(paths.contains(&&json!(["items", 1])), "{paths:?}");
        assert!(paths.contains(&&json!(["name"])), "{paths:?}");
    }

    /// A schema that does not compile has nothing enforceable; the call is never rejected (and
    /// the stage never panics, unlike `jsonschema::validate`).
    #[test]
    fn a_schema_that_does_not_compile_never_rejects() {
        let schema = object(json!({ "type": "not-a-type" }));
        assert_eq!(
            validate_tool_input_schema("t", &schema, &json!({ "value": 1 })),
            None
        );
    }

    /// The `dynamic-tools/schema-validation` fixture's `pattern: "\\S"` condition (eve's
    /// `z.string().trim().min(1)`, "non-blank after trim"): a whitespace-only string is
    /// rejected, a string with any non-whitespace character passes untouched (the schema
    /// validates the raw value; it does not trim it).
    #[test]
    fn a_whitespace_only_string_fails_a_non_whitespace_pattern() {
        let schema = object(json!({
            "type": "object",
            "properties": { "value": { "type": "string", "pattern": "\\S" } },
            "required": ["value"],
        }));
        assert!(validate_tool_input_schema("t", &schema, &json!({ "value": " " })).is_some());
        assert_eq!(
            validate_tool_input_schema("t", &schema, &json!({ "value": "  normalized  " })),
            None
        );
    }
}
