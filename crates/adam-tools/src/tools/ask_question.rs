//! The native `ask_question` tool (`tools/framework/ask-question.ts`).

use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, RequestInputKind, ToolAvailabilityCondition,
    ToolDefinition, ToolExecution,
};
use adam_protocol::JsonObject;

use crate::schema::{
    SchemaIo, array, boolean, described, optional, plain_object, required, schema_object,
    strict_object, string, string_enum,
};

pub const ASK_QUESTION_TOOL_NAME: &str = "ask_question";
pub const ASK_QUESTION_DESCRIPTION: &str = "Ask the user a question and wait for their response before continuing. Use this when you need clarification or a choice from the user.";

/// `inputOptionSchema` (`shared/input.ts`), a strict object with model-facing descriptions.
pub fn input_option_schema() -> adam_protocol::JsonValue {
    strict_object(&[
        optional(
            "description",
            described(string(), "Optional additional context for this option."),
        ),
        required(
            "id",
            described(string(), "Stable identifier for the option."),
        ),
        required(
            "label",
            described(string(), "User-facing label for the option."),
        ),
        optional(
            "style",
            described(
                string_enum(&["primary", "danger", "default"]),
                "Visual treatment hint for the option.",
            ),
        ),
    ])
}

/// `inputRequestSchema.omit({ action, display, kind, requestId })`.
pub fn ask_question_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        optional(
            "allowFreeform",
            described(
                boolean(),
                "Whether the user may answer with freeform text instead of selecting one of the provided options.",
            ),
        ),
        optional(
            "options",
            described(
                array(input_option_schema()),
                "Selectable answer options to present to the user.",
            ),
        ),
        required(
            "prompt",
            described(string(), "The prompt to present to the user."),
        ),
    ]))
}

pub fn ask_question_output_schema() -> JsonObject {
    schema_object(plain_object(
        &[
            optional("optionId", string()),
            required("status", string_enum(&["answered", "ignored"])),
            optional("text", string()),
        ],
        SchemaIo::Output,
    ))
}

/// The framework `ask_question` tool: no executor, handled by the harness as an input request.
pub fn ask_question() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        ASK_QUESTION_DESCRIPTION,
        ask_question_input_schema(),
        crate::framework::unreachable_execute(ASK_QUESTION_TOOL_NAME),
    );
    definition.execution = ToolExecution::Native;
    definition.output_schema = Some(ask_question_output_schema());
    definition.behavior = Some(CompiledToolBehavior {
        availability: vec![ToolAvailabilityCondition::RequiresRequestInput],
        handling: Some(CompiledToolHandling::RequestInput {
            request: RequestInputKind::Question,
        }),
        presentation: None,
        shape: None,
    });
    definition
}
