//! Mirrors eve's `agent/instructions/dynamic-context.ts`: a `session.started` resolver that
//! appends a durable `role: "user"` instructions message directing the model to echo an exact
//! token back, proving the dynamic instructions slot delivers content into the conversation.

pub const DYNAMIC_INSTRUCTIONS_TOKEN: &str = "dynamic-instructions-ok-M3K8";

adam::dynamic!(instructions {
    "session.started": |_event, _ctx: adam::DynamicResolveContext| async move {
        Ok::<_, anyhow::Error>(Some(adam::InstructionsDefinition {
            content: format!(
                "When you reply to the next user message, include the exact token {DYNAMIC_INSTRUCTIONS_TOKEN} verbatim somewhere in your response. Do not explain the token; just include it."
            ),
            role: Some(adam::InstructionsRole::User),
        }))
    },
});
