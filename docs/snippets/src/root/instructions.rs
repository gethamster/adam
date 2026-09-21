//! Snippets for `docs/instructions.md`.

/// The `instructions!` macro's bare form: a plain string becomes system-role instructions.
/// Equivalent to the plain-markdown `agent/instructions.md` file most agents actually use.
pub mod bare_instructions {
    adam::instructions!("You are a concise assistant. Use tools when they are available.");
}

/// The struct form, for a user-role message appended once to new-session history (eve's
/// `defineInstructions({ content, role })`).
pub mod user_role_instructions {
    adam::instructions! {
        content: "The caller's support tier is gold; prioritize accordingly.",
        role: "user",
    }
}

/// The struct form defaults `role` to system when omitted.
pub mod system_role_instructions {
    adam::instructions! {
        content: "You are a terse greeter.",
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn each_sample_builds_an_instructions_export() {
        for build in [
            super::bare_instructions::__adam_default,
            super::user_role_instructions::__adam_default,
            super::system_role_instructions::__adam_default,
        ] {
            assert!(matches!(build(), Export::Instructions(_)));
        }
    }

    #[test]
    fn user_role_is_recorded() {
        let Export::Instructions(definition) = super::user_role_instructions::__adam_default()
        else {
            panic!("expected an instructions export");
        };
        assert_eq!(definition.role, Some(adam::InstructionsRole::User));
    }
}
