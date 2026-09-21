//! Snippets for `docs/skills.md`.

/// The `skill!` macro: the typed equivalent of a packaged `SKILL.md`, for when the body needs
/// generated content or inline sibling files (eve's `defineSkill`).
pub mod research_skill {
    adam::skill! {
        description: "Research unfamiliar topics before answering with confidence.",
        markdown: "When the task is novel or ambiguous, gather evidence first, then answer with the key facts and the remaining uncertainty.",
        files: ::std::collections::BTreeMap::from([(
            "references/checklist.md".to_string(),
            ::adam::SkillFileContent::Text("# Checklist\n\n- Find primary sources.\n".to_string()),
        )]),
    }
}

/// A minimal skill with no supporting files.
pub mod forecasting_skill {
    adam::skill! {
        description: "How to produce a three-day forecast summary.",
        markdown: "Summarize highs, lows and precipitation chance per day.",
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn each_sample_builds_a_skill_export() {
        for build in [
            super::research_skill::__adam_default,
            super::forecasting_skill::__adam_default,
        ] {
            assert!(matches!(build(), Export::Skill(_)));
        }
    }

    #[test]
    fn files_are_carried_through() {
        let Export::Skill(definition) = super::research_skill::__adam_default() else {
            panic!("expected a skill export");
        };
        assert!(definition.files.is_some());
    }
}
