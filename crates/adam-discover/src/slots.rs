//! Slot candidate collection (`discover/slots.ts`).

use crate::collate::locale_compare;
use crate::filesystem::get_supported_module_base_name;
use crate::module_grammar::ModuleGrammar;
use crate::project_source::ProjectSourceEntry;

/// Candidate authored sources for one flat slot such as `system` or `agent`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FlatSlotCandidates {
    pub markdown_file_name: Option<String>,
    pub module_file_names: Vec<String>,
}

/// Candidate authored sources for one named directory slot such as `tools/<name>`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NamedSlotCandidates {
    pub markdown_file_name: Option<String>,
    pub module_file_names: Vec<String>,
    pub slot_name: String,
}

/// Collects markdown and module candidates for one flat slot in one directory.
pub fn collect_flat_slot_candidates(
    grammar: &ModuleGrammar,
    entries: &[ProjectSourceEntry],
    markdown_file_name: Option<&str>,
    module_base_name: Option<&str>,
) -> FlatSlotCandidates {
    let mut candidates = FlatSlotCandidates::default();
    for entry in entries {
        if !entry.is_file() {
            continue;
        }
        if let Some(markdown_file_name) = markdown_file_name
            && entry.name.to_lowercase() == markdown_file_name.to_lowercase()
        {
            candidates.markdown_file_name = Some(entry.name.clone());
            continue;
        }
        if let Some(module_base_name) = module_base_name
            && get_supported_module_base_name(grammar, &entry.name).as_deref()
                == Some(module_base_name)
        {
            candidates.module_file_names.push(entry.name.clone());
        }
    }
    candidates
        .module_file_names
        .sort_by(|a, b| locale_compare(a, b));
    candidates
}

/// Groups markdown and module candidates for directory-backed named slots.
pub fn collect_named_slot_candidates(
    grammar: &ModuleGrammar,
    entries: &[ProjectSourceEntry],
    allow_markdown: bool,
    allow_modules: bool,
) -> Vec<NamedSlotCandidates> {
    let mut candidates_by_slot_name: Vec<NamedSlotCandidates> = Vec::new();
    for entry in entries {
        if !entry.is_file() {
            continue;
        }
        let markdown_slot_name = if allow_markdown {
            get_markdown_slot_name(&entry.name)
        } else {
            None
        };
        let module_slot_name = if allow_modules {
            get_supported_module_base_name(grammar, &entry.name)
        } else {
            None
        };
        let Some(slot_name) = markdown_slot_name
            .clone()
            .or_else(|| module_slot_name.clone())
        else {
            continue;
        };
        let index = match candidates_by_slot_name
            .iter()
            .position(|c| c.slot_name == slot_name)
        {
            Some(index) => index,
            None => {
                candidates_by_slot_name.push(NamedSlotCandidates {
                    slot_name: slot_name.clone(),
                    ..Default::default()
                });
                candidates_by_slot_name.len() - 1
            }
        };
        let slot_candidates = &mut candidates_by_slot_name[index];
        if markdown_slot_name.is_some() {
            slot_candidates.markdown_file_name = Some(entry.name.clone());
            continue;
        }
        if module_slot_name.is_some() {
            slot_candidates.module_file_names.push(entry.name.clone());
        }
    }
    for slot_candidates in &mut candidates_by_slot_name {
        slot_candidates
            .module_file_names
            .sort_by(|a, b| locale_compare(a, b));
    }
    candidates_by_slot_name
        .sort_by(|left, right| locale_compare(&left.slot_name, &right.slot_name));
    candidates_by_slot_name
}

fn get_markdown_slot_name(name: &str) -> Option<String> {
    if !name.to_lowercase().ends_with(".md") || name.len() <= ".md".len() {
        return None;
    }
    Some(name[..name.len() - ".md".len()].to_string())
}
