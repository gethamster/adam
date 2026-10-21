//! Eve #4023 deterministic connection tool ranking and suggestions.
use crate::connections::ConnectionSummary;
use adam_definitions::connection::ConnectionToolMetadata;
use adam_protocol::JsonValue;

pub struct RankCandidate<'a> {
    pub connection: &'a ConnectionSummary,
    pub tool: &'a ConnectionToolMetadata,
}

pub fn rank_connection_tools<'a>(
    query: &str,
    candidates: Vec<RankCandidate<'a>>,
) -> Vec<RankCandidate<'a>> {
    let terms = tokenize(query);
    let mut scored: Vec<_> = candidates
        .into_iter()
        .filter_map(|candidate| {
            let mut fields = tool_fields(candidate.tool);
            fields.push((tokenize(&candidate.connection.connection_name), 4));
            fields.push((tokenize(&candidate.connection.description), 1));
            let score = if terms.is_empty() {
                1
            } else {
                score_fields(&terms, &fields)
            };
            (score > 0).then_some((candidate, score))
        })
        .collect();
    scored.sort_by(|(a, a_score), (b, b_score)| {
        b_score
            .cmp(a_score)
            .then_with(|| {
                a.connection
                    .connection_name
                    .cmp(&b.connection.connection_name)
            })
            .then_with(|| a.tool.name.cmp(&b.tool.name))
    });
    scored.into_iter().map(|(candidate, _)| candidate).collect()
}

pub fn closest_tool_names(
    name: &str,
    tools: &[ConnectionToolMetadata],
    limit: usize,
) -> Vec<String> {
    let terms = tokenize(name);
    if terms.is_empty() || limit == 0 {
        return vec![];
    }
    let mut scored: Vec<_> = tools
        .iter()
        .filter_map(|tool| {
            let score = score_fields(&terms, &tool_fields(tool));
            (score > 0).then_some((tool.name.as_str(), score))
        })
        .collect();
    scored.sort_by(|(a, a_score), (b, b_score)| b_score.cmp(a_score).then_with(|| a.cmp(b)));
    scored
        .into_iter()
        .take(limit)
        .map(|(name, _)| name.to_owned())
        .collect()
}

type Field = (Vec<String>, usize);
fn tool_fields(tool: &ConnectionToolMetadata) -> Vec<Field> {
    let properties = tool
        .input_schema
        .get("properties")
        .and_then(JsonValue::as_object);
    vec![
        (tokenize(&tool.name), 6),
        (
            properties
                .into_iter()
                .flatten()
                .flat_map(|(name, _)| tokenize(name))
                .collect(),
            3,
        ),
        (tokenize(&tool.description), 2),
        (
            properties
                .into_iter()
                .flatten()
                .filter_map(|(_, schema)| schema.get("description").and_then(JsonValue::as_str))
                .flat_map(tokenize)
                .collect(),
            1,
        ),
    ]
}
fn score_fields(terms: &[String], fields: &[Field]) -> usize {
    terms
        .iter()
        .map(|term| {
            fields
                .iter()
                .filter(|(words, _)| {
                    words.iter().any(|word| {
                        word.starts_with(term) || word.len() >= 3 && term.starts_with(word)
                    })
                })
                .map(|(_, weight)| weight)
                .sum::<usize>()
        })
        .sum()
}
fn tokenize(text: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut previous_lower_or_digit = false;
    for ch in text.chars() {
        if ch.is_ascii_uppercase() && previous_lower_or_digit && !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
        if ch.is_ascii_alphanumeric() {
            word.push(ch.to_ascii_lowercase());
        } else if !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
        previous_lower_or_digit = ch.is_ascii_lowercase() || ch.is_ascii_digit();
    }
    if !word.is_empty() {
        words.push(word);
    }
    words.into_iter().filter(|word| word.len() > 1).collect()
}
#[cfg(test)]
#[path = "connection_rank_tests.rs"]
mod tests;
