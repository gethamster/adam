use super::*;
use serde_json::json;
fn connection(name: &str, description: &str) -> ConnectionSummary {
    ConnectionSummary {
        connection_name: name.into(),
        description: description.into(),
        instance_id: None,
        url: None,
    }
}
fn tool(name: &str, description: &str, properties: serde_json::Value) -> ConnectionToolMetadata {
    ConnectionToolMetadata {
        name: name.into(),
        description: description.into(),
        input_schema: serde_json::from_value(json!({"type":"object","properties":properties}))
            .unwrap(),
        output_schema: None,
        annotations: None,
    }
}
#[test]
fn ranks_names_properties_and_connection_descriptions_with_stable_paging_order() {
    let connections = [
        connection("linear", "Issues, projects, and teams."),
        connection("github", "Repositories and pull requests."),
        connection("kennel", "Boarding pets and visits."),
    ];
    let tools = [
        tool("list_issues", "List open issues.", json!({"teamId":{}})),
        tool("get_team", "Get a team by id.", json!({})),
        tool("search_repositories", "Find repos by keyword.", json!({})),
        tool(
            "book_visit",
            "Book a care visit.",
            json!({"contacts":{"description":"People to notify about the visit."}}),
        ),
    ];
    for (query, expected) in [
        ("linear", vec!["linear/get_team", "linear/list_issues"]),
        ("people", vec!["kennel/book_visit"]),
        ("issues", vec!["linear/list_issues", "linear/get_team"]),
        ("repo", vec!["github/search_repositories"]),
        ("isue", vec![]),
        (
            "",
            vec![
                "github/search_repositories",
                "kennel/book_visit",
                "linear/get_team",
                "linear/list_issues",
            ],
        ),
    ] {
        let candidates = vec![
            RankCandidate {
                connection: &connections[0],
                tool: &tools[0],
            },
            RankCandidate {
                connection: &connections[0],
                tool: &tools[1],
            },
            RankCandidate {
                connection: &connections[1],
                tool: &tools[2],
            },
            RankCandidate {
                connection: &connections[2],
                tool: &tools[3],
            },
        ];
        let actual: Vec<_> = rank_connection_tools(query, candidates)
            .into_iter()
            .map(|c| format!("{}/{}", c.connection.connection_name, c.tool.name))
            .collect();
        assert_eq!(actual, expected, "query {query}");
    }
}
#[test]
fn suggestions_ignore_shared_connection_names_and_split_camel_case() {
    let tools = vec![
        tool("findPet", "Look up a pet.", json!({})),
        tool("list_feedings", "Feeding schedule.", json!({})),
    ];
    assert_eq!(
        closest_tool_names("kennel_find_pets", &tools, 5),
        vec!["findPet"]
    );
    assert!(closest_tool_names("kennel", &tools, 5).is_empty());
    assert!(closest_tool_names("pet", &tools, 0).is_empty());
}
