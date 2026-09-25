//! Ports the registry discovery cases of eve `cli/commands/registry.test.ts`
//! (`runRegistryAddCommand`, `browseRegistryCatalog`, `runRegistryListCommand`,
//! `runRegistrySearchCommand`, `runRegistryViewCommand`, `resolveOfficialRegistryUrl`).
//!
//! eve mocks the shadcn `searchRegistries`/`getRegistryItems` SDK; adam fetches catalogs itself,
//! so these tests seed [`FakeIo`] with the catalog documents instead. The official catalog is
//! labelled `adam` (eve: `eve`). eve's terminal-width wrapping of long descriptions is not ported
//! (adam's presentation is unwrapped plain text); its sanitization is.

use std::sync::Mutex;

use adam_registry::io::FakeIo;
use adam_registry::{RegistryConfig, RegistrySource};
use serde_json::{Value, json};

use super::*;

#[derive(Default)]
struct Logger {
    logs: Mutex<Vec<String>>,
    errors: Mutex<Vec<String>>,
}

impl Logger {
    fn logs(&self) -> Vec<String> {
        self.logs.lock().unwrap().clone()
    }
    fn errors(&self) -> Vec<String> {
        self.errors.lock().unwrap().clone()
    }
    fn json(&self) -> Value {
        serde_json::from_str(&self.logs()[0]).unwrap()
    }
}

impl AddLogger for Logger {
    fn log(&self, message: &str) {
        self.logs.lock().unwrap().push(message.to_string());
    }
    fn error(&self, message: &str) {
        self.errors.lock().unwrap().push(message.to_string());
    }
}

fn official() -> String {
    adam_registry::address::official_registry_base().unwrap()
}

fn official_catalog() -> String {
    format!("{}/registry.json", official())
}

fn acme() -> RegistryConfig {
    let mut config = RegistryConfig::default();
    config.registries.insert(
        "@acme".to_string(),
        RegistrySource::Url("https://example.com/r/{name}.json".to_string()),
    );
    config
}

const ACME_CATALOG: &str = "https://example.com/r/registry.json";
const SKILLS_CATALOG: &str = "https://www.skills.sh/r/registry?agent=adam";

fn io_with(catalogs: &[(&str, Value)]) -> FakeIo {
    let io = FakeIo::new();
    for (url, document) in catalogs {
        io.seed_json(*url, document.clone());
    }
    io
}

/// eve `cli/application-command.test.ts`: "resolves the application root before running the
/// action". eve wraps `registry add/list/search/view` in `applicationCommand`, whose `preAction`
/// hook resolves the application root before the command body runs; adam has no such wrapper
/// (see `cli/agent-command.test.ts`'s row for the same architectural collapse), so every registry
/// command inlines `resolve_project(root)?` first instead. Proven here: a root with no adam
/// project fails on project resolution, never reaching the registry-fetching logic (which would
/// otherwise fail differently, e.g. by attempting a network fetch).
#[tokio::test]
async fn resolves_the_application_root_before_running_the_action() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().into_owned();
    let error = registry_list(&root, None, false).await.unwrap_err();
    assert!(error.to_string().contains("Could not resolve"), "{error}");
}

#[test]
fn normalizes_the_explicit_development_official_registry_override() {
    assert_eq!(
        adam_registry::address::resolve_official_registry_url(Some("http://localhost:4173/r/"))
            .unwrap(),
        "http://localhost:4173/r"
    );
}

#[test]
fn rejects_a_development_official_registry_override() {
    // eve also rejects `file://`; adam accepts a local registry directory there by design.
    for value in [
        "not a URL",
        "ftp://example.com/registry",
        "https://user:password@example.com/r",
        "https://example.com/r?token=secret",
        "https://example.com/r#preview",
    ] {
        let error = adam_registry::address::resolve_official_registry_url(Some(value))
            .expect_err(value)
            .to_string();
        assert!(
            error.contains("ADAM_DEV_OFFICIAL_REGISTRY_URL"),
            "{value}: {error}"
        );
    }
}

/// Ports eve `registry.test.ts` "reads registry configuration from a workspace package while
/// targeting its agent": eve reads the namespace-mapping config from the workspace root's
/// `package.json` even while `appRoot` targets a member. adam has no mocked
/// `resolveEveProjectContext`, so this exercises [`config_for`] against a real directory tree: an
/// `agents/<name>` member has no `Cargo.toml` of its own ([`crate::project::package_root`]'s
/// existing convention, used elsewhere by `adam build`), and this branch found and fixed a real
/// gap — `config_for` read `app_root.join("Cargo.toml")` directly, so a workspace member's install
/// silently used default (empty) registry config instead of the workspace root's.
///
/// hand-checked: also ports `registry-project.integration.test.ts`'s near-duplicate
/// `readRegistryConfig` case "reads registry mappings from an agent workspace package" — both eve
/// files exercise the same underlying workspace-root `readRegistryConfig` behavior.
#[tokio::test]
async fn reads_registry_configuration_from_a_workspace_root_while_targeting_its_member() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"project\"\n\n[package.metadata.adam.registries]\n\"@acme\" = \"https://example.com/r/{name}.json\"\n",
    )
    .unwrap();
    let member = root.join("agents").join("support");
    std::fs::create_dir_all(&member).unwrap();

    let (_, config, cargo_toml) = config_for(&member).await.unwrap();

    assert_eq!(cargo_toml, root.join("Cargo.toml"));
    assert_eq!(
        config.registries.get("@acme"),
        Some(&RegistrySource::Url(
            "https://example.com/r/{name}.json".to_string()
        ))
    );
}

#[tokio::test]
async fn adds_namespace_mappings_to_cargo_toml() {
    let io = FakeIo::new();
    let cargo_toml = std::path::PathBuf::from("/project/Cargo.toml");
    io.seed_file(
        &cargo_toml,
        "[package]\nname = \"project\"\n\n[package.metadata.adam.registries]\n\"@acme\" = \"https://example.com/r/{name}.json\"\n",
    );
    let logger = Logger::default();
    let code = run_registry_add_command(
        &logger,
        &io,
        &cargo_toml,
        &["@other=https://other.example/r/{name}.json".to_string()],
    )
    .await;
    assert_eq!(code, 0, "{:?}", logger.errors());
    let written = String::from_utf8(io.files()[&cargo_toml].clone()).unwrap();
    assert!(
        written.contains("\"@acme\" = \"https://example.com/r/{name}.json\""),
        "{written}"
    );
    assert!(
        written.contains("\"@other\" = \"https://other.example/r/{name}.json\""),
        "{written}"
    );
    assert!(
        logger
            .logs()
            .contains(&"Added @other to Cargo.toml.".to_string())
    );
}

#[tokio::test]
async fn uses_titles_returned_with_a_page_of_search_results() {
    let io = io_with(&[
        (
            &official_catalog(),
            json!({"items": [{
                "name": "channel/photon-imessage",
                "title": "Photon iMessage",
                "description": "iMessage through Photon, with guided project and phone setup."
            }]}),
        ),
        (
            ACME_CATALOG,
            json!({"items": [{"name": "extension/ai-sdk-tools", "title": "AI SDK Tools"}]}),
        ),
        (SKILLS_CATALOG, json!({"items": []})),
    ]);
    let logger = Logger::default();
    let code = run_registry_search_command(&logger, &io, &acme(), "o", None, None, true).await;
    assert_eq!(code, 0, "{:?}", logger.errors());
    let items = logger.json()["items"].clone();
    assert_eq!(items[0]["name"], "channel/photon-imessage");
    assert_eq!(items[0]["title"], "Photon iMessage");
    assert_eq!(
        items[0]["description"],
        "iMessage through Photon, with guided project and phone setup."
    );
    assert_eq!(items[1]["name"], "extension/ai-sdk-tools");
    assert_eq!(items[1]["title"], "AI SDK Tools");
}

#[tokio::test]
async fn omits_official_items_marked_hidden_from_registry_search() {
    let io = io_with(&[(
        &official_catalog(),
        json!({"items": [
            {"name": "adam/self-modification"},
            {"name": "experimental/self-modification", "meta": {"adam": {"hidden": true}}}
        ]}),
    )]);
    let logger = Logger::default();
    let code =
        run_registry_list_command(&logger, &io, &RegistryConfig::default(), None, true).await;
    assert_eq!(code, 0);
    let output = logger.json();
    let names: Vec<&str> = output["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["adam/self-modification"]);
    assert_eq!(output["pagination"]["total"], 1);
}

#[tokio::test]
async fn lists_the_official_registry_without_configured_namespaces() {
    // `@skills` is only searched with a query; the list reads the official catalog alone.
    let io = io_with(&[(&official_catalog(), json!({"items": []}))]);
    let logger = Logger::default();
    let code =
        run_registry_list_command(&logger, &io, &RegistryConfig::default(), None, false).await;
    assert_eq!(code, 0, "{:?}", logger.errors());
    assert_eq!(logger.logs(), ["No registry items found."]);
    assert!(logger.errors().is_empty());
}

#[tokio::test]
async fn emits_list_results_as_json() {
    let io = io_with(&[(
        &official_catalog(),
        json!({"items": [{"name": "extension/browser"}]}),
    )]);
    let logger = Logger::default();
    run_registry_list_command(&logger, &io, &RegistryConfig::default(), None, true).await;
    assert_eq!(
        logger.json(),
        json!({
            "items": [{
                "registry": official_catalog(),
                "name": "extension/browser",
                "addCommandArgument": format!("{}/extension/browser.json", official()),
            }],
            "pagination": {"hasMore": false, "limit": 100, "offset": 0, "total": 1},
        })
    );
}

#[tokio::test]
async fn preserves_explicit_registry_urls_in_list_output() {
    let io = io_with(&[(
        ACME_CATALOG,
        json!({"items": [{"name": "search", "description": "External search tools"}]}),
    )]);
    let logger = Logger::default();
    let code = run_registry_list_command(
        &logger,
        &io,
        &RegistryConfig::default(),
        Some(ACME_CATALOG),
        false,
    )
    .await;
    assert_eq!(code, 0, "{:?}", logger.errors());
    assert_eq!(
        logger.logs(),
        [[
            "https://example.com/r/registry.json (1 result)",
            "  search",
            "    https://example.com/r/search.json",
            "    External search tools",
        ]
        .join("\n")]
    );
}

#[tokio::test]
async fn segments_search_results_by_source_and_shows_each_sources_available_results() {
    let skills: Vec<Value> = (0..200)
        .map(|index| json!({"name": format!("browser-{index}"), "description": "Browser skills"}))
        .collect();
    let io = io_with(&[
        (
            &official_catalog(),
            json!({"items": [{"name": "extension/agent-browser", "description": "Browser automation"}]}),
        ),
        (SKILLS_CATALOG, json!({ "items": skills })),
        (
            ACME_CATALOG,
            json!({"items": [{"name": "browser", "description": "Browser tools"}]}),
        ),
    ]);
    let logger = Logger::default();
    let code =
        run_registry_search_command(&logger, &io, &acme(), "browser", None, Some(1), false).await;
    assert_eq!(code, 0, "{:?}", logger.errors());
    let output = logger.logs().join("\n");
    assert!(
        output.starts_with(
            "adam (1 result)\n  agent-browser\n    extension/agent-browser\n    Browser automation\n"
        ),
        "{output}"
    );
    assert!(
        output.contains("skills.sh (showing 1 of 200 results)\n  browser-0\n    @skills/browser-0\n    Browser skills\n"),
        "{output}"
    );
    assert!(
        output.ends_with("@acme (1 result)\n  browser\n    @acme/browser\n    Browser tools"),
        "{output}"
    );
}

#[tokio::test]
async fn limits_search_results_and_reports_the_total_match_count() {
    let items: Vec<Value> = (1..=21)
        .map(|index| json!({"name": format!("web-result-{index}")}))
        .collect();
    let io = io_with(&[
        (&official_catalog(), json!({"items": []})),
        (SKILLS_CATALOG, json!({"items": []})),
        (ACME_CATALOG, json!({ "items": items })),
    ]);
    let logger = Logger::default();
    run_registry_search_command(&logger, &io, &acme(), "web", None, Some(5), false).await;
    assert!(
        logger.logs()[0].starts_with("@acme (showing 5 of 21 results)"),
        "{:?}",
        logger.logs()
    );
}

#[tokio::test]
async fn puts_descriptions_below_long_addresses_instead_of_creating_a_narrow_second_column() {
    let io = io_with(&[(
        SKILLS_CATALOG,
        json!({"items": [{
            "name": "vercel-labs/agent-skills/vercel-react-best-practices-with-a-long-name",
            "description": "React and Next.js performance optimization guidelines from Vercel Engineering."
        }]}),
    )]);
    let logger = Logger::default();
    run_registry_search_command(
        &logger,
        &io,
        &RegistryConfig::default(),
        "react",
        Some("@skills"),
        None,
        false,
    )
    .await;
    assert_eq!(
        logger.logs(),
        [[
            "skills.sh (1 result)",
            "  vercel-react-best-practices-with-a-long-name",
            "    @skills/vercel-labs/agent-skills/vercel-react-best-practices-with-a-long-name",
            "    React and Next.js performance optimization guidelines from Vercel Engineering.",
        ]
        .join("\n")]
    );
}

#[tokio::test]
async fn sanitizes_registry_descriptions_beneath_their_addresses() {
    let io = io_with(&[(
        ACME_CATALOG,
        json!({"items": [{
            "name": "browser",
            "description": "A long registry description that wraps cleanly\n beneath its \u{1b}]0;spoofed\u{7}address."
        }]}),
    )]);
    let logger = Logger::default();
    run_registry_search_command(&logger, &io, &acme(), "browser", Some("@acme"), None, false).await;
    assert_eq!(
        logger.logs(),
        [[
            "@acme (1 result)",
            "  browser",
            "    @acme/browser",
            "    A long registry description that wraps cleanly beneath its address.",
        ]
        .join("\n")]
    );
    assert!(!logger.logs()[0].contains("spoofed"));
    assert!(!logger.logs()[0].contains('\u{1b}'));
}

#[tokio::test]
async fn shows_a_concise_first_sentence_and_fixes_escaped_quotes() {
    let io = io_with(&[(
        ACME_CATALOG,
        json!({"items": [{
            "name": "resources",
            "description": "Use when asked to \\\"list resources\\\". WHEN: inventory, tags, subscriptions, resource groups, virtual machines, websites, storage accounts."
        }]}),
    )]);
    let logger = Logger::default();
    run_registry_search_command(
        &logger,
        &io,
        &acme(),
        "resources",
        Some("@acme"),
        None,
        false,
    )
    .await;
    assert_eq!(
        logger.logs(),
        [[
            "@acme (1 result)",
            "  resources",
            "    @acme/resources",
            "    Use when asked to \"list resources\".",
        ]
        .join("\n")]
    );
}

#[tokio::test]
async fn names_the_active_filter_in_an_empty_search_result() {
    let io = io_with(&[
        (&official_catalog(), json!({"items": []})),
        (SKILLS_CATALOG, json!({"items": []})),
    ]);
    let logger = Logger::default();
    run_registry_search_command(
        &logger,
        &io,
        &RegistryConfig::default(),
        "missing",
        None,
        None,
        false,
    )
    .await;
    assert_eq!(logger.logs(), ["No registry items match \"missing\"."]);
}

#[tokio::test]
async fn includes_official_implementation_and_docs_metadata_in_search_json() {
    let io = io_with(&[
        (
            &official_catalog(),
            json!({"items": [{
                "name": "channel/photon-imessage",
                "description": "iMessage",
                "meta": {"adam": {"docs": "/docs/channels/photon", "implementation": "native"}}
            }]}),
        ),
        (SKILLS_CATALOG, json!({"items": []})),
    ]);
    let logger = Logger::default();
    run_registry_search_command(
        &logger,
        &io,
        &RegistryConfig::default(),
        "imessage",
        None,
        None,
        true,
    )
    .await;
    let item = logger.json()["items"][0].clone();
    assert_eq!(item["name"], "channel/photon-imessage");
    assert_eq!(item["docs"], "/docs/channels/photon");
    assert_eq!(item["implementation"], "native");
}

#[tokio::test]
async fn emits_search_results_as_json() {
    let io = io_with(&[(ACME_CATALOG, json!({"items": [{"name": "browser"}]}))]);
    let logger = Logger::default();
    run_registry_search_command(&logger, &io, &acme(), "browser", Some("@acme"), None, true).await;
    assert_eq!(
        logger.json(),
        json!({
            "items": [{"registry": "@acme", "name": "browser", "addCommandArgument": "@acme/browser"}],
            "pagination": {"hasMore": false, "limit": 10, "offset": 0, "total": 1},
        })
    );
}

#[tokio::test]
async fn emits_json_when_every_registry_search_fails() {
    // Nothing is seeded, so the official catalog fetch fails.
    let io = FakeIo::new();
    let logger = Logger::default();
    let code =
        run_registry_list_command(&logger, &io, &RegistryConfig::default(), None, true).await;
    assert_eq!(code, 1);
    let output = logger.json();
    assert_eq!(output["items"], json!([]));
    assert_eq!(
        output["pagination"],
        json!({"hasMore": false, "limit": 100, "offset": 0, "total": 0})
    );
    assert_eq!(output["errors"][0]["registry"], official());
    assert_eq!(logger.errors().len(), 1);
    assert!(logger.errors()[0].starts_with(&format!("{}: ", official())));
}

#[tokio::test]
async fn reports_total_registry_failure_without_describing_it_as_an_empty_result() {
    let io = FakeIo::new();
    let logger = Logger::default();
    let code =
        run_registry_search_command(&logger, &io, &acme(), "browser", None, None, false).await;
    assert_eq!(code, 1);
    assert!(logger.logs().is_empty(), "{:?}", logger.logs());
    let errors = logger.errors();
    assert_eq!(errors.len(), 3, "{errors:?}");
    assert!(
        errors[0].starts_with(&format!("{}: ", official())),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error.starts_with("@acme: ")),
        "{errors:?}"
    );
}

#[tokio::test]
async fn prints_a_planning_oriented_registry_item_view() {
    let io = io_with(&[(
        &format!("{}/channel/photon-imessage.json", official()),
        json!({
            "name": "channel/photon-imessage",
            "type": "registry:item",
            "title": "Photon iMessage",
            "description": "Connect an adam agent to iMessage through Photon.",
            "files": [{"path": "channels/photon.rs", "target": "agent/channels/photon.rs", "type": "registry:file"}],
            "meta": {"adam": {
                "docs": "/docs/channels/photon",
                "implementation": "native",
                "setup": {"package": "adam", "bin": "adam", "args": ["integration", "setup", "photon"]}
            }}
        }),
    )]);
    let logger = Logger::default();
    let code = run_registry_view_command(
        &logger,
        &io,
        &RegistryConfig::default(),
        "channel/photon-imessage",
        false,
    )
    .await;
    assert_eq!(code, 0, "{:?}", logger.errors());
    let view = &logger.logs()[0];
    assert!(
        view.contains("Photon iMessage\nchannel/photon-imessage"),
        "{view}"
    );
    assert!(
        view.contains("Implementation  First-class adam channel"),
        "{view}"
    );
    assert!(
        view.contains(
            "Documentation   https://github.com/gethamster/adam/blob/main/docs/channels/photon.md"
        ),
        "{view}"
    );
}

#[tokio::test]
async fn prints_the_raw_registry_item_with_json() {
    let item = json!({"name": "browser", "type": "registry:item"});
    let io = io_with(&[(
        &format!("{}/extension/browser.json", official()),
        item.clone(),
    )]);
    let logger = Logger::default();
    let code = run_registry_view_command(
        &logger,
        &io,
        &RegistryConfig::default(),
        "extension/browser",
        true,
    )
    .await;
    assert_eq!(code, 0, "{:?}", logger.errors());
    let printed: Value = serde_json::from_str(&logger.logs()[0]).unwrap();
    assert_eq!(printed["name"], "browser");
    assert_eq!(printed["type"], "registry:item");
}
