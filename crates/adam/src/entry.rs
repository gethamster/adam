//! The agent binary entry point (`adam::main!()`).
//!
//! Subcommands: `serve` stands up the full HTTP deployment (compiled artifacts, durable store,
//! session runtime, worker, cron); `adam-worker` runs the durable worker with no listener;
//! `adam-invoke MESSAGE` runs one session in-process and prints its NDJSON stream;
//! `adam-compile [START_PATH]` writes the compiled manifest under `.adam/`; `adam-info` prints
//! the linked slots.

use adam_definitions::link::LinkedManifest;

use crate::compile::compile_linked;
use crate::link::linked_modules;

/// Runs the agent binary with the process arguments.
pub fn main(manifest: &'static LinkedManifest) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(code) = adam_sandbox::try_run_worker(&args) {
        std::process::exit(code);
    }
    let code = run(manifest, &args);
    if code != 0 {
        std::process::exit(code);
    }
}

/// The agent binary's usage text: every subcommand and the options `serve`, `adam-worker` and
/// `adam-invoke` accept (`ServeOptions::parse`).
pub const USAGE: &str = "\
usage: <agent> <command> [options]

commands:
  serve                 serve the agent over HTTP (sessions, channels, worker, cron)
  adam-worker, worker   run the durable workflow worker without an HTTP listener
  adam-invoke, invoke   run one session in-process and print its NDJSON stream
                        (<agent> invoke [--message] MESSAGE)
  adam-info, info       print the linked authored modules and resources
  adam-compile, compile write the compiled manifest under .adam/ (compile [START_PATH])
  help                  print this help

options (serve, worker, invoke):
  --dev, --development  development mode (dev deployment ids, local defaults)
  --port N              port to listen on (default $PORT, then 3000)
  --host HOST           interface to bind (default 127.0.0.1); combines with --port
  --bind HOST:PORT      full listen address; overrides --host and --port
  --app-root, --cwd DIR application root to serve
  --public-url URL      public base URL advertised to channels and callbacks
  -m, --message TEXT    the message `invoke` sends
  -h, --help            print this help
";

fn is_help_flag(arg: &str) -> bool {
    matches!(arg, "-h" | "--help" | "help")
}

/// Runs one invocation and returns the exit code.
pub fn run(manifest: &'static LinkedManifest, args: &[String]) -> i32 {
    let command = args
        .first()
        .map(String::as_str)
        .map(|command| match command {
            "worker" => "adam-worker",
            "invoke" => "adam-invoke",
            "info" => "adam-info",
            "compile" => "adam-compile",
            other => other,
        });
    if command.is_some_and(is_help_flag)
        || (command.is_some() && args[1..].iter().any(|arg| arg == "-h" || arg == "--help"))
    {
        print!("{USAGE}");
        return 0;
    }
    match command {
        Some("adam-compile") => {
            let start_path = args.get(1).cloned().unwrap_or_else(|| {
                manifest
                    .nodes
                    .first()
                    .map(|node| node.root.to_string())
                    .unwrap_or_else(|| ".".to_string())
            });
            match compile_linked(manifest, &start_path) {
                Ok(result) => {
                    for line in
                        adam_compiler::compile_agent::format_discover_warnings(&result.diagnostics)
                    {
                        eprintln!("{line}");
                    }
                    println!("{}", result.paths.compiled_manifest_path);
                    0
                }
                Err(error) => {
                    eprintln!("{error}");
                    1
                }
            }
        }
        Some("adam-info") => {
            println!(
                "adam {} ({} {})",
                env!("CARGO_PKG_VERSION"),
                manifest.generator.0,
                manifest.generator.1
            );
            for (path, module) in linked_modules(manifest) {
                let export = (module.export)();
                println!("{}\t{}\t{}", module.logical_path, export.kind(), path);
            }
            for node in manifest.nodes {
                for resource in node.resources {
                    let (kind, logical_path) = match resource {
                        adam_definitions::link::LinkedResource::Markdown {
                            logical_path, ..
                        } => ("markdown", *logical_path),
                        adam_definitions::link::LinkedResource::SkillPackage {
                            logical_path,
                            ..
                        } => ("skill-package", *logical_path),
                        adam_definitions::link::LinkedResource::Workspace {
                            logical_path, ..
                        } => ("workspace", *logical_path),
                    };
                    println!("{logical_path}\t{kind}\t{}", node.root);
                }
            }
            0
        }
        Some(command @ ("serve" | "adam-worker" | "adam-invoke")) => {
            let options = match crate::serve::ServeOptions::parse(&args[1..]) {
                Ok(options) => options,
                Err(error) => {
                    eprintln!("{error}");
                    return 2;
                }
            };
            match command {
                "serve" => crate::serve::block_on(crate::serve::run_serve(manifest, &options)),
                "adam-worker" => {
                    crate::serve::block_on(crate::serve::run_worker(manifest, &options))
                }
                _ => crate::serve::block_on(crate::serve::run_invoke(manifest, &options)),
            }
        }
        Some(other) => {
            eprintln!("unknown command `{other}`\n\n{USAGE}");
            2
        }
        None => {
            eprint!("{USAGE}");
            2
        }
    }
}

/// One member of an `agents/` workspace binary (`ADAM_WORKSPACE_AGENTS`, generated by
/// `adam_build::agent()` at a workspace root).
pub struct LinkedWorkspaceAgent {
    /// The `agents/<name>` directory name.
    pub name: &'static str,
    /// The member's app root at build time (`<workspace>/agents/<name>`).
    pub app_root: &'static str,
    pub manifest: &'static LinkedManifest,
}

impl std::fmt::Debug for LinkedWorkspaceAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinkedWorkspaceAgent")
            .field("name", &self.name)
            .field("app_root", &self.app_root)
            .finish_non_exhaustive()
    }
}

/// Runs a workspace binary: selects one member (see [`select_workspace_agent`]) and runs it like
/// a single-agent binary.
pub fn main_workspace(agents: &'static [LinkedWorkspaceAgent]) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(code) = adam_sandbox::try_run_worker(&args) {
        std::process::exit(code);
    }
    let env_app_root = std::env::var(crate::serve::APP_ROOT_ENV)
        .ok()
        .filter(|root| !root.trim().is_empty());
    let code = run_workspace(agents, &args, env_app_root.as_deref());
    if code != 0 {
        std::process::exit(code);
    }
}

/// [`run`] for a workspace binary. `--agent <name>` (removed before the command sees its
/// arguments) names the member; otherwise the app root the command is pointed at (`compile
/// START_PATH`, `--app-root`/`--cwd`, or `ADAM_APP_ROOT`) picks the member containing it, and a
/// workspace with a single member needs neither.
pub fn run_workspace(
    agents: &'static [LinkedWorkspaceAgent],
    args: &[String],
    env_app_root: Option<&str>,
) -> i32 {
    let Some(first) = agents.first() else {
        eprintln!("This binary links an agents/ workspace with no agents.");
        return 1;
    };
    let command = args.first().map(String::as_str);
    if command.is_none_or(is_help_flag) || args.iter().any(|arg| arg == "-h" || arg == "--help") {
        let code = run(first.manifest, args);
        if code == 0 {
            println!(
                "\nworkspace options:\n  --agent NAME          the agents/<name> member to run\n  serve --workspace     serve every member under /eve/<name> behind one listener"
            );
        }
        return code;
    }
    let (requested, mut args) = match take_agent_flag(args) {
        Ok(parsed) => parsed,
        Err(message) => {
            eprintln!("{message}");
            return 2;
        }
    };
    let command = args.first().cloned().unwrap_or_default();
    if command == "serve"
        && args
            .iter()
            .any(|arg| arg == crate::workspace_serve::WORKSPACE_FLAG)
    {
        if requested.is_some() {
            eprintln!("`serve --workspace` serves every agent; drop --agent.");
            return 2;
        }
        crate::link::register_workspace_peers(agents.iter().map(|peer| peer.manifest).collect());
        let rest: Vec<String> = args[1..]
            .iter()
            .filter(|arg| *arg != crate::workspace_serve::WORKSPACE_FLAG)
            .cloned()
            .collect();
        return crate::workspace_serve::run_workspace_serve(agents, &rest, env_app_root);
    }
    let compiles = matches!(command.as_str(), "compile" | "adam-compile");
    let serves = matches!(
        command.as_str(),
        "serve" | "worker" | "adam-worker" | "invoke" | "adam-invoke"
    );
    let explicit_root = if compiles {
        args.get(1).cloned()
    } else if serves {
        flag_value(&args, &["--app-root", "--cwd"])
    } else {
        None
    };
    let path_hint = explicit_root
        .clone()
        .or_else(|| serves.then(|| env_app_root.map(str::to_string)).flatten());
    let agent = match select_workspace_agent(agents, requested.as_deref(), path_hint.as_deref()) {
        Ok(agent) => agent,
        Err(message) => {
            eprintln!("{message}");
            return 2;
        }
    };
    // A member has no `Cargo.toml` of its own, so `serve` could not infer its app root from the
    // build-time agent root; point it at the member explicitly while that directory exists.
    if serves && path_hint.is_none() && std::path::Path::new(agent.app_root).is_dir() {
        args.push("--app-root".to_string());
        args.push(agent.app_root.to_string());
    }
    if compiles && args.len() == 1 {
        args.push(agent.app_root.to_string());
    }
    crate::link::register_workspace_peers(agents.iter().map(|peer| peer.manifest).collect());
    run(agent.manifest, &args)
}

fn take_agent_flag(args: &[String]) -> Result<(Option<String>, Vec<String>), String> {
    let mut requested = None;
    let mut rest = Vec::with_capacity(args.len());
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "--agent" {
            index += 1;
            let name = args
                .get(index)
                .ok_or_else(|| "--agent needs a value".to_string())?;
            requested = Some(name.clone());
        } else if let Some(name) = arg.strip_prefix("--agent=") {
            requested = Some(name.to_string());
        } else {
            rest.push(arg.clone());
        }
        index += 1;
    }
    Ok((requested, rest))
}

fn flag_value(args: &[String], names: &[&str]) -> Option<String> {
    args.iter()
        .position(|arg| names.contains(&arg.as_str()))
        .and_then(|index| args.get(index + 1).cloned())
}

fn available_agents(agents: &[LinkedWorkspaceAgent]) -> String {
    agents
        .iter()
        .map(|agent| agent.name)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Whether `path` lies inside `agent`'s app root: by filesystem location, or (for a binary run
/// away from its build tree, such as a container) by an `agents/<name>` ancestor.
fn contains_path(agent: &LinkedWorkspaceAgent, path: &std::path::Path) -> bool {
    let canonical =
        |path: &std::path::Path| std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if canonical(path).starts_with(canonical(std::path::Path::new(agent.app_root))) {
        return true;
    }
    path.ancestors().any(|ancestor| {
        ancestor.file_name().is_some_and(|name| name == agent.name)
            && ancestor
                .parent()
                .and_then(std::path::Path::file_name)
                .is_some_and(|parent| parent == "agents")
    })
}

/// Picks the member a workspace binary runs (eve `cli/agent-command.ts` `selectWorkspaceAgent`):
/// the one named by `requested`, else the one containing `path_hint`, else the only member.
pub fn select_workspace_agent<'a>(
    agents: &'a [LinkedWorkspaceAgent],
    requested: Option<&str>,
    path_hint: Option<&str>,
) -> Result<&'a LinkedWorkspaceAgent, String> {
    if let Some(requested) = requested {
        return agents
            .iter()
            .find(|agent| agent.name == requested)
            .ok_or_else(|| {
                format!(
                    "Unknown agent {}. Available agents: {}.",
                    serde_json::to_string(requested).unwrap_or_default(),
                    available_agents(agents)
                )
            });
    }
    if let Some(path) = path_hint
        && let Some(agent) = agents
            .iter()
            .find(|agent| contains_path(agent, std::path::Path::new(path)))
    {
        return Ok(agent);
    }
    match agents {
        [only] => Ok(only),
        _ => Err(format!(
            "This command requires a specific agent. Pass --agent <name>. Available agents: {}.",
            available_agents(agents)
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static WORKSPACE: [LinkedWorkspaceAgent; 2] = [
        LinkedWorkspaceAgent {
            name: "research",
            app_root: "/repo/agents/research",
            manifest: &EMPTY,
        },
        LinkedWorkspaceAgent {
            name: "support",
            app_root: "/repo/agents/support",
            manifest: &EMPTY,
        },
    ];

    #[test]
    fn a_workspace_binary_selects_the_named_agent() {
        let agent = select_workspace_agent(&WORKSPACE, Some("support"), None).unwrap();
        assert_eq!(agent.name, "support");
    }

    #[test]
    fn a_workspace_binary_reports_available_agents_for_an_unknown_name() {
        assert_eq!(
            select_workspace_agent(&WORKSPACE, Some("missing"), None).unwrap_err(),
            "Unknown agent \"missing\". Available agents: research, support."
        );
    }

    #[test]
    fn a_workspace_binary_requires_an_agent_when_the_path_names_none() {
        for hint in [None, Some("/repo"), Some("/elsewhere")] {
            assert_eq!(
                select_workspace_agent(&WORKSPACE, None, hint).unwrap_err(),
                "This command requires a specific agent. Pass --agent <name>. Available agents: research, support.",
                "{hint:?}"
            );
        }
    }

    #[test]
    fn a_workspace_binary_selects_the_member_containing_the_app_root() {
        for (hint, name) in [
            ("/repo/agents/support", "support"),
            ("/repo/agents/research/agent", "research"),
            // A relocated tree (a container image) still names the member.
            ("/app/agents/support", "support"),
        ] {
            let agent = select_workspace_agent(&WORKSPACE, None, Some(hint)).unwrap();
            assert_eq!(agent.name, name, "{hint}");
        }
    }

    #[test]
    fn a_workspace_binary_selects_its_only_agent() {
        let agent = select_workspace_agent(&WORKSPACE[1..], None, None).unwrap();
        assert_eq!(agent.name, "support");
    }

    #[test]
    fn a_workspace_binary_strips_the_agent_flag_and_rejects_a_bad_one() {
        assert_eq!(
            run_workspace(&WORKSPACE, &args(&["info", "--agent", "nope"]), None),
            2
        );
        assert_eq!(run_workspace(&WORKSPACE, &args(&["info"]), None), 2);
        assert_eq!(
            run_workspace(&WORKSPACE, &args(&["info", "--agent"]), None),
            2
        );
        assert_eq!(
            run_workspace(&WORKSPACE, &args(&["info", "--agent=support"]), None),
            0
        );
        assert_eq!(run_workspace(&WORKSPACE, &args(&["--help"]), None), 0);
    }

    #[test]
    fn workspace_serve_refuses_an_agent_and_unknown_flags() {
        assert_eq!(
            run_workspace(
                &WORKSPACE,
                &args(&["serve", "--workspace", "--agent", "support"]),
                None
            ),
            2
        );
        assert_eq!(
            run_workspace(
                &WORKSPACE,
                &args(&["serve", "--workspace", "--bogus"]),
                None
            ),
            2
        );
    }

    static EMPTY: LinkedManifest = LinkedManifest {
        generator: ("test", "0"),
        discovery_json: "{}",
        module_map_source: "",
        packages: &[],
        nodes: &[],
    };

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn help_flags_print_usage_and_exit_zero() {
        for flags in [
            &["--help"][..],
            &["-h"],
            &["help"],
            &["serve", "--help"],
            &["worker", "-h"],
            &["adam-invoke", "--help"],
        ] {
            assert_eq!(run(&EMPTY, &args(flags)), 0, "{flags:?}");
        }
    }

    #[test]
    fn usage_lists_every_command() {
        for command in ["serve", "worker", "invoke", "info", "compile", "--help"] {
            assert!(USAGE.contains(command), "{command}");
        }
    }

    #[test]
    fn unknown_commands_and_no_command_exit_two() {
        assert_eq!(run(&EMPTY, &args(&["bogus"])), 2);
        assert_eq!(run(&EMPTY, &[]), 2);
    }
}
