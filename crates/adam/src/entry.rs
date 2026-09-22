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

#[cfg(test)]
mod tests {
    use super::*;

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
