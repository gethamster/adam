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

/// The agent binary's usage text, printed by `--help`/`-h`/`help` (stdout, exit 0) and when no
/// subcommand is given (stderr, exit 2).
pub const USAGE: &str =
    "usage: <agent> serve [--dev] [--port N] [--host HOST] [--bind HOST:PORT] [--app-root DIR]
       <agent> adam-worker [--app-root DIR]
       <agent> adam-compile [START_PATH]
       <agent> adam-info
       <agent> adam-invoke MESSAGE";

fn wants_help(args: &[String]) -> bool {
    args.iter().any(|arg| arg == "--help" || arg == "-h")
}

/// Runs one invocation and returns the exit code.
pub fn run(manifest: &'static LinkedManifest, args: &[String]) -> i32 {
    if matches!(args.first().map(String::as_str), Some("help")) || wants_help(args) {
        println!("{USAGE}");
        return 0;
    }
    match args.first().map(String::as_str) {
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
            eprintln!(
                "unknown command `{other}`; expected serve, adam-compile, adam-worker, adam-info or adam-invoke"
            );
            2
        }
        None => {
            eprintln!("{USAGE}");
            2
        }
    }
}
