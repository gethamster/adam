//! The agent binary entry point (`adam::main!()`).
//!
//! Subcommands: `adam-compile [START_PATH]` writes the compiled manifest under `.adam/`;
//! `adam-info` prints the linked slots; `serve` starts the runtime (arrives with the runtime
//! tier).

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

/// Runs one invocation and returns the exit code.
pub fn run(manifest: &'static LinkedManifest, args: &[String]) -> i32 {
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
        Some("serve") | Some("adam-worker") => {
            eprintln!(
                "The adam runtime is not linked into this build yet; only `adam-compile` and `adam-info` are available."
            );
            2
        }
        Some(other) => {
            eprintln!("unknown command `{other}`; expected adam-compile, adam-info or serve");
            2
        }
        None => {
            eprintln!("usage: <agent> adam-compile [START_PATH] | adam-info | serve");
            2
        }
    }
}
