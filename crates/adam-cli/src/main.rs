//! The `adam` command line (`cli/run.ts`).
//!
//! The CLI reads process configuration and spawns cargo; it never runs inside a workflow body.
#![allow(clippy::disallowed_methods)]

mod build;
mod info;
mod init;
mod project;
mod set;
mod start;
mod ui;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "adam",
    version,
    about = "Build and run an adam agent application."
)]
struct Cli {
    /// Project directory (defaults to the current directory).
    #[arg(long, global = true)]
    cwd: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Create a new adam agent, or add one to an existing project directory.
    Init {
        target: Option<String>,
        /// Set the agent model (provider/model-id)
        #[arg(long)]
        model: Option<String>,
        /// Set reasoning (provider-default|none|minimal|low|medium|high|xhigh)
        #[arg(long)]
        reasoning: Option<String>,
        /// Package name (defaults to the target directory name)
        #[arg(long)]
        name: Option<String>,
        /// Use path dependencies on an adam checkout instead of published crates
        #[arg(long, env = "ADAM_PATH")]
        adam_path: Option<String>,
        /// Accepted for compatibility; has no effect
        #[arg(short = 'y', long)]
        yes: bool,
    },
    /// Build the current adam application.
    Build {
        /// Build with the release profile
        #[arg(long)]
        release: bool,
    },
    /// Print resolved application information.
    Info {
        /// Output as JSON
        #[arg(long)]
        json: bool,
        /// Skip `cargo build` and use the existing binary and artifacts
        #[arg(long)]
        no_build: bool,
    },
    /// Build the agent and serve it in the foreground.
    Start {
        /// Build with the release profile
        #[arg(long)]
        release: bool,
        /// Port to listen on
        #[arg(long)]
        port: Option<String>,
        /// Bind address (host:port); overrides --port
        #[arg(long)]
        bind: Option<String>,
        /// Skip freezing the compiled manifest and run the built binary as-is
        #[arg(long)]
        no_build: bool,
    },
    /// Build the agent and serve it as a development server.
    Dev {
        /// Port to listen on
        #[arg(long)]
        port: Option<String>,
        /// Bind address (host:port); overrides --port
        #[arg(long)]
        bind: Option<String>,
        /// Skip freezing the compiled manifest and run the built binary as-is
        #[arg(long)]
        no_build: bool,
    },
    /// Change root agent model settings.
    Set {
        /// Set the agent model (provider/model-id)
        #[arg(long)]
        model: Option<String>,
        /// Set reasoning (provider-default|none|minimal|low|medium|high|xhigh)
        #[arg(long)]
        reasoning: Option<String>,
    },
}

fn main() {
    let cli = Cli::parse();
    let root = cli.cwd.clone().unwrap_or_else(|| {
        std::env::current_dir()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| ".".into())
    });
    let outcome = match cli.command {
        None => {
            eprintln!("usage: adam <init|build|start|dev|info|set> (run `adam --help`)");
            Ok(2)
        }
        Some(Command::Init {
            target,
            model,
            reasoning,
            name,
            adam_path,
            yes,
        }) => {
            if yes {
                eprintln!("warning: --yes has no effect for adam init.");
            }
            init::run(init::InitOptions {
                root: root.clone(),
                target,
                model,
                reasoning,
                name,
                adam_path,
            })
        }
        Some(Command::Build { release }) => build::run(&root, release),
        Some(Command::Start {
            release,
            port,
            bind,
            no_build,
        }) => start::run(start::StartOptions {
            root: root.clone(),
            development: false,
            release,
            port,
            bind,
            no_build,
        }),
        Some(Command::Dev {
            port,
            bind,
            no_build,
        }) => start::run(start::StartOptions {
            root: root.clone(),
            development: true,
            release: false,
            port,
            bind,
            no_build,
        }),
        Some(Command::Info { json, no_build }) => info::run(&root, json, no_build),
        Some(Command::Set { model, reasoning }) => set::run(&root, model, reasoning),
    };
    match outcome {
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(1);
        }
    }
}
