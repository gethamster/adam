//! `adam start` and `adam dev` (minimal): build the agent binary, freeze its compiled manifest,
//! then run the binary's own `serve` entry point in the foreground.
//!
//! `adam dev`'s supervisor half — the reverse proxy, the file watcher, the rebuild transaction,
//! the dev routes and the TUI — is a later tier. What is here is the part every one of those
//! layers ultimately drives: one built binary serving one deployment.

use std::path::Path;

use crate::project::{adam_compile, cargo_build, exec_serve, resolve_project};
use crate::ui::{Theme, Tone, render_tagged_line};

pub struct StartOptions {
    pub root: String,
    pub development: bool,
    pub release: bool,
    pub port: Option<String>,
    pub bind: Option<String>,
    /// Skip `cargo build`/`adam-compile` and run the binary that is already built.
    pub no_build: bool,
}

pub fn run(options: StartOptions) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let project = resolve_project(&options.root)?;
    let app_root = Path::new(&project.app_root);
    let executable = cargo_build(app_root, options.release, false)?;
    if !options.no_build {
        adam_compile(&executable, app_root)?;
    }
    let mut args: Vec<String> = Vec::new();
    if options.development {
        args.push("--dev".into());
    }
    if let Some(port) = &options.port {
        args.push("--port".into());
        args.push(port.clone());
    }
    if let Some(bind) = &options.bind {
        args.push("--bind".into());
        args.push(bind.clone());
    }
    let label = if options.development { "dev" } else { "start" };
    eprintln!(
        "{}",
        render_tagged_line(
            &theme,
            label,
            Tone::Muted,
            &format!("serving {}", executable.display())
        )
    );
    exec_serve(&executable, app_root, &args)
}
