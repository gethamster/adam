//! `adam start`: build the agent binary, freeze its compiled manifest, then run the binary's own
//! `serve` entry point in the foreground.
//!
//! `adam dev` used to share this path (`--dev` passed straight through to `serve`); it now runs
//! through [`crate::dev`]'s supervisor instead (public proxy, file watcher, rebuild transaction),
//! which drives [`crate::dev::worker::Worker`] rather than this one-shot foreground handoff.

use std::path::Path;

use crate::project::{
    adam_compile, built_executable, cargo_build, exec_serve, package_name, resolve_project,
};
use crate::ui::{Theme, Tone, render_tagged_line};

pub struct StartOptions {
    pub root: String,
    pub release: bool,
    pub port: Option<String>,
    /// Host interface to bind (`eve start --host`).
    pub host: Option<String>,
    pub bind: Option<String>,
    /// Skip `cargo build`/`adam-compile` and run the binary that is already built.
    pub no_build: bool,
    /// Disable authored schedules on this production replica (Eve #5056).
    pub no_schedules: bool,
}

/// `adam start` at an `agents/` workspace root with no `--agent`: build the one workspace binary,
/// freeze every member's manifest (`adam build`'s workspace branch), then run `serve --workspace`,
/// which mounts each member under `/eve/<name>` behind one listener with the landing page at `/`.
pub fn run_workspace(options: StartOptions) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let root = Path::new(&options.root);
    let executable = if options.no_build {
        built_executable(root, &package_name(root)?, options.release)?
    } else {
        crate::build::run(&options.root, options.release, None)?;
        built_executable(root, &package_name(root)?, options.release)?
    };
    let mut args = vec!["--workspace".to_string()];
    args.extend(listen_args(&options));
    if options.no_schedules
        || adam_definitions::schedule::schedules_disabled_value(
            std::env::var(adam_definitions::schedule::SCHEDULES_DISABLED_ENV)
                .ok()
                .as_deref(),
        )
    {
        eprintln!("schedules disabled");
    }
    eprintln!(
        "{}",
        render_tagged_line(
            &theme,
            "start",
            Tone::Muted,
            &format!(
                "serving every agent in {} with {}",
                root.display(),
                executable.display()
            )
        )
    );
    exec_serve(&executable, root, &args)
}

/// The `serve` arguments `adam start` forwards its listen options as (eve passes `host`/`port`
/// to the production start host).
pub fn listen_args(options: &StartOptions) -> Vec<String> {
    let mut args: Vec<String> = Vec::new();
    if options.no_schedules {
        args.push("--no-schedules".into());
    }
    if let Some(host) = &options.host {
        args.push("--host".into());
        args.push(host.clone());
    }
    if let Some(port) = &options.port {
        args.push("--port".into());
        args.push(port.clone());
    }
    if let Some(bind) = &options.bind {
        args.push("--bind".into());
        args.push(bind.clone());
    }
    args
}

pub fn run(options: StartOptions) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let project = resolve_project(&options.root)?;
    let app_root = Path::new(&project.app_root);
    let executable = if options.no_build {
        built_executable(app_root, &package_name(app_root)?, options.release)?
    } else {
        let executable = cargo_build(app_root, options.release, false)?;
        adam_compile(&executable, app_root)?;
        executable
    };
    let args = listen_args(&options);
    if options.no_schedules
        || adam_definitions::schedule::schedules_disabled_value(
            std::env::var(adam_definitions::schedule::SCHEDULES_DISABLED_ENV)
                .ok()
                .as_deref(),
        )
    {
        eprintln!("schedules disabled");
    }
    eprintln!(
        "{}",
        render_tagged_line(
            &theme,
            "start",
            Tone::Muted,
            &format!("serving {}", executable.display())
        )
    );
    exec_serve(&executable, app_root, &args)
}
