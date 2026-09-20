//! `adam build`: compiles the agent binary, then freezes the compiled manifest.

use std::path::Path;

use crate::project::{adam_compile, cargo_build, resolve_project};
use crate::ui::{Theme, Tone, render_tagged_line};

pub fn run(root: &str, release: bool) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let executable = cargo_build(app_root, release, false)?;
    let manifest = adam_compile(&executable, app_root)?;
    println!(
        "{}",
        render_tagged_line(
            &theme,
            "build",
            Tone::Success,
            &format!("built output at {}", executable.display())
        )
    );
    println!(
        "{}",
        render_tagged_line(
            &theme,
            "build",
            Tone::Muted,
            &format!("compiled manifest at {}", manifest.display())
        )
    );
    Ok(0)
}
