//! `adam extension init|build` (`cli/commands/extension-{init,build}.ts`), wired to
//! `adam-extension`.

use std::path::{Path, PathBuf};

use adam_extension::{InitOptions, build_extension, init_extension};
use anyhow::anyhow;

use crate::ui::{Theme, Tone, render_tagged_line};

pub fn init(
    root: &str,
    target: Option<String>,
    yes: bool,
    adam_path: Option<String>,
) -> anyhow::Result<i32> {
    if yes {
        eprintln!("warning: --yes has no effect for adam extension init.");
    }
    let theme = Theme::detect();
    let target_dir = match &target {
        Some(target) => PathBuf::from(root).join(target),
        None => PathBuf::from(root),
    };
    let crate_name = target_dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "extension".to_string());
    let adam_path = adam_path.map(|path| {
        let path = PathBuf::from(path);
        std::path::absolute(&path).unwrap_or(path)
    });
    match init_extension(
        &target_dir,
        InitOptions {
            crate_name,
            adam_path,
        },
    ) {
        Ok(outcome) => {
            println!(
                "{}",
                render_tagged_line(
                    &theme,
                    "extension",
                    Tone::Success,
                    &format!("created extension at {}", outcome.crate_root.display())
                )
            );
            for file in &outcome.files {
                println!("  {}", file.display());
            }
            Ok(0)
        }
        Err(error) => {
            eprintln!("{error}");
            Ok(1)
        }
    }
}

pub fn build(root: &str) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let crate_root = Path::new(root);
    if !crate_root.join("Cargo.toml").exists() {
        return Err(anyhow!("{} has no Cargo.toml", crate_root.display()));
    }
    match build_extension(crate_root) {
        Ok(outcome) => {
            println!(
                "{}",
                render_tagged_line(
                    &theme,
                    "extension",
                    Tone::Success,
                    &format!(
                        "built extension distribution at {}",
                        outcome.dist_root.display()
                    )
                )
            );
            Ok(0)
        }
        Err(error) => {
            eprintln!("{error}");
            Ok(1)
        }
    }
}
