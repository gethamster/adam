//! `adam logs show|ls` (`cli/commands/logs.ts`): inspects `adam dev`'s own `.adam/logs` sink —
//! the supervisor's transaction log (`dev.log`) and every worker generation's stdout/stderr
//! (`worker-<generation>.log`), written by [`crate::dev::worker`].

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use anyhow::{Context, anyhow};
use serde_json::json;

use crate::ui::{Theme, Tone, render_tagged_line};

fn logs_dir(app_root: &Path) -> PathBuf {
    app_root.join(".adam/logs")
}

fn log_id(path: &Path) -> String {
    path.file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn list_entries(app_root: &Path) -> anyhow::Result<Vec<(String, PathBuf, SystemTime)>> {
    let dir = logs_dir(app_root);
    let mut entries = Vec::new();
    let Ok(read_dir) = std::fs::read_dir(&dir) else {
        return Ok(entries);
    };
    for entry in read_dir {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("log") {
            continue;
        }
        let modified = entry
            .metadata()
            .and_then(|m| m.modified())
            .unwrap_or(SystemTime::UNIX_EPOCH);
        entries.push((log_id(&path), path, modified));
    }
    entries.sort_by_key(|entry| std::cmp::Reverse(entry.2));
    Ok(entries)
}

pub fn ls(root: &str, json: bool) -> anyhow::Result<i32> {
    let entries = list_entries(Path::new(root))?;
    if json {
        let value: Vec<_> = entries
            .iter()
            .map(|(id, path, modified)| {
                json!({
                    "id": id,
                    "path": path.display().to_string(),
                    "modifiedMs": modified.duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0),
                })
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }
    let theme = Theme::detect();
    if entries.is_empty() {
        println!("No logs yet; run `adam dev` first.");
        return Ok(0);
    }
    for (id, _, _) in &entries {
        println!("{}", render_tagged_line(&theme, "logs", Tone::Info, id));
    }
    Ok(0)
}

pub fn show(
    root: &str,
    log_id_arg: Option<String>,
    dump: bool,
    events: bool,
) -> anyhow::Result<i32> {
    let app_root = Path::new(root);
    let entries = list_entries(app_root)?;
    let target = match &log_id_arg {
        Some(id) => entries
            .iter()
            .find(|(entry_id, _, _)| entry_id == id)
            .ok_or_else(|| {
                anyhow!("no log named `{id}`; run `adam logs ls` to see what's available")
            })?,
        None => entries
            .first()
            .ok_or_else(|| anyhow!("no logs yet; run `adam dev` first"))?,
    };
    let content = std::fs::read_to_string(&target.1)
        .with_context(|| format!("cannot read {}", target.1.display()))?;
    if dump {
        println!("# {} ({})", target.0, target.1.display());
    }
    print!("{content}");
    if events {
        eprintln!(
            "note: --events has no adam equivalent yet (adam's session events live in `.adam/traces`; see `adam traces`)."
        );
    }
    Ok(0)
}
