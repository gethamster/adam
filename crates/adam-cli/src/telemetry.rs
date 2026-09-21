//! `adam telemetry status|enable|disable|flush` (`cli/telemetry/command.ts`).
//!
//! adam ships no analytics backend (eve's is a Vercel-internal collector); the enable/disable
//! preference is still real and durable (`~/.adam/telemetry.json`, mirroring where eve keeps its
//! own machine-level preference), so a project or script that checks it gets a truthful answer.
//! `flush <payload>` — eve's hidden command a detached child process calls to deliver one last
//! batch on exit — has nothing to deliver to here and is accepted as a no-op for compatibility.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Default)]
struct Preference {
    enabled: bool,
}

fn preference_path() -> Option<PathBuf> {
    dirs_home().map(|home| home.join(".adam").join("telemetry.json"))
}

fn dirs_home() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

fn read_preference() -> Preference {
    let Some(path) = preference_path() else {
        return Preference::default();
    };
    std::fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default()
}

fn write_preference(preference: &Preference) -> anyhow::Result<()> {
    let Some(path) = preference_path() else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, serde_json::to_string_pretty(preference)?)?;
    Ok(())
}

pub fn status() -> anyhow::Result<i32> {
    let preference = read_preference();
    println!(
        "Telemetry status: {}",
        if preference.enabled {
            "Enabled"
        } else {
            "Disabled"
        }
    );
    Ok(0)
}

pub fn enable() -> anyhow::Result<i32> {
    write_preference(&Preference { enabled: true })?;
    println!("Telemetry collection enabled.");
    Ok(0)
}

pub fn disable() -> anyhow::Result<i32> {
    write_preference(&Preference { enabled: false })?;
    println!("Telemetry collection disabled. No data will be collected from this machine.");
    Ok(0)
}

pub fn flush(_payload: &str) -> anyhow::Result<i32> {
    Ok(0)
}
