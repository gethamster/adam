//! `adam channels list` (`cli/commands/channels.ts`): the user-authored channels under the agent
//! root's `channels/` directory (`listAuthoredChannels`, `setup/scaffold/update/channels.ts`).
//!
//! Like eve, this reads the authored tree rather than the compiled route plan, so it needs no
//! build and never reports the framework-supplied default `eve` channel or its routes.

use std::path::Path;

use serde_json::json;

use crate::project::resolve_project;

/// The authored module extensions a channel file may use.
const MODULE_EXTENSIONS: [&str; 1] = [".rs"];

fn module_base_name(file_name: &str) -> Option<&str> {
    MODULE_EXTENSIONS
        .iter()
        .find_map(|extension| file_name.strip_suffix(extension))
        .filter(|base| !base.is_empty() && *base != "mod")
}

/// Channel names authored under `<agent_root>/channels`, sorted: a flat `<name>.rs` module, or a
/// `<name>/` folder holding a `connection.rs` module (`listAuthoredChannels`).
pub fn list_authored_channels(agent_root: &Path) -> std::io::Result<Vec<String>> {
    let entries = match std::fs::read_dir(agent_root.join("channels")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut channels = Vec::new();
    for entry in entries {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if file_type.is_file() {
            if let Some(base) = module_base_name(&name) {
                channels.push(base.to_string());
            }
            continue;
        }
        if file_type.is_dir() {
            // Skip unreadable directories.
            let Ok(inner) = std::fs::read_dir(entry.path()) else {
                continue;
            };
            let has_connection = inner.flatten().any(|inner| {
                module_base_name(&inner.file_name().to_string_lossy()) == Some("connection")
            });
            if has_connection {
                channels.push(name);
            }
        }
    }
    channels.sort();
    Ok(channels)
}

pub fn run(root: &str, json: bool) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    let channels = list_authored_channels(Path::new(&project.agent_root))?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({ "channels": channels }))?
        );
        return Ok(0);
    }
    if channels.is_empty() {
        println!("No channels defined. Run `adam add <channel>` to add one.");
        return Ok(0);
    }
    for name in &channels {
        println!("{name}");
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve: "recognizes flat channel modules and folder connection modules"
    /// (setup/scaffold/index.integration.test.ts).
    #[test]
    fn recognizes_flat_channel_modules_and_folder_connection_modules() {
        let dir = tempfile::tempdir().unwrap();
        let agent_root = dir.path().join("agent");
        std::fs::create_dir_all(agent_root.join("channels/slack")).unwrap();
        std::fs::write(agent_root.join("channels/slack/connection.rs"), "").unwrap();
        std::fs::write(agent_root.join("channels/email.rs"), "").unwrap();
        std::fs::create_dir_all(agent_root.join("channels/notes")).unwrap();
        std::fs::write(agent_root.join("channels/notes/README.md"), "").unwrap();
        std::fs::write(agent_root.join("channels/README.md"), "").unwrap();

        assert_eq!(
            list_authored_channels(&agent_root).unwrap(),
            vec!["email".to_string(), "slack".to_string()]
        );
    }

    #[test]
    fn a_missing_channels_directory_lists_nothing() {
        let dir = tempfile::tempdir().unwrap();
        assert!(list_authored_channels(dir.path()).unwrap().is_empty());
    }
}
