//! Interactive and non-interactive install target selection
//! (`eve-buzz-acp-adapter/src/install-flow.ts`).

use std::io::Write;
use std::path::{Path, PathBuf};

use url::Url;

/// A chosen install target: a local directory (this adapter spawns `adam-bin info`/`acp` in it)
/// or a deployed URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstallTarget {
    Local { directory: PathBuf },
    Remote { url: String },
}

/// A minimal prompter seam [`crate::install_flow::choose_install_target`] and
/// [`confirm_install`] drive, matching eve's `InstallPrompter` interface. See the crate docs for
/// why this is a small hand-rolled prompter rather than a shared wizard framework crate.
pub trait InstallPrompter: Send + Sync {
    fn intro(&self, title: &str, subtitle: &str);
    fn outro(&self, message: &str);
    fn text(&self, message: &str, default_value: Option<&str>) -> Result<String, crate::BoxError>;
    /// `options` are `(value, label)` pairs; returns the chosen value.
    fn select(&self, message: &str, options: &[(&str, &str)]) -> Result<String, crate::BoxError>;
    fn log_success(&self, message: &str);
    fn log_info(&self, message: &str);
}

/// A stdin/stdout prompter for a real terminal session.
pub struct TerminalPrompter;

impl InstallPrompter for TerminalPrompter {
    fn intro(&self, title: &str, subtitle: &str) {
        println!("\n{title}\n{subtitle}\n");
    }

    fn outro(&self, message: &str) {
        println!("\n{message}\n");
    }

    fn text(&self, message: &str, default_value: Option<&str>) -> Result<String, crate::BoxError> {
        loop {
            match default_value {
                Some(default_value) => print!("{message} [{default_value}]: "),
                None => print!("{message}: "),
            }
            std::io::stdout().flush()?;
            let mut line = String::new();
            std::io::stdin().read_line(&mut line)?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                if let Some(default_value) = default_value {
                    return Ok(default_value.to_string());
                }
                println!("Enter a value.");
                continue;
            }
            return Ok(trimmed.to_string());
        }
    }

    fn select(&self, message: &str, options: &[(&str, &str)]) -> Result<String, crate::BoxError> {
        loop {
            println!("{message}");
            for (index, (_, label)) in options.iter().enumerate() {
                println!("  {}) {label}", index + 1);
            }
            print!("> ");
            std::io::stdout().flush()?;
            let mut line = String::new();
            std::io::stdin().read_line(&mut line)?;
            let trimmed = line.trim();
            if let Ok(choice) = trimmed.parse::<usize>()
                && choice >= 1
                && choice <= options.len()
            {
                return Ok(options[choice - 1].0.to_string());
            }
            println!("Enter a number between 1 and {}.", options.len());
        }
    }

    fn log_success(&self, message: &str) {
        println!("✓ {message}");
    }

    fn log_info(&self, message: &str) {
        println!("  {message}");
    }
}

/// Classifies a bare CLI argument as a local directory or a remote URL, matching eve's
/// `classifyTarget`.
pub fn classify_target(value: &str, cwd: &Path) -> Result<InstallTarget, crate::BoxError> {
    if looks_like_remote_target(value) {
        return classify_remote_target(value);
    }
    Ok(InstallTarget::Local {
        directory: resolve_path(cwd, value),
    })
}

/// `cwd.join(value)` followed by a `.`/`..` component collapse, matching Node's `path.resolve`
/// closely enough for a display/spawn `cwd` (not a security boundary): a relative `value` is
/// joined onto `cwd`, an absolute one replaces it, and `.`/`..` segments are collapsed.
fn resolve_path(cwd: &Path, value: &str) -> PathBuf {
    let joined = if Path::new(value).is_absolute() {
        PathBuf::from(value)
    } else {
        cwd.join(value)
    };
    let mut normalized = PathBuf::new();
    for component in joined.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

/// Classifies a value already known to be a remote target, validating scheme and requiring HTTPS
/// unless the target is loopback, matching eve's `classifyRemoteTarget`.
pub fn classify_remote_target(value: &str) -> Result<InstallTarget, crate::BoxError> {
    let input = value.trim();
    let candidate = if has_url_scheme(input) {
        input.to_string()
    } else {
        format!("https://{input}")
    };
    let url = Url::parse(&candidate).map_err(|error| format!("invalid URL: {error}"))?;
    if url.scheme() != "https" && url.scheme() != "http" {
        return Err("Remote adam URLs must use HTTP or HTTPS".into());
    }
    if url.scheme() == "http" && !is_loopback_url(&url) {
        return Err("Remote adam URLs must use HTTPS unless they target loopback".into());
    }
    // `Url::to_string()` always renders a trailing `/` for an empty path (RFC 3986); strip
    // exactly one, matching eve's `url.toString().replace(/\/$/, "")`.
    let mut normalized = url.to_string();
    if normalized.ends_with('/') {
        normalized.pop();
    }
    Ok(InstallTarget::Remote { url: normalized })
}

/// Resolves the install target: the explicit target if given, otherwise an interactive prompt
/// sequence, matching eve's `chooseInstallTarget`.
pub fn choose_install_target(
    cwd: &Path,
    explicit_target: Option<InstallTarget>,
    interactive: bool,
    prompter: Option<&dyn InstallPrompter>,
) -> Result<InstallTarget, crate::BoxError> {
    if let Some(target) = explicit_target {
        return Ok(target);
    }
    let (Some(prompter), true) = (prompter, interactive) else {
        return Err(
            "Specify --local <directory> or --url <url> for non-interactive install".into(),
        );
    };

    let mode = prompter.select(
        "Where does your adam agent run?",
        &[
            (
                "local",
                "Local directory — launch and supervise adam locally",
            ),
            ("remote", "Deployed URL — connect to an existing deployment"),
        ],
    )?;
    if mode == "local" {
        let directory =
            prompter.text("adam application directory", Some(&cwd.to_string_lossy()))?;
        return Ok(InstallTarget::Local {
            directory: resolve_path(cwd, &directory),
        });
    }
    let url = prompter.text("adam deployment URL", None)?;
    classify_remote_target(&url)
}

/// Confirms an install (or requires `--yes` outside an interactive session), matching eve's
/// `confirmInstall`.
pub fn confirm_install(
    interactive: bool,
    yes: bool,
    prompter: Option<&dyn InstallPrompter>,
) -> Result<bool, crate::BoxError> {
    if yes {
        return Ok(true);
    }
    let (Some(prompter), true) = (prompter, interactive) else {
        return Err("Pass --yes to confirm a non-interactive install".into());
    };
    let choice = prompter.select(
        "Install the adam Buzz harness?",
        &[("install", "Install"), ("cancel", "Cancel")],
    )?;
    Ok(choice == "install")
}

fn looks_like_remote_target(value: &str) -> bool {
    let input = value.trim();
    if has_url_scheme(input) {
        return true;
    }
    if input.starts_with("./")
        || input.starts_with("../")
        || input.starts_with('/')
        || input.starts_with('~')
        || input.starts_with('\\')
    {
        return false;
    }
    let authority = input.split('/').next().unwrap_or("");
    authority == "localhost" || authority.starts_with("localhost:") || authority.contains('.')
}

fn has_url_scheme(value: &str) -> bool {
    match value.find("://") {
        Some(index) => {
            let scheme = &value[..index];
            !scheme.is_empty()
                && scheme
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
        }
        None => false,
    }
}

fn is_loopback_url(url: &Url) -> bool {
    url.scheme() == "http"
        && matches!(
            url.host_str(),
            Some("localhost") | Some("127.0.0.1") | Some("[::1]")
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ScriptedPrompter {
        answers: std::sync::Mutex<Vec<&'static str>>,
    }

    impl ScriptedPrompter {
        fn new(answers: Vec<&'static str>) -> Self {
            Self {
                answers: std::sync::Mutex::new(answers),
            }
        }
    }

    impl InstallPrompter for ScriptedPrompter {
        fn intro(&self, _title: &str, _subtitle: &str) {}
        fn outro(&self, _message: &str) {}
        fn text(
            &self,
            _message: &str,
            _default_value: Option<&str>,
        ) -> Result<String, crate::BoxError> {
            Ok(self.answers.lock().unwrap().remove(0).to_string())
        }
        fn select(
            &self,
            _message: &str,
            _options: &[(&str, &str)],
        ) -> Result<String, crate::BoxError> {
            Ok(self.answers.lock().unwrap().remove(0).to_string())
        }
        fn log_success(&self, _message: &str) {}
        fn log_info(&self, _message: &str) {}
    }

    #[test]
    fn classifies_local_directories_and_secure_remote_urls() {
        assert_eq!(
            classify_target("./weather", Path::new("/workspace")).unwrap(),
            InstallTarget::Local {
                directory: PathBuf::from("/workspace/weather")
            }
        );
        assert_eq!(
            classify_target("https://agent.example.com/", Path::new("/workspace")).unwrap(),
            InstallTarget::Remote {
                url: "https://agent.example.com".to_string()
            }
        );
        assert_eq!(
            classify_target("agent.example.com", Path::new("/workspace")).unwrap(),
            InstallTarget::Remote {
                url: "https://agent.example.com".to_string()
            }
        );
        assert!(classify_target("http://agent.example.com", Path::new("/workspace")).is_err());
        assert_eq!(
            classify_target("http://127.0.0.1:2000", Path::new("/workspace")).unwrap(),
            InstallTarget::Remote {
                url: "http://127.0.0.1:2000".to_string()
            }
        );
    }

    #[test]
    fn asks_for_a_local_directory_when_no_target_was_supplied() {
        let prompter = ScriptedPrompter::new(vec!["local", "./weather"]);
        let target =
            choose_install_target(Path::new("/workspace"), None, true, Some(&prompter)).unwrap();
        assert_eq!(
            target,
            InstallTarget::Local {
                directory: PathBuf::from("/workspace/weather")
            }
        );
    }

    #[test]
    fn asks_for_a_deployed_url_when_selected() {
        let prompter = ScriptedPrompter::new(vec!["remote", "agent.example.com"]);
        let target =
            choose_install_target(Path::new("/workspace"), None, true, Some(&prompter)).unwrap();
        assert_eq!(
            target,
            InstallTarget::Remote {
                url: "https://agent.example.com".to_string()
            }
        );
    }

    #[test]
    fn requires_explicit_target_and_confirmation_outside_a_tty() {
        let error = choose_install_target(Path::new("/workspace"), None, false, None).unwrap_err();
        assert!(error.to_string().contains("--local"));
        let error = confirm_install(false, false, None).unwrap_err();
        assert!(error.to_string().contains("--yes"));
        assert!(confirm_install(false, true, None).unwrap());
    }
}
