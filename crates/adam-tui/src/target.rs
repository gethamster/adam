//! Port of eve's `cli/dev/tui/target.ts` (and the `DevelopmentTarget` shape it re-exports from
//! `services/dev-client/target.ts`).

use url::Url;

/// Fields shared by both kinds of development target (eve's `DevelopmentTargetBase`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevelopmentTargetBase {
    /// The server the development client talks to.
    pub server_url: String,
    /// Project root for shared dependencies, workspace links, and environment files.
    pub workspace_root: String,
    /// The selected agent's root when it is a member of a multi-agent project.
    pub agent_root: Option<String>,
}

/// A development client backed by a local `adam dev` server.
pub type LocalDevelopmentTarget = DevelopmentTargetBase;

/// A development client connected to an existing remote server.
pub type RemoteDevelopmentTarget = DevelopmentTargetBase;

/// Local or remote server backing one development TUI session (eve's `DevelopmentTuiTarget`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DevelopmentTuiTarget {
    /// `kind: "local"`.
    Local(LocalDevelopmentTarget),
    /// `kind: "remote"`.
    Remote(RemoteDevelopmentTarget),
}

impl DevelopmentTuiTarget {
    /// The shared base fields.
    #[must_use]
    pub fn base(&self) -> &DevelopmentTargetBase {
        match self {
            Self::Local(base) | Self::Remote(base) => base,
        }
    }

    /// `target.kind`.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Local(_) => "local",
            Self::Remote(_) => "remote",
        }
    }

    /// Whether this is a remote target.
    #[must_use]
    pub fn is_remote(&self) -> bool {
        matches!(self, Self::Remote(_))
    }

    /// `target.serverUrl`.
    #[must_use]
    pub fn server_url(&self) -> &str {
        &self.base().server_url
    }

    /// `target.workspaceRoot`.
    #[must_use]
    pub fn workspace_root(&self) -> &str {
        &self.base().workspace_root
    }

    /// `target.agentRoot`.
    #[must_use]
    pub fn agent_root(&self) -> Option<&str> {
        self.base().agent_root.as_deref()
    }
}

/// eve's `resolveTuiTitle`: the explicit name, remote host, or humanized local folder shown by
/// the TUI.
#[must_use]
pub fn resolve_tui_title(name: Option<&str>, target: &DevelopmentTuiTarget) -> Option<String> {
    if let Some(name) = name
        && !name.is_empty()
    {
        return Some(name.to_string());
    }

    if let DevelopmentTuiTarget::Remote(remote) = target {
        return Url::parse(&remote.server_url)
            .ok()
            .and_then(|url| url_host(&url));
    }

    let humanized = humanize_folder(basename(target.workspace_root()));
    if humanized.is_empty() {
        None
    } else {
        Some(humanized)
    }
}

/// eve's `remoteHost`: the URL host shown in remote status and authentication messages.
///
/// eve lets `new URL` throw here; adam returns the raw `serverUrl` for an unparseable target so
/// one malformed `--remote` flag cannot take the whole TUI down.
#[must_use]
pub fn remote_host(target: &RemoteDevelopmentTarget) -> String {
    Url::parse(&target.server_url)
        .ok()
        .and_then(|url| url_host(&url))
        .unwrap_or_else(|| target.server_url.clone())
}

/// `URL#host`: the hostname plus a non-default port.
fn url_host(url: &Url) -> Option<String> {
    let host = url.host_str()?;
    match url.port() {
        Some(port) => Some(format!("{host}:{port}")),
        None => Some(host.to_string()),
    }
}

/// `node:path`'s `basename`, for both separators.
fn basename(path: &str) -> &str {
    let trimmed = path.trim_end_matches(['/', '\\']);
    match trimmed.rsplit_once(['/', '\\']) {
        Some((_, last)) => last,
        None => trimmed,
    }
}

/// eve's folder humanizer: `[-_.]+` become spaces, then each word is capitalized.
fn humanize_folder(folder: &str) -> String {
    let spaced: String = folder
        .chars()
        .map(|character| {
            if matches!(character, '-' | '_' | '.') {
                ' '
            } else {
                character
            }
        })
        .collect();
    spaced
        .split_whitespace()
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local(root: &str) -> DevelopmentTuiTarget {
        DevelopmentTuiTarget::Local(DevelopmentTargetBase {
            server_url: "http://127.0.0.1:3000".into(),
            workspace_root: root.into(),
            agent_root: None,
        })
    }

    fn remote(url: &str) -> DevelopmentTuiTarget {
        DevelopmentTuiTarget::Remote(DevelopmentTargetBase {
            server_url: url.into(),
            workspace_root: "/tmp".into(),
            agent_root: None,
        })
    }

    /// eve: "prefers an explicit --name over both".
    #[test]
    fn explicit_name_wins() {
        assert_eq!(
            resolve_tui_title(Some("Support"), &local("/a/b")),
            Some("Support".into())
        );
        assert_eq!(
            resolve_tui_title(Some(""), &local("/a/my-agent")),
            Some("My Agent".into())
        );
    }

    /// eve: "uses the remote host when connecting to a URL".
    #[test]
    fn remote_titles_use_the_url_host() {
        assert_eq!(
            resolve_tui_title(None, &remote("https://agent.example.com/x")),
            Some("agent.example.com".into())
        );
        assert_eq!(
            resolve_tui_title(None, &remote("https://agent.example.com:8443/")),
            Some("agent.example.com:8443".into())
        );
        assert_eq!(resolve_tui_title(None, &remote("not a url")), None);
    }

    /// eve: "humanizes the app folder name for a local server".
    #[test]
    fn local_titles_humanize_the_folder() {
        assert_eq!(
            resolve_tui_title(None, &local("/home/me/my-support_agent.v2")),
            Some("My Support Agent V2".into())
        );
        assert_eq!(
            resolve_tui_title(None, &local("/home/me/agent/")),
            Some("Agent".into())
        );
        assert_eq!(resolve_tui_title(None, &local("/home/me/---")), None);
    }

    #[test]
    fn remote_host_falls_back_to_the_raw_url() {
        assert_eq!(
            remote_host(&DevelopmentTargetBase {
                server_url: "https://a.example:1/x".into(),
                workspace_root: "/tmp".into(),
                agent_root: None,
            }),
            "a.example:1"
        );
        assert_eq!(
            remote_host(&DevelopmentTargetBase {
                server_url: "nope".into(),
                workspace_root: "/tmp".into(),
                agent_root: None,
            }),
            "nope"
        );
    }
}
