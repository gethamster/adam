//! Handing a URL to the user's browser (eve `setup/primitives/open-url.ts`).

use std::process::Stdio;

use crate::primitives::coding_agent_env::in_coding_agent;

/// The OS command that opens a URL in the default browser, per platform.
fn os_open_command(url: &str) -> (&'static str, Vec<String>) {
    os_open_command_for(std::env::consts::OS, url)
}

fn os_open_command_for(platform: &str, url: &str) -> (&'static str, Vec<String>) {
    match platform {
        "macos" => ("open", vec![url.to_string()]),
        "windows" => (
            "rundll32",
            vec!["url.dll,FileProtocolHandler".to_string(), url.to_string()],
        ),
        _ => ("xdg-open", vec![url.to_string()]),
    }
}

/// Parses a candidate string into a normalized web URL, or `None` if it is not
/// a valid `http(s)` URL. Uses the URL parser rather than a pattern so the
/// accept/reject decision matches what a browser would resolve.
pub fn parse_web_url(candidate: &str) -> Option<String> {
    let parsed = url::Url::parse(candidate.trim()).ok()?;
    matches!(parsed.scheme(), "http" | "https").then(|| parsed.to_string())
}

/// Opens a URL in the user's default browser, best-effort and
/// fire-and-forget. A missing or failing opener is never fatal: callers still
/// print the URL for the user to open by hand.
pub fn open_url(url: &str) {
    // Only ever hand the OS opener a real web URL, never an arbitrary scheme
    // or an arbitrary command. The URL is always one argument to a direct opener.
    let Some(url) = parse_web_url(url) else {
        return;
    };
    let (command, args) = os_open_command(&url);
    // The opener is a convenience; its absence must not break the flow.
    let _ = std::process::Command::new(command)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
}

/// Opens a URL unless the wizard is running under a coding agent, where there
/// is no human browser to hand off to. Returns whether the hand-off happened.
pub fn open_url_for_user(url: &str, env: &dyn crate::env::Env) -> bool {
    if in_coding_agent(env) {
        return false;
    }
    if parse_web_url(url).is_none() {
        return false;
    }
    open_url(url);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    /// eve: "normalizes valid http(s) URLs and trims surrounding whitespace"
    #[test]
    fn accepts_http_and_https_urls() {
        assert_eq!(
            parse_web_url("https://example.com/a"),
            Some("https://example.com/a".to_string())
        );
        assert_eq!(
            parse_web_url("  http://example.com  "),
            Some("http://example.com/".to_string())
        );
    }

    #[test]
    fn rejects_non_web_urls() {
        assert_eq!(parse_web_url("file:///etc/passwd"), None);
        assert_eq!(parse_web_url("not a url"), None);
        assert_eq!(parse_web_url("javascript:alert(1)"), None);
    }

    /// eve: "launches the OS opener for an http(s) URL"
    #[test]
    fn os_open_command_includes_the_url_for_the_current_platform() {
        let (_command, args) = os_open_command("https://slack.com/app_redirect?app=A0&team=T0");
        assert!(args.contains(&"https://slack.com/app_redirect?app=A0&team=T0".to_string()));
    }

    #[test]
    fn windows_opener_passes_query_characters_as_one_direct_argument() {
        let url =
            parse_web_url("https://example.com/signin?a=1&b=two|three%25&c=(four)^five").unwrap();
        let (command, args) = os_open_command_for("windows", &url);
        assert_eq!(command, "rundll32");
        assert_eq!(args, ["url.dll,FileProtocolHandler", url.as_str()]);
    }

    /// eve: "refuses any non-web scheme rather than handing it to the opener"
    #[test]
    fn open_url_does_not_panic_on_a_non_web_scheme() {
        open_url("javascript:alert(1)");
        open_url("file:///etc/passwd");
        open_url("slack.com/no-scheme");
    }

    #[test]
    fn suppresses_the_hand_off_under_a_coding_agent() {
        let env = MapEnv::new().with("CLAUDECODE", "1");
        assert!(!open_url_for_user("https://example.com", &env));
    }

    #[test]
    fn refuses_a_non_web_url_without_spawning() {
        assert!(!open_url_for_user("file:///etc/passwd", &MapEnv::new()));
    }
}
