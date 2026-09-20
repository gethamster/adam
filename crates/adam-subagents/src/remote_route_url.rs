//! `subagents/remote-route-url.ts`.

use adam_protocol::routes::join_eve_route_path;
use url::Url;

/// Joins an eve route to a remote agent base URL without dropping its path prefix.
pub fn create_remote_agent_route_url(
    base_url: &str,
    route_path: &str,
) -> Result<String, url::ParseError> {
    let route = Url::options()
        .base_url(Some(&Url::parse("http://eve.local").expect("static base")))
        .parse(route_path)?;
    let mut url = Url::parse(base_url)?;
    url.set_path(&join_eve_route_path(url.path(), route.path()));
    url.set_query(route.query());
    url.set_fragment(route.fragment());
    Ok(url.to_string())
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/remote-route-url.test.ts`.

    use super::*;

    #[test]
    fn preserves_a_mounted_remote_agent_base_path() {
        assert_eq!(
            create_remote_agent_route_url(
                "https://remote.example/eve/researcher",
                "/eve/v1/task-input/capability",
            )
            .unwrap(),
            "https://remote.example/eve/researcher/v1/task-input/capability"
        );
    }

    #[test]
    fn joins_an_unmounted_base_url() {
        assert_eq!(
            create_remote_agent_route_url("https://remote.example", "/eve/v1/session").unwrap(),
            "https://remote.example/eve/v1/session"
        );
    }
}
