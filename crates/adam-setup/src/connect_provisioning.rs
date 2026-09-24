//! Wires a channel/connection's inbound webhook route to the deployed agent
//! (eve `setup/connect-provisioning.ts`).
//!
//! eve's `replaceConnectTrigger` detaches, then re-attaches, a Vercel Connect
//! connector's trigger destination so it stops pointing at a pathless default
//! and starts pointing at one route on the eve project — because Connect is a
//! managed proxy sitting between the third party and the deployment, and its
//! routing has to be told which path to forward to.
//!
//! adam has no such proxy (brief rule 3: Vercel Connect -> the `adam-oauth`
//! broker; there is no third routing layer to reconfigure). Each channel and
//! connection instead receives webhooks directly at a fixed route on the
//! deployed agent itself (`<production_url><trigger_path>`), registered once
//! when the surface is scaffolded. "Provisioning" therefore has nothing left
//! to detach or attach; what eve's function existed to produce — the URL the
//! third party should be told to call — is what [`webhook_trigger_url`]
//! computes, and [`replace_connect_trigger`] is kept, with eve's shape, as the
//! thin check integration `connect.rs` modules call before telling a
//! provider's own API (or the user) that URL: it succeeds once the agent is
//! actually deployed and fails, honestly, before that.
//!
//! adapted (both of eve's cases assert the exact `connect detach`/`connect
//! attach` CLI argument shapes against a project id, org id, and
//! environment — arguments this module has nothing to pass, per above):
//! "replaces a project-scoped production trigger destination"; "does not
//! attach when detaching fails".

use crate::deploy::DeployResolution;

/// Outcome of wiring a channel/connection's trigger destination (eve
/// `ConnectTriggerAttachmentResult`, collapsed to adam's single failure mode:
/// there is no separate detach step to fail independently of attach).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectTriggerAttachmentResult {
    Attached,
    AttachFailed,
}

/// Inputs required to wire one channel/connection's webhook route (eve
/// `ReplaceConnectTriggerOptions`, with the Vercel CLI/project-scope fields
/// dropped: there is no connector uid, project id, org id, or environment to
/// pass to a routing proxy that no longer exists).
#[derive(Debug, Clone)]
pub struct ReplaceConnectTriggerOptions {
    /// The route path on the agent itself, e.g. `/eve/v1/discord`.
    pub trigger_path: String,
    pub resolution: DeployResolution,
}

/// The absolute URL a third party should be told to call for one trigger path
/// (eve's implicit "what Connect forwards to"; adam names it directly since
/// there is no proxy to forward through). `None` until the agent is deployed.
pub fn webhook_trigger_url(resolution: &DeployResolution, trigger_path: &str) -> Option<String> {
    let DeployResolution::Deployed { production_url, .. } = resolution else {
        return None;
    };
    let base = production_url.trim_end_matches('/');
    let path = if trigger_path.starts_with('/') {
        trigger_path.to_string()
    } else {
        format!("/{trigger_path}")
    };
    Some(format!("{base}{path}"))
}

/// Confirms the agent is deployed and reachable at `trigger_path` (eve
/// `replaceConnectTrigger`, ported to a self-hosted agent that serves its own
/// routes: see the module doc for why there is no detach/attach round trip
/// left to perform).
pub fn replace_connect_trigger(
    options: &ReplaceConnectTriggerOptions,
) -> (ConnectTriggerAttachmentResult, Option<String>) {
    match webhook_trigger_url(&options.resolution, &options.trigger_path) {
        Some(url) => (ConnectTriggerAttachmentResult::Attached, Some(url)),
        None => (ConnectTriggerAttachmentResult::AttachFailed, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployTargetKind;

    fn deployed(url: &str) -> DeployResolution {
        DeployResolution::Deployed {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            production_url: url.to_string(),
        }
    }

    #[test]
    fn joins_the_production_url_and_trigger_path() {
        assert_eq!(
            webhook_trigger_url(&deployed("https://agent.example"), "/eve/v1/discord"),
            Some("https://agent.example/eve/v1/discord".to_string())
        );
    }

    #[test]
    fn tolerates_a_trailing_slash_and_a_missing_leading_slash() {
        assert_eq!(
            webhook_trigger_url(&deployed("https://agent.example/"), "eve/v1/discord"),
            Some("https://agent.example/eve/v1/discord".to_string())
        );
    }

    #[test]
    fn reports_no_url_before_the_agent_is_deployed() {
        assert_eq!(
            webhook_trigger_url(&DeployResolution::Unresolved, "/eve/v1/discord"),
            None
        );
        assert_eq!(
            webhook_trigger_url(
                &DeployResolution::Linked {
                    target: DeployTargetKind::Docker,
                    name: "agent".to_string(),
                },
                "/eve/v1/discord",
            ),
            None
        );
    }

    #[test]
    fn attaches_a_deployed_trigger() {
        let (state, url) = replace_connect_trigger(&ReplaceConnectTriggerOptions {
            trigger_path: "/eve/v1/photon".to_string(),
            resolution: deployed("https://agent.example"),
        });
        assert_eq!(state, ConnectTriggerAttachmentResult::Attached);
        assert_eq!(url.as_deref(), Some("https://agent.example/eve/v1/photon"));
    }

    #[test]
    fn fails_to_attach_an_undeployed_trigger() {
        let (state, url) = replace_connect_trigger(&ReplaceConnectTriggerOptions {
            trigger_path: "/eve/v1/photon".to_string(),
            resolution: DeployResolution::Unresolved,
        });
        assert_eq!(state, ConnectTriggerAttachmentResult::AttachFailed);
        assert_eq!(url, None);
    }
}
