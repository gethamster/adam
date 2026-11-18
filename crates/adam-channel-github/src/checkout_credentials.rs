//! Ephemeral, placeholder-matched credentials for the channel's fixed checkout commands.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{
    DomainRule, HeaderTransform, SandboxCredentialOverlay, SandboxNetworkHeaderMatch,
    SandboxNetworkMatch, SandboxNetworkMatcher, SandboxRunOptions, SandboxSession,
};
use base64::Engine as _;
use uuid::Uuid;

use crate::BoxError;
use crate::credential_lock::with_sandbox_lease_lock;

/// The channel checkout owns its leases independently of optional Git command leases.
pub const GITHUB_CREDENTIAL_OVERLAY_OWNER: &str = "adam.github.checkout";
const MAX_CHECKOUT_OUTPUT: usize = 16_384;

pub(super) async fn require_checkout_sandbox(sandbox: &dyn SandboxSession) -> Result<(), BoxError> {
    if !sandbox.supports_conditional_header_transforms()
        || !sandbox.supports_ephemeral_credential_overlays()
    {
        return Err(
            "GitHub checkout requires verified ephemeral conditional credential overlays.".into(),
        );
    }
    if !sandbox
        .command_uid()
        .await
        .map_err(|_| "GitHub checkout could not verify its command identity.")?
        .is_some_and(|uid| uid > 0)
    {
        return Err("GitHub checkout requires host-verified non-root sandbox execution.".into());
    }
    Ok(())
}

/// This value is never serialized or sent to a sandbox; only `environment` reaches commands.
pub(super) struct CheckoutCommands {
    environment: BTreeMap<String, String>,
    redactions: Vec<String>,
}

impl CheckoutCommands {
    pub(super) fn options(&self, command: &str) -> SandboxRunOptions {
        command_options(command, self.environment.clone())
    }

    pub(super) fn redact(&self, value: &str) -> String {
        let mut result = value.to_owned();
        for secret in &self.redactions {
            result = result.replace(secret, "[redacted]");
        }
        if result.len() > MAX_CHECKOUT_OUTPUT {
            let mut end = MAX_CHECKOUT_OUTPUT;
            while !result.is_char_boundary(end) {
                end -= 1;
            }
            result.truncate(end);
            result.push_str(" [checkout output truncated]");
        }
        result
    }
}

pub(super) async fn with_checkout_credentials<T, F, Fut>(
    sandbox: &Arc<dyn SandboxSession>,
    control_path: &str,
    token: &str,
    abort: &CancelToken,
    run: F,
) -> Result<T, BoxError>
where
    F: FnOnce(CheckoutCommands) -> Fut,
    Fut: Future<Output = Result<T, BoxError>>,
{
    require_checkout_sandbox(sandbox.as_ref()).await?;
    if token.is_empty() {
        return Err("GitHub checkout returned an empty installation credential.".into());
    }
    let lease = Uuid::new_v4().to_string();
    let placeholder = format!("adam-checkout-{}", Uuid::new_v4());
    let basic = basic_authorization(token);
    let placeholder_basic = basic_authorization(&placeholder);
    let overlay = overlay(&lease, &basic, &placeholder_basic);
    let commands = CheckoutCommands {
        environment: checkout_environment(Some(&placeholder_basic)),
        redactions: vec![
            basic.clone(),
            basic.trim_start_matches("Basic ").into(),
            token.into(),
            placeholder_basic.clone(),
            placeholder_basic.trim_start_matches("Basic ").into(),
            placeholder,
        ],
    };
    with_sandbox_lease_lock(
        sandbox.as_ref(),
        control_path,
        &lease,
        abort,
        || async {
            sandbox
                .install_credential_overlay(overlay)
                .await
                .map_err(|_| "GitHub checkout could not install its credential overlay.")?;
            run(commands).await
        },
        || async {
            sandbox
                .remove_credential_overlay(GITHUB_CREDENTIAL_OVERLAY_OWNER.into(), lease.clone())
                .await
                .map_err(|_| {
                    Box::new(adam_channel::ChannelBoundaryError::new(
                        "GitHub credential cleanup could not be confirmed.",
                    )) as BoxError
                })
        },
    )
    .await
}

fn basic_authorization(token: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{token}"))
    )
}

fn overlay(lease: &str, basic: &str, placeholder: &str) -> SandboxCredentialOverlay {
    let rule = DomainRule {
        match_: Some(SandboxNetworkMatch {
            headers: Some(vec![SandboxNetworkHeaderMatch {
                key: Some(SandboxNetworkMatcher::Exact("authorization".into())),
                value: Some(SandboxNetworkMatcher::Exact(placeholder.into())),
            }]),
        }),
        transform: Some(vec![HeaderTransform {
            headers: BTreeMap::from([("authorization".into(), basic.into())]),
        }]),
    };
    SandboxCredentialOverlay {
        owner: GITHUB_CREDENTIAL_OVERLAY_OWNER.into(),
        lease_id: lease.into(),
        rules: BTreeMap::from([
            ("github.com".into(), vec![rule.clone()]),
            ("codeload.github.com".into(), vec![rule]),
        ]),
    }
}

pub(super) fn probe_options(command: String) -> SandboxRunOptions {
    command_options(&command, checkout_environment(None))
}

fn command_options(command: &str, environment: BTreeMap<String, String>) -> SandboxRunOptions {
    SandboxRunOptions {
        cmd: "/bin/bash".into(),
        args: vec![
            "--noprofile".into(),
            "--norc".into(),
            "-c".into(),
            command.into(),
        ],
        env: environment,
        timeout_ms: Some(300_000),
        ..Default::default()
    }
}

fn checkout_environment(placeholder: Option<&str>) -> BTreeMap<String, String> {
    let mut environment = BTreeMap::from([
        ("PATH".into(), "/usr/bin:/bin".into()),
        ("BASH_ENV".into(), "/dev/null".into()),
        ("ENV".into(), "/dev/null".into()),
        ("GIT_TERMINAL_PROMPT".into(), "0".into()),
        ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ("GIT_CONFIG_SYSTEM".into(), "/dev/null".into()),
        ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
        ("GIT_CONFIG_PARAMETERS".into(), "".into()),
        ("GIT_ASKPASS".into(), "/bin/false".into()),
        ("SSH_ASKPASS".into(), "/bin/false".into()),
        ("GIT_SSH".into(), "/bin/false".into()),
        ("GIT_SSH_COMMAND".into(), "/bin/false".into()),
        ("GIT_PROXY_COMMAND".into(), "/bin/false".into()),
        ("GIT_SSL_NO_VERIFY".into(), "false".into()),
        ("GH_TOKEN".into(), "".into()),
        ("GITHUB_TOKEN".into(), "".into()),
        ("GIT_TRACE".into(), "0".into()),
        ("GIT_TRACE_PACKET".into(), "0".into()),
        ("GIT_TRACE_CURL".into(), "0".into()),
        ("GIT_CURL_VERBOSE".into(), "0".into()),
    ]);
    let mut configuration = vec![
        ("core.hooksPath", "/dev/null".into()),
        ("core.fsmonitor", "false".into()),
        ("credential.helper", "".into()),
        ("http.extraHeader", "".into()),
        ("http.https://github.com/.extraheader", "".into()),
        ("http.https://codeload.github.com/.extraheader", "".into()),
        ("http.sslVerify", "true".into()),
        ("protocol.allow", "never".into()),
        ("protocol.https.allow", "always".into()),
    ];
    if let Some(value) = placeholder {
        configuration.push((
            "http.https://github.com/.extraheader",
            format!("Authorization: {value}"),
        ));
        configuration.push((
            "http.https://codeload.github.com/.extraheader",
            format!("Authorization: {value}"),
        ));
    }
    environment.insert("GIT_CONFIG_COUNT".into(), configuration.len().to_string());
    for (index, (key, value)) in configuration.into_iter().enumerate() {
        environment.insert(format!("GIT_CONFIG_KEY_{index}"), key.into());
        environment.insert(format!("GIT_CONFIG_VALUE_{index}"), value);
    }
    environment
}
