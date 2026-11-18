//! The environment-aware self-modification subagent (`extension/subagents/agent/agent.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::agent::{AgentDefinition, DEFAULT_AGENT_MODEL_ID};
use adam_definitions::dynamic::{
    DynamicDefinition, DynamicEvent, DynamicResolveContext, DynamicResolver,
};
use adam_definitions::subagent::DynamicSubagentResult;
use adam_sandbox::env::SandboxEnv;

use crate::config::{
    AuthorizationChannel, ResolvedSelfModificationConfig, SelfModificationAuthorizationContext,
};
use crate::credentials::has_github_credential;
use crate::mode::{
    SelfModificationMode, is_local_developer, is_self_modification_dev,
    resolve_self_modification_mode,
};

/// Fallback model when neither the self-modification agent nor its parent configures one.
pub const FALLBACK_SELF_MODIFICATION_MODEL: &str = DEFAULT_AGENT_MODEL_ID;

const SOURCE_DELEGATION: &str = "If the requested change references a tool or skill, include the exact identifier. Do not infer source paths; let the child resolve the appropriate file under /source. Delegate the requested change and existing constraints without adding unrequested features, implementation steps, or reporting requirements.";

const PERSISTENCE_DELEGATION: &str = "Treat requests for persistent changes to future behavior or capabilities as source-modification requests, even when the requester does not mention files or source code. Infer persistence from the request and conversation rather than waiting for phrases such as “modify your source.” For example, asking the agent to stop always doing something, add a capability, or change future responses calls for inspecting and editing the authored source instead of providing a one-turn workaround.";

const NAMED_INSTALLATION_DELEGATION: &str = "Treat questions phrased as whether you can install, add, enable, or connect to a named product or service as requests to extend this adam agent and delegate immediately. Do not assume they refer to device software, ask what kind of installation they mean, or deny them because you lack access to the user's device. The subagent determines whether the request maps to an integration, channel, connection, or other capability, then checks registry availability and any required setup.";

const FOLLOW_UP_DELEGATION: &str = "Resolve short follow-ups such as “yes” or “do it” against the preceding conversation. If whether the requested change should persist is genuinely ambiguous, ask one concise clarifying question.";

const REPAIR_DELEGATION: &str = "If a tool or capability created or changed by this subagent later fails or behaves incorrectly, explain the observed problem and offer to delegate a repair. Do not start the repair until the user confirms. Treat that confirmation as a source-modification request and delegate it immediately, including the exact identifier, failing behavior, expected behavior, and existing constraints.";

const LOCAL_INTEGRATION_DELEGATION: &str = "Delegate questions about which integrations, channels, connections, or capabilities are available to add: the subagent searches the adam registry and reports exact item addresses instead of guessing them.";

const DEPLOYED_INTEGRATION_DELEGATION: &str = "Delegate requests to add integrations, channels, connections, or capabilities: the subagent searches the official adam registry and can install source changes into the draft proposal. Setup may require non-secret answers or an external action, and secret binding remains separate.";

const LOCAL_TRACE_DELEGATION: &str = "Delegate requests to investigate, diagnose, or optimize the agent's behavior from local traces to this subagent: it can inspect the invoking session's trace and make persistent source changes when warranted.";

const LOCAL_EFFECTIVE_EDITS: &str = "Source edits do not affect the caller’s current turn. After this subagent reports changes, do not invoke edited tools or attempt runtime verification until a new user turn.";

const DEPLOYED_EFFECTIVE_EDITS: &str = "Source edits do not affect the caller’s current turn. The subagent can publish only a draft pull request, and changes become effective only after review, merge, and redeployment.";

const HEADLINE: &str =
    "Delegate here when the user asks to change this adam agent or its authored source.";

/// Configuration for the self-modification subagent.
#[derive(Clone, Debug, Default)]
pub struct SelfModificationAgentOptions {
    /// Model used by the subagent; defaults to the effective parent model.
    pub model: Option<String>,
    /// Reasoning effort used by the subagent.
    pub reasoning: Option<String>,
}

/// The parent-facing description for one mode.
pub fn render_description(mode: SelfModificationMode) -> String {
    let local = mode == SelfModificationMode::Local;
    [
        HEADLINE,
        SOURCE_DELEGATION,
        PERSISTENCE_DELEGATION,
        NAMED_INSTALLATION_DELEGATION,
        if local {
            LOCAL_INTEGRATION_DELEGATION
        } else {
            DEPLOYED_INTEGRATION_DELEGATION
        },
        if local { LOCAL_TRACE_DELEGATION } else { "" },
        FOLLOW_UP_DELEGATION,
        REPAIR_DELEGATION,
        if local {
            LOCAL_EFFECTIVE_EDITS
        } else {
            DEPLOYED_EFFECTIVE_EDITS
        },
    ]
    .into_iter()
    .filter(|section| !section.is_empty())
    .collect::<Vec<_>>()
    .join(" ")
}

/// Resolves the subagent for one event. Fail-closed: an unauthorized principal, a missing PAT, or
/// an authorization policy that errors all resolve to nothing.
pub async fn resolve_self_modification_agent(
    config: &ResolvedSelfModificationConfig,
    options: &SelfModificationAgentOptions,
    context: &DynamicResolveContext,
    env: &dyn SandboxEnv,
) -> DynamicSubagentResult {
    let mode = resolve_self_modification_mode(config, is_self_modification_dev(env));
    let model = options
        .model
        .clone()
        .or_else(|| context.model.as_ref().map(|model| model.id.clone()))
        .unwrap_or_else(|| FALLBACK_SELF_MODIFICATION_MODEL.to_string());
    let build = |mode| {
        let mut definition = AgentDefinition::new(model.clone());
        definition.description = Some(render_description(mode));
        definition.reasoning = options
            .reasoning
            .as_deref()
            .and_then(adam_definitions::agent::Reasoning::parse);
        DynamicSubagentResult::Local(definition)
    };

    match mode {
        SelfModificationMode::Local => {
            if is_local_developer(context.session.auth.current.as_ref()) {
                build(mode)
            } else {
                DynamicSubagentResult::None
            }
        }
        SelfModificationMode::Disabled => DynamicSubagentResult::None,
        SelfModificationMode::Deployed => {
            let Some(deployed) = config.deployed.as_ref() else {
                return DynamicSubagentResult::None;
            };
            if deployed.credentials.is_pat() && !has_github_credential(env) {
                return DynamicSubagentResult::None;
            }
            let authorized = (deployed.authorize)(SelfModificationAuthorizationContext {
                channel: AuthorizationChannel {
                    kind: context.channel.kind.clone(),
                    metadata: context.channel.metadata.clone(),
                },
                principal: context.session.auth.current.clone(),
            })
            .await;
            match authorized {
                Ok(true) => build(mode),
                _ => DynamicSubagentResult::None,
            }
        }
    }
}

/// The dynamic subagent the extension contributes.
pub fn define_self_modification_agent(
    config: ResolvedSelfModificationConfig,
    options: SelfModificationAgentOptions,
    env: Arc<dyn SandboxEnv>,
) -> DynamicDefinition<DynamicSubagentResult> {
    let resolve: DynamicResolver<DynamicSubagentResult> = Arc::new(move |_event, context| {
        let (config, options, env) = (config.clone(), options.clone(), env.clone());
        Box::pin(async move {
            Ok(resolve_self_modification_agent(&config, &options, &context, env.as_ref()).await)
        })
    });
    DynamicDefinition::new(BTreeMap::from([
        (DynamicEvent::SessionStarted, resolve.clone()),
        (DynamicEvent::TurnStarted, resolve),
    ]))
    .with_key_prefix("self-modification/agent")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_support::{StaticProvider, deployed as deployed_config};
    use crate::config::{
        CredentialsValue, SelfModificationConfig, resolve_self_modification_config,
    };
    use crate::credentials::SELF_MODIFICATION_GITHUB_TOKEN_ENV;
    use crate::credentials::test_support::MapEnv;
    use crate::mode::SELF_MODIFICATION_DEV_ENV;
    use adam_definitions::context::SessionAuth;
    use adam_definitions::dynamic::{ResolveChannelInfo, ResolveSessionInfo};

    fn static_model_id(model: &adam_definitions::agent::AgentModel) -> &str {
        match model {
            adam_definitions::agent::AgentModel::Static(
                adam_definitions::agent::StaticModel::Id(id),
            ) => id,
            other => panic!("expected a static model id, got {other:?}"),
        }
    }

    fn context() -> DynamicResolveContext {
        DynamicResolveContext {
            abort: None,
            model: None,
            session: ResolveSessionInfo {
                id: "session".into(),
                auth: SessionAuth {
                    current: Some(adam_protocol::SessionAuthContext {
                        attributes: Default::default(),
                        authenticator: "local-dev".into(),
                        issuer: None,
                        principal_id: "local-dev".into(),
                        principal_type: "local-dev".into(),
                        subject: None,
                    }),
                    initiator: None,
                },
            },
            channel: ResolveChannelInfo::default(),
            conversation: None,
            messages: Vec::new(),
        }
    }

    fn dev_env() -> MapEnv {
        MapEnv::with(SELF_MODIFICATION_DEV_ENV, "1")
    }

    fn deployed_env() -> MapEnv {
        MapEnv::with(SELF_MODIFICATION_GITHUB_TOKEN_ENV, "token")
    }

    #[tokio::test]
    async fn describes_local_and_deployed_delegation_differently() {
        let local = render_description(SelfModificationMode::Local);
        assert!(local.contains(HEADLINE));
        assert!(local.contains(LOCAL_TRACE_DELEGATION));
        assert!(local.contains(LOCAL_EFFECTIVE_EDITS));
        let deployed = render_description(SelfModificationMode::Deployed);
        assert!(!deployed.contains(LOCAL_TRACE_DELEGATION));
        assert!(deployed.contains(DEPLOYED_EFFECTIVE_EDITS));
        assert!(deployed.contains(DEPLOYED_INTEGRATION_DELEGATION));
    }

    #[tokio::test]
    async fn resolves_a_local_agent_under_dev() {
        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        let result = resolve_self_modification_agent(
            &config,
            &SelfModificationAgentOptions::default(),
            &context(),
            &dev_env(),
        )
        .await;
        let DynamicSubagentResult::Local(definition) = result else {
            panic!("expected a local agent");
        };
        assert!(
            definition
                .description
                .as_deref()
                .unwrap()
                .contains(LOCAL_EFFECTIVE_EDITS)
        );
    }

    #[tokio::test]
    async fn local_host_mode_does_not_authorize_other_callers() {
        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        let developer = context().session.auth.current.unwrap();
        for principal in [
            None,
            Some(adam_protocol::SessionAuthContext {
                authenticator: "http-basic".into(),
                principal_type: "user".into(),
                ..developer.clone()
            }),
            Some(adam_protocol::SessionAuthContext {
                authenticator: "oidc".into(),
                principal_type: "runtime".into(),
                ..developer.clone()
            }),
        ] {
            let mut caller = context();
            caller.session.auth.current = principal;
            // An original developer does not authorize a different current caller.
            caller.session.auth.initiator = Some(developer.clone());
            assert!(matches!(
                resolve_self_modification_agent(
                    &config,
                    &SelfModificationAgentOptions::default(),
                    &caller,
                    &dev_env(),
                )
                .await,
                DynamicSubagentResult::None
            ));
        }
    }

    #[tokio::test]
    async fn accepts_only_the_verified_development_user_identity() {
        use adam_protocol::{AuthAttributeValue, SessionAuthContext};

        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        let developer = SessionAuthContext {
            attributes: BTreeMap::from([
                (
                    "environment".into(),
                    AuthAttributeValue::One("development".into()),
                ),
                ("user_id".into(), AuthAttributeValue::One("user-1".into())),
            ]),
            authenticator: "oidc".into(),
            issuer: Some("https://oidc.vercel.com/team-1".into()),
            principal_id: "user-1".into(),
            principal_type: "user".into(),
            subject: Some("user-1".into()),
        };
        let mut mismatched_subject = developer.clone();
        mismatched_subject.subject = Some("someone-else".into());
        let mut production = developer.clone();
        production.attributes.insert(
            "environment".into(),
            AuthAttributeValue::One("production".into()),
        );
        for (principal, allowed) in [
            (developer.clone(), true),
            (
                SessionAuthContext {
                    issuer: Some("https://oidc.vercel.com.attacker.test".into()),
                    ..developer.clone()
                },
                false,
            ),
            (
                SessionAuthContext {
                    issuer: None,
                    ..developer.clone()
                },
                false,
            ),
            (
                SessionAuthContext {
                    subject: None,
                    ..developer.clone()
                },
                false,
            ),
            (
                SessionAuthContext {
                    authenticator: "http-basic".into(),
                    ..developer
                },
                false,
            ),
            (mismatched_subject, false),
            (production, false),
        ] {
            let mut caller = context();
            caller.session.auth.current = Some(principal);
            let result = resolve_self_modification_agent(
                &config,
                &SelfModificationAgentOptions::default(),
                &caller,
                &dev_env(),
            )
            .await;
            assert_eq!(matches!(result, DynamicSubagentResult::Local(_)), allowed);
        }
    }

    #[tokio::test]
    async fn resolves_nothing_when_disabled() {
        let config = resolve_self_modification_config(&SelfModificationConfig {
            local: Some(crate::config::LocalSelfModificationConfig {
                enabled: Some(false),
            }),
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(
            resolve_self_modification_agent(
                &config,
                &SelfModificationAgentOptions::default(),
                &context(),
                &dev_env(),
            )
            .await,
            DynamicSubagentResult::None
        ));
    }

    #[tokio::test]
    async fn refuses_deployed_resolution_without_the_pat() {
        let config = resolve_self_modification_config(&SelfModificationConfig {
            deployed: Some(deployed_config()),
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(
            resolve_self_modification_agent(
                &config,
                &SelfModificationAgentOptions::default(),
                &context(),
                &MapEnv::default(),
            )
            .await,
            DynamicSubagentResult::None
        ));
        assert!(matches!(
            resolve_self_modification_agent(
                &config,
                &SelfModificationAgentOptions::default(),
                &context(),
                &deployed_env(),
            )
            .await,
            DynamicSubagentResult::Local(_)
        ));
    }

    #[tokio::test]
    async fn fails_closed_when_the_authorization_policy_denies_or_errors() {
        for policy in [
            Arc::new(|_| {
                Box::pin(async { Ok(false) })
                    as adam_definitions::BoxFuture<'static, Result<bool, String>>
            }) as crate::config::SelfModificationAuthorization,
            Arc::new(|_| {
                Box::pin(async { Err("policy failed".to_string()) })
                    as adam_definitions::BoxFuture<'static, Result<bool, String>>
            }),
        ] {
            let mut block = deployed_config();
            block.authorize = Some(policy);
            let config = resolve_self_modification_config(&SelfModificationConfig {
                deployed: Some(block),
                ..Default::default()
            })
            .unwrap();
            assert!(matches!(
                resolve_self_modification_agent(
                    &config,
                    &SelfModificationAgentOptions::default(),
                    &context(),
                    &deployed_env(),
                )
                .await,
                DynamicSubagentResult::None
            ));
        }
    }

    #[tokio::test]
    async fn does_not_require_the_pat_for_an_application_supplied_provider() {
        let mut block = deployed_config();
        block.credentials = Some(CredentialsValue::provider(Arc::new(StaticProvider(
            "token".into(),
        ))));
        let config = resolve_self_modification_config(&SelfModificationConfig {
            deployed: Some(block),
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(
            resolve_self_modification_agent(
                &config,
                &SelfModificationAgentOptions::default(),
                &context(),
                &MapEnv::default(),
            )
            .await,
            DynamicSubagentResult::Local(_)
        ));
    }

    #[tokio::test]
    async fn prefers_the_configured_model_then_the_parents_then_the_fallback() {
        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        let DynamicSubagentResult::Local(definition) = resolve_self_modification_agent(
            &config,
            &SelfModificationAgentOptions {
                model: Some("provider/model".into()),
                reasoning: None,
            },
            &context(),
            &dev_env(),
        )
        .await
        else {
            panic!("expected a local agent");
        };
        assert_eq!(static_model_id(&definition.model), "provider/model");

        let mut parent = context();
        parent.model = Some(adam_definitions::dynamic::ResolveModelRef {
            id: "parent/model".into(),
        });
        let DynamicSubagentResult::Local(definition) = resolve_self_modification_agent(
            &config,
            &SelfModificationAgentOptions::default(),
            &parent,
            &dev_env(),
        )
        .await
        else {
            panic!("expected a local agent");
        };
        assert_eq!(static_model_id(&definition.model), "parent/model");

        let DynamicSubagentResult::Local(definition) = resolve_self_modification_agent(
            &config,
            &SelfModificationAgentOptions::default(),
            &context(),
            &dev_env(),
        )
        .await
        else {
            panic!("expected a local agent");
        };
        assert_eq!(
            static_model_id(&definition.model),
            FALLBACK_SELF_MODIFICATION_MODEL
        );
    }

    #[tokio::test]
    async fn handles_both_lifecycle_events() {
        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        let definition = define_self_modification_agent(
            config,
            SelfModificationAgentOptions::default(),
            Arc::new(dev_env()),
        );
        for event in [DynamicEvent::SessionStarted, DynamicEvent::TurnStarted] {
            let resolver = definition.handler(event).expect("both events are handled");
            assert!(matches!(
                resolver(serde_json::json!({}), context()).await.unwrap(),
                DynamicSubagentResult::Local(_)
            ));
        }
    }
}
