//! Explicit authenticated outbound consumers for creator-owned schedule occurrences.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use adam_compiler::manifest::CompiledScheduleCollectionDefinition;
use adam_definitions::CancelToken;
use adam_definitions::schedule_collection::PermanentScheduleError;
use adam_runtime::schedules::collection_client::load_collection;
use adam_runtime::schedules::occurrence::{
    ScheduledOccurrenceInput, dispatch_queue_occurrence, schedule_queue_topic,
};
use adam_runtime::schedules::vercel::VercelScheduleProvider;
use adam_runtime::schedules::vercel_queue::QueuePullClient;

use crate::BoxError;
use crate::state::AppState;

/// Deployment-owned Queue routing; inbound data never selects credentials or service endpoints.
/// Production renewal cadence for a held delivery's lease.
const DEFAULT_LEASE_RENEWAL_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct SchedulePullConfig {
    provider: VercelScheduleProvider,
    regions: Vec<String>,
    consumer_group: String,
    idle_interval: Duration,
    renewal_interval: Duration,
    deployment: Option<String>,
    queue_base_url: Arc<dyn Fn(&str) -> Result<String, BoxError> + Send + Sync>,
}

impl SchedulePullConfig {
    /// Configures actual producer-region coverage and the same provider bound by declarations.
    pub fn new(
        provider: VercelScheduleProvider,
        regions: Vec<String>,
        consumer_group: String,
        idle_interval: Duration,
    ) -> Result<Self, BoxError> {
        if regions.is_empty() || idle_interval.is_zero() {
            return Err(
                "Schedule polling requires producer-region coverage and a nonzero idle interval."
                    .into(),
            );
        }
        let mut seen = HashSet::new();
        for region in &regions {
            if region.is_empty()
                || !region
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                || !seen.insert(region.clone())
            {
                return Err("Schedule polling regions must be explicit, valid and unique.".into());
            }
        }
        if consumer_group.is_empty()
            || !consumer_group
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err("Invalid schedule Queue consumer group.".into());
        }
        Ok(Self {
            provider,
            regions,
            consumer_group,
            idle_interval,
            renewal_interval: DEFAULT_LEASE_RENEWAL_INTERVAL,
            deployment: None,
            queue_base_url: Arc::new(|region| Ok(format!("https://{region}.vercel-queue.com"))),
        })
    }
    /// How often a held delivery's lease is renewed while its handler runs. Each renewal extends
    /// visibility to 300 s, so any nonzero interval well under that keeps the lease alive.
    pub fn with_lease_renewal_interval(mut self, interval: Duration) -> Result<Self, BoxError> {
        if interval.is_zero() || interval >= Duration::from_secs(300) {
            return Err("Schedule lease renewal needs an interval between zero and 300 s.".into());
        }
        self.renewal_interval = interval;
        Ok(self)
    }
    /// Explicitly selects unpinned (None) or one exact deployment for every lease operation.
    pub fn with_deployment_id(mut self, deployment: Option<String>) -> Self {
        self.deployment = deployment;
        self
    }
    /// Overrides the service origin for an explicitly configured proxy or loopback fixture.
    pub fn with_queue_base_url(
        mut self,
        resolver: Arc<dyn Fn(&str) -> Result<String, BoxError> + Send + Sync>,
    ) -> Self {
        self.queue_base_url = resolver;
        self
    }

    fn client(&self, region: &str) -> Result<QueuePullClient, BoxError> {
        if !self.regions.iter().any(|configured| configured == region) {
            return Err(
                "Schedule receive region is outside the configured producer coverage.".into(),
            );
        }
        QueuePullClient::new(
            (self.queue_base_url)(region)?,
            region.to_string(),
            self.consumer_group.clone(),
            self.provider.token_resolver(),
            self.deployment.clone(),
        )
    }
}

fn collections(
    state: &AppState,
) -> Result<Vec<(Option<String>, CompiledScheduleCollectionDefinition)>, BoxError> {
    let mut result: Vec<_> = state
        .manifest
        .schedule_collections
        .iter()
        .cloned()
        .map(|entry| (None, entry))
        .collect();
    for node in &state.manifest.subagents {
        result.extend(
            node.resources()
                .schedule_collections
                .iter()
                .cloned()
                .map(|entry| (Some(node.node_id.clone()), entry)),
        );
    }
    let mut names = HashSet::new();
    if result
        .iter()
        .any(|(_, entry)| !names.insert(entry.name.clone()))
    {
        return Err(
            "Schedule collection IDs must be unique across the deployed application nodes.".into(),
        );
    }
    Ok(result)
}

fn validate_profile(state: &AppState, config: &SchedulePullConfig) -> Result<(), BoxError> {
    for (node, entry) in collections(state)? {
        let definition = load_collection(&entry, &state.module_map, node.as_deref())?;
        let provider = definition
            .provider
            .as_any()
            .downcast_ref::<VercelScheduleProvider>()
            .ok_or("The configured pull profile requires Vercel-backed collection declarations.")?;
        if !provider.shares_backend(&config.provider) {
            return Err("Schedule pull profile must share the actual configured provider binding of every declaration.".into());
        }
    }
    for region in &config.regions {
        config.client(region)?;
    }
    Ok(())
}

/// Receives one actual service message and settles only its opaque, source-owned receipt.
///
/// Returns false only for an empty queue or disabled scheduling. Unknown network/lease outcomes
/// propagate; this method never retries a mutation, replaces an occurrence, or trusts inline JSON.
pub async fn poll_once(
    state: &Arc<AppState>,
    config: &SchedulePullConfig,
    region: &str,
    abort: &CancelToken,
) -> Result<bool, BoxError> {
    if !state.config.schedules_enabled() {
        return Ok(false);
    }
    validate_profile(state, config)?;
    let topic = schedule_queue_topic(&state.agent_name)?;
    let client = config.client(region)?;
    let Some(delivery) = client.receive(&topic, abort).await? else {
        return Ok(false);
    };
    let declared = collections(state)?;
    let requested = delivery
        .payload()
        .get("payload")
        .and_then(|p| p.get("eve"))
        .and_then(|p| p.get("collection"))
        .and_then(|p| p.as_str());
    let selected = declared
        .iter()
        .find(|(_, entry)| Some(entry.name.as_str()) == requested);
    let Some((node, entry)) = selected else {
        // There is no deployed callback owner to notify for an unknown collection.
        client.acknowledge(&delivery, abort).await?;
        return Ok(true);
    };
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &state.config.artifacts_source,
        node.as_deref(),
    )
    .await?;
    let entries = std::slice::from_ref(entry);
    let handling = dispatch_queue_occurrence(ScheduledOccurrenceInput {
        bundle,
        runtime: state.config.runtime.clone(),
        application: &state.agent_name,
        collections: entries,
        delivery: &delivery,
        provider: &config.provider,
        abort,
    });
    let mut handling = std::pin::pin!(handling);
    let mut renewal = tokio::time::interval(config.renewal_interval);
    renewal.tick().await;
    let outcome = loop {
        tokio::select! {
            outcome=&mut handling=>break outcome,
            _=renewal.tick()=>client.renew(&delivery,abort).await?,
        }
    };
    match outcome {
        Ok(()) => client.acknowledge(&delivery, abort).await?,
        Err(error) if error.downcast_ref::<PermanentScheduleError>().is_some() => {
            client.acknowledge(&delivery, abort).await?
        }
        Err(error) => return Err(error),
    }
    Ok(true)
}

/// Host lifecycle handle; stopping intake preserves active handling until shutdown completes.
pub struct ScheduleConsumers {
    stop: tokio::sync::watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl ScheduleConsumers {
    /// Checks configured declarations before the host starts background workers.
    pub fn validate(state: &AppState) -> Result<(), BoxError> {
        match &state.config.schedule_pull {
            Some(config) if state.config.schedules_enabled() => validate_profile(state, config),
            _ => Ok(()),
        }
    }
    /// Starts only an explicitly configured pull profile; does not install a public callback.
    pub fn start(state: Arc<AppState>) -> Result<Self, BoxError> {
        let (stop, _) = tokio::sync::watch::channel(false);
        let Some(config) = state.config.schedule_pull.clone() else {
            return Ok(Self {
                stop,
                tasks: Vec::new(),
            });
        };
        if !state.config.schedules_enabled() {
            return Ok(Self {
                stop,
                tasks: Vec::new(),
            });
        }
        validate_profile(&state, &config)?;
        let runtime_session = adam_runtime::runtime_session::get_active_runtime_session();
        let mut tasks = Vec::new();
        for region in config.regions.clone() {
            let state = state.clone();
            let config = config.clone();
            let session = runtime_session.clone();
            let mut stopped = stop.subscribe();
            tasks.push(tokio::spawn(async move {
                adam_runtime::runtime_session::with_runtime_session(session,async {
                    loop {
                        if *stopped.borrow() {break;}
                        let abort=CancelToken::new();
                        match poll_once(&state,&config,&region,&abort).await {
                            Ok(true)=>{},
                            Ok(false)=>{},
                            Err(error)=>tracing::warn!(%error,region=%region,"scheduled occurrence consumption failed"),
                        }
                        if *stopped.borrow() {break;}
                        tokio::select! {_=tokio::time::sleep(config.idle_interval)=>{},_=stopped.changed()=>break}
                    }
                }).await;
            }));
        }
        Ok(Self { stop, tasks })
    }
    pub fn stop(&self) {
        let _ = self.stop.send(true);
    }
    pub async fn shutdown(self) {
        self.stop();
        for task in self.tasks {
            if let Err(error) = task.await {
                tracing::warn!(%error,"schedule consumer stopped with a task error");
            }
        }
    }
}
