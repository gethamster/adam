//! Typed operations for authored Adam tools. Task capabilities stay in the private ledger.

use std::collections::BTreeSet;
use std::sync::Arc;

use adam_definitions::connection::ToolAuthProvider;
use adam_definitions::tool::{ToolContext, ToolError, WebhookOptions, WorkflowToolContext};
use serde_json::{Value, json};

use crate::channel::operation_key;
use crate::{BoardClient, DeliveryLedger, EngageError, TaskClaim};

/// App-scoped Engage tools. Scope and URL come from installation configuration, never a model.
#[derive(Clone)]
pub struct EngageTools {
    client: BoardClient,
    ledger: DeliveryLedger,
    channels: BTreeSet<String>,
    auth: Option<ToolAuthProvider>,
}

impl std::fmt::Debug for EngageTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngageTools")
            .field("client", &self.client)
            .field("channels", &self.channels)
            .finish_non_exhaustive()
    }
}

impl EngageTools {
    /// Creates tools restricted to exactly the configured channels.
    pub fn new(
        client: BoardClient,
        ledger: DeliveryLedger,
        channels: BTreeSet<String>,
    ) -> Result<Self, EngageError> {
        if channels.is_empty() {
            return Err(EngageError::Configuration(
                "at least one tool channel is required".into(),
            ));
        }
        Ok(Self {
            client,
            ledger,
            channels,
            auth: None,
        })
    }

    /// Resolves per-call credentials through Adam's trusted connection authorization flow.
    pub fn with_auth(mut self, auth: ToolAuthProvider) -> Self {
        self.auth = Some(auth);
        self
    }

    async fn client(&self, ctx: &dyn ToolContext) -> Result<BoardClient, EngageError> {
        let Some(provider) = &self.auth else {
            return Ok(self.client.clone());
        };
        let result = ctx
            .get_token(provider.clone(), None)
            .await
            .map_err(EngageError::Authorization)?;
        let client = BoardClient::new(
            self.client.url(),
            Arc::new(move || {
                let token = result.token.clone();
                Box::pin(async move { Ok(token) })
            }),
        )?;
        match self.client.profile() {
            Some(profile) => client.with_profile(profile),
            None => Ok(client),
        }
    }

    fn allow(&self, channel: &str) -> Result<(), EngageError> {
        if self.channels.contains(channel) {
            Ok(())
        } else {
            Err(EngageError::Configuration(
                "channel is outside this installation's scope".into(),
            ))
        }
    }

    async fn checked_thread(&self, client: &BoardClient, id: &str) -> Result<Value, EngageError> {
        let thread = client.read_thread(id).await?;
        let channel = thread["message"]["channel"]
            .as_str()
            .ok_or_else(|| EngageError::Response("thread has no channel".into()))?;
        self.allow(channel)?;
        Ok(thread)
    }

    /// Reads a thread after enforcing the configured channel scope.
    pub async fn read(&self, thread: &str, ctx: &dyn ToolContext) -> Result<Value, EngageError> {
        let client = self.client(ctx).await?;
        self.checked_thread(&client, thread).await
    }

    /// Searches text within one explicitly allowed channel.
    pub async fn search(
        &self,
        channel: &str,
        text: &str,
        ctx: &dyn ToolContext,
    ) -> Result<Value, EngageError> {
        self.allow(channel)?;
        self.client(ctx)
            .await?
            .search(&[
                ("channel".into(), channel.into()),
                ("text".into(), text.into()),
            ])
            .await
    }

    /// Starts a scoped conversation with a session/turn/call-derived operation ID.
    pub async fn post(
        &self,
        channel: &str,
        text: &str,
        attachments: &[String],
        ctx: &dyn ToolContext,
    ) -> Result<Value, EngageError> {
        self.allow(channel)?;
        let key = call_key(ctx, "post", channel);
        self.client(ctx)
            .await?
            .post(&json!({"channel":channel,"text":text,"attachments":attachments,"id":key}))
            .await
    }

    /// Replies in a scoped thread without duplicating a retried logical call.
    pub async fn reply(
        &self,
        thread: &str,
        text: &str,
        ctx: &dyn ToolContext,
    ) -> Result<Value, EngageError> {
        let client = self.client(ctx).await?;
        self.checked_thread(&client, thread).await?;
        client
            .reply(thread, text, &call_key(ctx, "reply", thread))
            .await
    }

    /// Creates shared work after checking the channel and prerequisite visibility.
    pub async fn create_task(
        &self,
        channel: &str,
        text: &str,
        needs: &[String],
        ctx: &dyn ToolContext,
    ) -> Result<Value, EngageError> {
        self.allow(channel)?;
        let client = self.client(ctx).await?;
        for need in needs {
            self.checked_thread(&client, need).await?;
        }
        client.create_task(&json!({"channel":channel,"text":text,"needs":needs,"id":call_key(ctx,"task",channel)})).await
    }

    /// Claims work and stores the secret token privately. The model receives no capability.
    pub async fn claim(
        &self,
        task: &str,
        lease: u64,
        ctx: &dyn ToolContext,
    ) -> Result<Value, EngageError> {
        let client = self.client(ctx).await?;
        self.checked_thread(&client, task).await?;
        // Prepare and persist a secret before the HTTP request so a timeout can repeat the
        // same claim token, as the Board protocol permits.
        let capability = self.ledger.prepare_claim(task, &ctx.session().id).await?;
        let mut result = client
            .claim_task(task, &json!({"lease":lease,"token":capability.token}))
            .await?;
        let claim: TaskClaim = serde_json::from_value(result["claim"].clone())?;
        self.ledger
            .save_claim(task, &ctx.session().id, &claim)
            .await?;
        if let Some(object) = result.as_object_mut() {
            object.remove("claim");
        }
        Ok(result)
    }

    /// Renews, releases, completes, or fails the capability held by this exact Adam session.
    pub async fn task_action(
        &self,
        task: &str,
        action: &str,
        note: Option<&str>,
        lease: Option<u64>,
        ctx: &dyn ToolContext,
    ) -> Result<Value, EngageError> {
        if !["renew", "release", "complete", "fail"].contains(&action) {
            return Err(EngageError::Configuration(
                "unsupported claimed task operation".into(),
            ));
        }
        let client = self.client(ctx).await?;
        self.checked_thread(&client, task).await?;
        let operation = call_key(ctx, action, task);
        if let Some(result) = self.ledger.operation(&operation).await? {
            return Ok(result);
        }
        let capability = self.ledger.claim(task, &ctx.session().id).await?;
        let mut body = json!({"epoch":capability.epoch,"token":capability.token});
        if let Some(note) = note {
            body[if action == "complete" {
                "result"
            } else {
                "reason"
            }] = note.into();
        }
        if let Some(lease) = lease {
            body["lease"] = lease.into();
        }
        let result = client.task_action(task, action, &body).await;
        match result {
            Err(error) if matches!(&error, EngageError::Board { code, .. } if code == "claim_lost") =>
            {
                self.ledger.drop_claim(task, &ctx.session().id).await?;
                Err(error)
            }
            Ok(result) => {
                if action == "renew" {
                    let until = result["until"]
                        .as_str()
                        .or_else(|| result["claim"]["until"].as_str())
                        .or_else(|| result["task"]["task"]["claim"]["until"].as_str())
                        .ok_or_else(|| EngageError::Response("renewal has no deadline".into()))?;
                    self.ledger
                        .save_claim(
                            task,
                            &ctx.session().id,
                            &TaskClaim {
                                until: until.into(),
                                ..capability
                            },
                        )
                        .await?;
                }
                let result = crate::ledger::public_operation(result);
                self.ledger.save_operation(&operation, &result).await?;
                if action != "renew" {
                    self.ledger.drop_claim(task, &ctx.session().id).await?;
                }
                Ok(result)
            }
            Err(error) => Err(error),
        }
    }

    async fn read_step(
        &self,
        name: &str,
        thread: &str,
        ctx: &dyn WorkflowToolContext,
        client: &BoardClient,
    ) -> Result<Value, ToolError> {
        let tools = self.clone();
        let client = client.clone();
        ctx.step(
            name,
            json!({"thread":thread}),
            Arc::new(move |input| {
                let tools = tools.clone();
                let client = client.clone();
                Box::pin(async move {
                    let thread = input["thread"]
                        .as_str()
                        .ok_or_else(|| ToolError::message("invalid wait thread"))?;
                    tools
                        .checked_thread(&client, thread)
                        .await
                        .map_err(tool_error)
                })
            }),
        )
        .await
    }

    /// Parks an Adam workflow and re-reads canonical state after a channel event wakes it.
    /// No process holds a long poll while the workflow is suspended.
    pub async fn wait(
        &self,
        thread: &str,
        ctx: &dyn WorkflowToolContext,
    ) -> Result<Value, ToolError> {
        let client = self.client(ctx).await.map_err(tool_error)?;
        let before = self
            .read_step("engage.before-wait", thread, ctx, &client)
            .await?;
        let root = before["message"]["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ToolError::message("wait thread has no root"))?;
        let callback = ctx.create_webhook(WebhookOptions::default())?;
        if callback.get_conflict().await?.is_some() {
            callback.dispose();
            return Err(ToolError::message(
                "Engage wait callback belongs to another workflow",
            ));
        }
        let key = call_key(ctx, "wait", thread);
        let target = operation_key(&[client.url(), root]);
        let ledger = self.ledger.clone();
        let registration = json!({"id":key,"target":target,"callback":callback.url()});
        let registered = ctx
            .step(
                "engage.register-wait",
                registration,
                Arc::new(move |input| {
                    let ledger = ledger.clone();
                    Box::pin(async move {
                        let id = input["id"]
                            .as_str()
                            .ok_or_else(|| ToolError::message("invalid wait ID"))?;
                        let target = input["target"]
                            .as_str()
                            .ok_or_else(|| ToolError::message("invalid wait target"))?;
                        let callback = input["callback"]
                            .as_str()
                            .ok_or_else(|| ToolError::message("invalid wait callback"))?;
                        ledger
                            .register_wait(id, target, callback)
                            .await
                            .map_err(tool_error)?;
                        Ok(Value::Null)
                    })
                }),
            )
            .await;
        if let Err(error) = registered {
            callback.dispose();
            return Err(error);
        }
        let result = async {
            // Re-read after registration so an event between the initial snapshot and
            // durable relay insertion cannot strand the workflow.
            let current = self
                .read_step("engage.after-register", thread, ctx, &client)
                .await?;
            if thread_content(&before) != thread_content(&current) {
                return Ok(current);
            }
            callback.next().await?;
            self.read_step("engage.after-wake", thread, ctx, &client)
                .await
        }
        .await;
        let ledger = self.ledger.clone();
        let finished = ctx
            .step(
                "engage.finish-wait",
                json!({"id":key}),
                Arc::new(move |input| {
                    let ledger = ledger.clone();
                    Box::pin(async move {
                        let id = input["id"]
                            .as_str()
                            .ok_or_else(|| ToolError::message("invalid wait ID"))?;
                        ledger.finish_wait(id).await.map_err(tool_error)?;
                        Ok(Value::Null)
                    })
                }),
            )
            .await;
        callback.dispose();
        finished?;
        result
    }
}

fn call_key(ctx: &dyn ToolContext, action: &str, target: &str) -> String {
    operation_key(&[
        &ctx.session().id,
        &ctx.session().turn.id,
        ctx.call_id(),
        action,
        target,
    ])
}

fn tool_error(error: EngageError) -> ToolError {
    ToolError::message(error.to_string())
}

fn thread_content(thread: &Value) -> Value {
    let mut thread = thread.clone();
    if let Some(object) = thread.as_object_mut() {
        object.remove("cursor");
    }
    thread
}
