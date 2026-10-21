use super::*;
use crate::reaction::ReactionInput;
impl Chat {
    /// Registers a handler for every added or removed reaction.
    pub fn on_reaction<F, Fut>(&self, handler: F)
    where
        F: Fn(ReactionEvent) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner
            .handlers
            .lock()
            .on_reaction
            .push((None, Arc::new(move |event| Box::pin(handler(event)))));
    }
    /// Registers a handler for the supplied canonical emoji names.
    pub fn on_reaction_matching<F, Fut>(&self, emoji: Vec<String>, handler: F)
    where
        F: Fn(ReactionEvent) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.inner
            .handlers
            .lock()
            .on_reaction
            .push((Some(emoji), Arc::new(move |event| Box::pin(handler(event)))));
    }
    /// Dispatches through the registered adapter without turning reactions into message deliveries.
    pub async fn process_reaction(
        &self,
        input: ReactionInput,
        _options: &WebhookOptions,
    ) -> Result<(), BoxError> {
        let adapter = self
            .try_get_adapter(&input.adapter_name)
            .ok_or("Reaction adapter is not registered.")?;
        for value in [
            &input.thread_id,
            &input.message_id,
            &input.user.user_id,
            &input.emoji,
            &input.raw_emoji,
        ] {
            if value.is_empty() || value.len() > 2048 || value.chars().any(char::is_control) {
                return Err("Invalid reaction identity.".into());
            }
        }
        if input.message.as_ref().is_some_and(|message| {
            message.id != input.message_id || message.thread_id != input.thread_id
        }) {
            return Err("Reaction target is outside its thread scope.".into());
        }
        let thread = Thread {
            channel_id: adapter.channel_id_from_thread_id(&input.thread_id),
            channel_visibility: adapter.get_channel_visibility(Some(&input.thread_id)),
            is_dm: adapter.is_dm(Some(&input.thread_id)),
            id: input.thread_id.clone(),
            adapter,
            current_message: input.message.clone(),
        };
        let event = ReactionEvent {
            adapter_name: input.adapter_name,
            added: input.added,
            emoji: input.emoji,
            raw_emoji: input.raw_emoji,
            message_id: input.message_id,
            thread_id: input.thread_id,
            user: input.user,
            raw: input.raw,
            message: input.message,
            thread,
        };
        let tasks = self
            .inner
            .handlers
            .lock()
            .on_reaction
            .iter()
            .filter(|(names, _)| {
                names
                    .as_ref()
                    .is_none_or(|names| names.contains(&event.emoji))
            })
            .map(|(_, handler)| handler(event.clone()))
            .collect();
        run_tasks(self.inner.config.concurrency, tasks).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Author, MemoryState, ReactionInput, TestAdapter};
    fn chat() -> Chat {
        let adapter = Arc::new(TestAdapter::new("test"));
        Chat::new(ChatConfig {
            user_name: "bot".into(),
            adapters: [("test".into(), adapter as Arc<dyn ChatAdapter>)].into(),
            state: Arc::new(MemoryState::new()),
            concurrency: Concurrency::Sequential,
        })
    }
    fn input(emoji: &str) -> ReactionInput {
        ReactionInput {
            adapter_name: "test".into(),
            added: true,
            emoji: emoji.into(),
            raw_emoji: emoji.into(),
            message_id: "target".into(),
            thread_id: "thread-one".into(),
            user: Author {
                user_id: "alice".into(),
                ..Default::default()
            },
            message: None,
            raw: serde_json::json!({}),
        }
    }
    #[tokio::test]
    async fn filters_by_canonical_name_without_message_tier_dispatch() {
        let chat = chat();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let captured = seen.clone();
        chat.on_reaction_matching(vec!["heart".into()], move |event| {
            assert_eq!(event.thread.adapter.name(), "test");
            captured.lock().push("filtered");
            async { Ok(()) }
        });
        let captured = seen.clone();
        chat.on_reaction(move |_| {
            captured.lock().push("all");
            async { Ok(()) }
        });
        chat.on_any_new_message(|_, _| async { panic!("reaction entered message dispatch") });
        chat.process_reaction(input("heart"), &Default::default())
            .await
            .unwrap();
        chat.process_reaction(input("thumbs_up"), &Default::default())
            .await
            .unwrap();
        assert_eq!(*seen.lock(), vec!["filtered", "all", "all"]);
    }
    #[tokio::test]
    async fn foreign_target_unknown_adapter_and_invalid_identity_never_reach_a_handler() {
        let chat = chat();
        chat.on_reaction(|_| async { panic!("invalid reaction reached handler") });
        let mut unknown = input("heart");
        unknown.adapter_name = "other".into();
        assert!(
            chat.process_reaction(unknown, &Default::default())
                .await
                .is_err()
        );
        let mut foreign = input("heart");
        foreign.message = Some(Message {
            id: "target".into(),
            thread_id: "foreign-thread".into(),
            ..Default::default()
        });
        assert!(
            chat.process_reaction(foreign, &Default::default())
                .await
                .is_err()
        );
        let mut unattributed = input("heart");
        unattributed.user.user_id.clear();
        assert!(
            chat.process_reaction(unattributed, &Default::default())
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn reaction_handler_failures_reach_the_webhook_owner() {
        let chat = chat();
        chat.on_reaction(|_| async { Err("durable delivery failed".into()) });
        assert!(
            chat.process_reaction(input("heart"), &Default::default())
                .await
                .is_err()
        );
    }
}
