pub fn __adam_default() -> adam_definitions::Export {
    use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    let recover: HookHandler = Arc::new(|_, ctx| {
        Box::pin(async move { crate::operation::recover_session(&ctx.session.session().id).await })
    });
    adam_definitions::Export::Hook(Arc::new(HookDefinition {
        events: BTreeMap::from([
            (HookEventKey::Event("turn.started"), recover.clone()),
            (HookEventKey::Event("step.started"), recover),
        ]),
    }))
}
