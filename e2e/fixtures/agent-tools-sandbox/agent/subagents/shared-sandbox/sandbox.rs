//! `agent/subagents/shared-sandbox/sandbox.ts`: shares the parent's live sandbox instead of
//! provisioning its own.
adam::export!(adam::SandboxDefinition::Parent(std::sync::Arc::new(
    |ctx: adam::SandboxParentDefinitionContext| {
        Box::pin(async move {
            match ctx.parent {
                Some(ancestor) => Ok(ancestor.sandbox),
                None => Err(anyhow::anyhow!("shared-sandbox must run as a child").into()),
            }
        })
    }
)));
