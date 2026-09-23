//! `agent/subagents/researcher/sandbox/sandbox.ts` of eve's prewarm scenario app.
use std::sync::Arc;

adam::export!(adam::SandboxDefinition::Own(adam::OwnSandboxDefinition {
    backend: None,
    description: None,
    on_session: Some(Arc::new(|_ctx: adam::SandboxSessionContext| {
        Box::pin(async { Err("child on_session should not run during build prewarm".into()) })
    })),
    bootstrap: Some(Arc::new(|ctx: adam::SandboxBootstrapContext| {
        Box::pin(async move {
            let sandbox = (ctx.use_template)(None).await?;
            sandbox
                .run(adam::SandboxRunOptions::shell("echo child-bootstrap"))
                .await?;
            Ok(())
        })
    })),
    revalidation_key: Some(Arc::new(|| Ok("child-bootstrap-v1".to_string()))),
}));
