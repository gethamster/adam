//! `agent/sandbox/sandbox.ts` of eve's prewarm scenario apps. eve writes a different
//! `sandbox.ts` per case; the bootstrap command and `revalidationKey` expression it varies come
//! from [`crate::control`] here. The file's own text is what the compiled source hash covers.
use std::sync::Arc;

adam::export!(adam::SandboxDefinition::Own(adam::OwnSandboxDefinition {
    backend: None,
    description: None,
    on_session: Some(Arc::new(|_ctx: adam::SandboxSessionContext| {
        Box::pin(async { Err("root on_session should not run during build prewarm".into()) })
    })),
    bootstrap: Some(Arc::new(|ctx: adam::SandboxBootstrapContext| {
        Box::pin(async move {
            let sandbox = (ctx.use_template)(None).await?;
            sandbox
                .run(adam::SandboxRunOptions::shell(
                    crate::control::current().root_bootstrap_command,
                ))
                .await?;
            Ok(())
        })
    })),
    revalidation_key: crate::control::revalidation_key(crate::control::current().root_revalidation_key),
}));
