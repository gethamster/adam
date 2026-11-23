use super::*;
use adam_compiler::loader::AuthoredModuleLoader;
use adam_context::{
    ContextContainer, ContextReaderExt, deserialize_context, scoped, serialize_context, share,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::runtime_session::with_bundled_compiled_artifacts;

fn state_app(multiple: bool, override_west: bool) -> App {
    let west_mount = if override_west {
        "extensions/west/extension.mjs"
    } else {
        "extensions/west.mjs"
    };
    let mut files = vec![
        ("agent.mjs", ""),
        ("instructions.md", "State.\n"),
        (
            "extensions/east.mjs",
            "import crm from '@acme/crm'; export default crm({apiKey:'east'});",
        ),
    ];
    if multiple {
        files.extend([
            (
                west_mount,
                "import crm from '@acme/crm'; export default crm({apiKey:'west'});",
            ),
            ("subagents/child/agent.mjs", ""),
            ("subagents/child/instructions.md", "Child.\n"),
            (
                "subagents/child/extensions/east.mjs",
                "import crm from '@acme/crm'; export default crm({apiKey:'child'});",
            ),
        ]);
    }
    if override_west {
        files.push(("extensions/west/tools/count.mjs", ""));
    }
    let config = || {
        let mut config = AgentDefinition::new("openai/gpt-5.4");
        config.default_tools = Some(false);
        config.description = Some("State child".into());
        config
    };
    let mut app = App::new(&files, &[
        ("node_modules/@acme/crm/package.json", r#"{"name":"@acme/crm","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/extension.mjs"}}"#),
        ("node_modules/@acme/crm/extension/_manifest.json", r#"{"kind":"eve-extension","formatVersion":3,"builtWithEve":"0.1.0","contractMajor":0}"#),
        ("node_modules/@acme/crm/extension/extension.mjs", ""),
        ("node_modules/@acme/crm/extension/tools/count.mjs", ""),
    ]).export("agent.mjs", Export::Agent(Arc::new(config())))
      .export("extensions/east.mjs", super::mount_scopes::mount("east"));
    if multiple {
        app = app
            .export(west_mount, super::mount_scopes::mount("west"))
            .export(
                "subagents/child/agent.mjs",
                Export::Agent(Arc::new(config())),
            )
            .export(
                "subagents/child/extensions/east.mjs",
                super::mount_scopes::mount("child"),
            );
    }
    let source_path = path::join2(
        &app.project.app_root,
        "node_modules/@acme/crm/extension/tools/count.mjs",
    );
    app.loader.insert(
        source_path.clone(),
        ModuleNamespace::default_factory(Arc::new(|| {
            let state = Arc::new(
                adam_context::define_state("count", || 0_u32)
                    .map_err(|error| adam_compiler::CompileError(error.to_string()))?,
            );
            let definition = ToolDefinition::new(
                "Count this mount.",
                json!({"type":"object"}).as_object().unwrap().clone(),
                Arc::new(move |_, _| {
                    let state = state.clone();
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        state
                            .update(|count| count + 1)
                            .map_err(|error| ToolError::message(error.to_string()))?;
                        Ok(ToolOutcome::Value(json!(
                            state
                                .get()
                                .map_err(|error| ToolError::message(error.to_string()))?
                        )))
                    })
                }),
            );
            Ok(Export::Tool(Arc::new(definition)))
        })),
    );
    if override_west {
        let namespace = app
            .loader
            .load(
                &source_path,
                adam_compiler::loader::AuthoredModuleLoadOptions {
                    external_dependencies: &[],
                    extension_scope_namespace: None,
                },
            )
            .unwrap();
        let override_path = path::join2(&app.project.agent_root, "extensions/west/tools/count.mjs");
        app.loader.insert(override_path, namespace);
    }
    app
}

#[tokio::test]
async fn mounted_state_survives_fresh_bundle_restore_and_rejects_ambiguous_legacy_owners() {
    let artifacts = state_app(true, false).compile_artifacts();
    assert!(
        adam_context::resolve_key("count").is_none(),
        "extension compilation must not register an application state key"
    );
    let raw =
        with_bundled_compiled_artifacts(artifacts.clone(), Some("mounted-state-first"), async {
            let bundle =
                get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
                    .await
                    .unwrap();
            let ctx = share(ContextContainer::new());
            ctx.lock().set(&BUNDLE_KEY, bundle.clone());
            let east = bundle
                .node
                .agent
                .tools
                .iter()
                .find(|tool| tool.name == "east__count")
                .unwrap();
            let west = bundle
                .node
                .agent
                .tools
                .iter()
                .find(|tool| tool.name == "west__count")
                .unwrap();
            let child = bundle
                .graph
                .nodes_by_node_id
                .values()
                .find(|node| {
                    node.agent
                        .tools
                        .iter()
                        .any(|tool| tool.name == "east__count")
                        && node.node_id != bundle.node.node_id
                })
                .unwrap();
            let child = child
                .agent
                .tools
                .iter()
                .find(|tool| tool.name == "east__count")
                .unwrap();
            scoped(ctx.clone(), async {
                let (a, b) = futures::join!(call(east, json!({})), call(west, json!({})));
                assert_eq!((a, b), (json!(1), json!(1)));
                assert_eq!(call(child, json!({})).await, 1);
                assert_eq!(call(east, json!({})).await, 2);
            })
            .await;
            let raw = serialize_context(&ctx.lock()).unwrap();
            assert_eq!(
                raw.keys()
                    .filter(|key| key.starts_with("eve:mount.v1:"))
                    .count(),
                3
            );
            raw
        })
        .await;
    with_bundled_compiled_artifacts(artifacts, Some("mounted-state-fresh"), async {
        let restored = share(
            deserialize_context(
                serde_json::from_slice(&serde_json::to_vec(&raw).unwrap()).unwrap(),
            )
            .await
            .unwrap(),
        );
        let bundle = restored.lock().get(&BUNDLE_KEY).unwrap().clone();
        let east = bundle
            .node
            .agent
            .tools
            .iter()
            .find(|tool| tool.name == "east__count")
            .unwrap();
        scoped(restored.clone(), async {
            assert_eq!(call(east, json!({})).await, 3);
        })
        .await;
        let mut legacy = raw.clone();
        legacy.remove("eve.stateLayout");
        legacy.retain(|key, _| !key.starts_with("eve:mount."));
        legacy.insert("acme-crm.count".into(), json!(41));
        assert!(
            deserialize_context(legacy)
                .await
                .unwrap_err()
                .message()
                .contains("Incompatible")
        );
        let mut invalid = raw.clone();
        invalid.insert("eve.stateLayout".into(), json!(2));
        assert!(deserialize_context(invalid).await.is_err());
        let mut unversioned = raw.clone();
        unversioned.remove("eve.stateLayout");
        assert!(deserialize_context(unversioned).await.is_err());
        let mut unknown = raw.clone();
        unknown.insert("eve:mount.v1:removed:count".into(), json!(1));
        assert!(deserialize_context(unknown).await.is_err());
        let mut incompatible = raw;
        let key = incompatible
            .keys()
            .find(|key| key.starts_with("eve:mount."))
            .unwrap()
            .clone();
        incompatible.insert(key, json!("wrong type"));
        assert!(deserialize_context(incompatible).await.is_err());
    })
    .await;
}

#[tokio::test]
async fn legacy_state_adopts_the_unique_current_mount_and_refuses_unknown_framework_layout() {
    let artifacts = state_app(false, false).compile_artifacts();
    let raw =
        with_bundled_compiled_artifacts(artifacts.clone(), Some("unique-state-first"), async {
            let bundle =
                get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
                    .await
                    .unwrap();
            let ctx = share(ContextContainer::new());
            ctx.lock().set(&BUNDLE_KEY, bundle);
            serialize_context(&ctx.lock()).unwrap()
        })
        .await;
    with_bundled_compiled_artifacts(artifacts, Some("unique-state-fresh"), async {
        let mut legacy = raw;
        legacy.remove("eve.stateLayout");
        legacy.insert("acme-crm.count".into(), json!(41));
        legacy.insert("removed-authored-state".into(), json!(9));
        let restored = share(deserialize_context(legacy.clone()).await.unwrap());
        assert!(!restored.lock().has_durable("removed-authored-state"));
        let bundle = restored.lock().get(&BUNDLE_KEY).unwrap().clone();
        let tool = bundle
            .node
            .agent
            .tools
            .iter()
            .find(|tool| tool.name == "east__count")
            .unwrap();
        scoped(restored.clone(), async {
            assert_eq!(call(tool, json!({})).await, 42);
        })
        .await;
        assert_eq!(
            serialize_context(&restored.lock()).unwrap()["eve.stateLayout"],
            1
        );
        let stale = adam_context::state::mounted_state_key_name("removed-current-owner", "count");
        adam_context::ContextKey::<u32>::dynamic(stale.clone()).unwrap();
        let mut stale_data = serialize_context(&restored.lock()).unwrap();
        stale_data.insert(stale, json!(9));
        assert!(
            deserialize_context(stale_data).await.is_err(),
            "a prior process registration is not current mount ownership"
        );
        legacy.insert("eve.removedFrameworkState".into(), json!("private"));
        assert!(deserialize_context(legacy).await.is_err());
    })
    .await;
}

#[tokio::test]
async fn authored_mount_override_keeps_its_state_inside_the_declaring_mount() {
    let artifacts = state_app(true, true).compile_artifacts();
    assert!(adam_context::resolve_key("count").is_none());
    with_bundled_compiled_artifacts(artifacts, Some("mounted-state-override"), async {
        let bundle =
            get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
                .await
                .unwrap();
        let east = bundle
            .node
            .agent
            .tools
            .iter()
            .find(|tool| tool.name == "east__count")
            .unwrap();
        let west = bundle
            .node
            .agent
            .tools
            .iter()
            .find(|tool| tool.name == "west__count")
            .unwrap();
        let ctx = share(ContextContainer::new());
        ctx.lock().set(&BUNDLE_KEY, bundle.clone());
        scoped(ctx.clone(), async {
            assert_eq!(call(east, json!({})).await, 1);
            assert_eq!(call(west, json!({})).await, 1);
        })
        .await;
        assert_eq!(
            serialize_context(&ctx.lock())
                .unwrap()
                .keys()
                .filter(|key| key.starts_with("eve:mount.v1:"))
                .count(),
            2
        );
    })
    .await;
}
