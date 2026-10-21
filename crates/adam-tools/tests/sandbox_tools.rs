mod common;

use adam_context::scoped;
use adam_definitions::tool::{ToolExecution, ToolOutcome};
use adam_tools::tools;
use common::{FakeSandbox, scope_with_sandbox, tool_context};
use serde_json::json;

async fn run(
    tool: &adam_definitions::tool::ToolDefinition,
    input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let ToolExecution::Inline(execute) = &tool.execution else {
        panic!("inline tool");
    };
    match execute(input, tool_context("test")).await {
        Ok(ToolOutcome::Value(value)) => Ok(value),
        Ok(_) => panic!("unexpected outcome"),
        Err(error) => Err(error.to_string()),
    }
}

#[tokio::test]
async fn read_then_write_enforces_read_before_write() {
    let sandbox = FakeSandbox::new("s1").with_file("/workspace/a.txt", "one\ntwo\nthree\n");
    let ctx = scope_with_sandbox(sandbox.clone());
    scoped(ctx, async move {
        let write = tools::write_file();
        let error = run(
            &write,
            json!({"filePath": "/workspace/a.txt", "content": "x"}),
        )
        .await
        .unwrap_err();
        assert!(error.contains("You must read file /workspace/a.txt before overwriting it"));

        let read = tools::read_file();
        let value = run(&read, json!({"filePath": "/workspace/a.txt", "limit": 2}))
            .await
            .unwrap();
        assert_eq!(value["content"], "1: one\n2: two");
        assert_eq!(value["nextOffset"], 3);
        assert_eq!(value["totalLines"], 3);
        assert_eq!(value["truncated"], true);

        let value = run(
            &write,
            json!({"filePath": "/workspace/a.txt", "content": "new"}),
        )
        .await
        .unwrap();
        assert_eq!(value, json!({"existed": true, "path": "/workspace/a.txt"}));
        assert_eq!(sandbox.files.lock()["/workspace/a.txt"], "new");

        // External modification after the read is detected.
        sandbox
            .files
            .lock()
            .insert("/workspace/a.txt".into(), "changed".into());
        let error = run(
            &write,
            json!({"filePath": "/workspace/a.txt", "content": "again"}),
        )
        .await
        .unwrap_err();
        assert!(error.contains("has been modified since it was last read"));

        // New files need no prior read; $HOME resolves through the sandbox probe.
        let value = run(
            &write,
            json!({"filePath": "$HOME/notes.md", "content": "hi"}),
        )
        .await
        .unwrap();
        assert_eq!(
            value,
            json!({"existed": false, "path": "/home/agent/notes.md"})
        );
    })
    .await;
}

#[tokio::test]
async fn read_file_errors() {
    let sandbox = FakeSandbox::new("s2")
        .with_file("/workspace/empty.txt", "")
        .with_file("/workspace/bin", "a\0b");
    scoped(scope_with_sandbox(sandbox), async {
        let read = tools::read_file();
        let error = run(&read, json!({"filePath": "relative.txt"})).await.unwrap_err();
        assert!(error.contains("filePath must be an absolute path"));
        let error = run(&read, json!({"filePath": "/workspace/missing"})).await.unwrap_err();
        assert!(error.starts_with("File not found: /workspace/missing"));
        let error = run(&read, json!({"filePath": "/workspace/bin"})).await.unwrap_err();
        assert!(error.contains("NUL bytes"));
        let value = run(&read, json!({"filePath": "/workspace/empty.txt"})).await.unwrap();
        assert_eq!(value, json!({"content": "", "path": "/workspace/empty.txt", "totalLines": 0, "truncated": false}));
        let error = run(&read, json!({"filePath": "/workspace/empty.txt", "offset": 2})).await.unwrap_err();
        assert!(error.contains("past the end of the file (0 lines)"));
    })
    .await;
}

#[tokio::test]
async fn bash_truncates_tail() {
    let long: String = (0..2100).map(|i| format!("l{i}\n")).collect();
    let sandbox = FakeSandbox::new("s3").respond("echo", 3, &long, "warn\n");
    scoped(scope_with_sandbox(sandbox), async {
        let value = run(&tools::bash(), json!({"command": "echo hi"}))
            .await
            .unwrap();
        assert_eq!(value["exitCode"], 3);
        assert_eq!(value["truncated"], true);
        assert!(
            value["stdout"]
                .as_str()
                .unwrap()
                .starts_with("[stdout truncated: showing last 2000 of 2100 lines]\n")
        );
        assert_eq!(value["stderr"], "warn\n");
    })
    .await;
}

#[tokio::test]
async fn glob_and_grep_fall_back_to_posix() {
    let sandbox = FakeSandbox::new("s4")
        .respond(
            "find",
            0,
            "/workspace/src/a.ts\n/workspace/src/./b.ts\n",
            "",
        )
        .respond("grep", 0, "/workspace/src/a.ts:1:hello\n", "");
    scoped(scope_with_sandbox(sandbox.clone()), async {
        let value = run(&tools::glob(), json!({"pattern": "**/*.ts"}))
            .await
            .unwrap();
        assert_eq!(value["count"], 2);
        assert_eq!(value["content"], "/workspace/src/a.ts\n/workspace/src/b.ts");
        let value = run(&tools::grep(), json!({"pattern": "hello", "limit": 5}))
            .await
            .unwrap();
        assert_eq!(value["matchCount"], 1);
        assert_eq!(value["truncated"], false);
        assert_eq!(value["content"], "/workspace/src/a.ts:1:hello");
        let commands = sandbox.commands.lock().clone();
        assert!(
            commands
                .iter()
                .any(|c| c.starts_with("find '/workspace' -type f"))
        );
        let grep = commands.iter().find(|c| c.starts_with("grep ")).unwrap();
        for flag in [
            "-r",
            "-n",
            "-H",
            "--exclude-dir=.git",
            "--binary-files=without-match",
            "-E",
        ] {
            assert!(
                grep.split_whitespace().any(|arg| arg == flag),
                "{flag}: {grep}"
            );
        }
        assert!(grep.contains("-e 'hello' '/workspace'"), "{grep}");
    })
    .await;
}

#[tokio::test]
async fn glob_reports_failures() {
    let sandbox = FakeSandbox::new("s5").respond("find", 2, "", "find: bad\n");
    scoped(scope_with_sandbox(sandbox), async {
        let error = run(&tools::glob(), json!({"pattern": "*.rs", "path": "/nope"}))
            .await
            .unwrap_err();
        assert!(error.starts_with("glob failed (exit 2): find: bad"));
    })
    .await;
}

#[tokio::test]
async fn todo_reads_and_writes_state() {
    let sandbox = FakeSandbox::new("s6");
    scoped(scope_with_sandbox(sandbox), async {
        let todo = tools::todo();
        let value = run(&todo, json!({})).await.unwrap();
        assert_eq!(value["counts"]["total"], 0);
        let value = run(
            &todo,
            json!({"todos": [
                {"content": "a", "priority": "high", "status": "in_progress"},
                {"content": "b", "priority": "low", "status": "completed"}
            ]}),
        )
        .await
        .unwrap();
        assert_eq!(value["counts"]["in_progress"], 1);
        assert_eq!(value["counts"]["completed"], 1);
        let message = tools::get_todo_compaction_message().unwrap();
        let text = adam_model::extract_message_text(&message);
        assert!(text.starts_with(tools::TODO_COMPACTION_PRESERVATION_LABEL));
        assert!(text.contains("- [ ] [high] a"));
        assert!(text.contains("- [x] [low] b"));
    })
    .await;
}

#[tokio::test]
async fn load_skill_reads_authored_and_hints_connections() {
    let sandbox = FakeSandbox::new("s7");
    let ctx = scope_with_sandbox(sandbox);
    ctx.lock().set_virtual_context(
        &adam_tools::AUTHORED_SKILLS_KEY,
        std::sync::Arc::new(vec![adam_tools::AuthoredSkill {
            name: "forecasting".into(),
            description: "Forecasts".into(),
            markdown: "# Forecasting".into(),
        }]),
    );
    scoped(ctx, async {
        let value = run(&tools::load_skill(), json!({"skill": "forecasting"}))
            .await
            .unwrap();
        assert_eq!(value, "# Forecasting");
        let error = run(&tools::load_skill(), json!({"skill": "nope"}))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "No skill named \"nope\". Available skills: forecasting."
        );
    })
    .await;
}
