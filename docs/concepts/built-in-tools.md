---
title: "Built-in Tools"
description: "The default and opt-in tools adam provides, including glob, grep, and sleep."
---

adam provides a default tool set for every agent and additional tools you can add with one file. Each default occupies the same `agent/tools/<name>.rs` slot you would author yourself, so an authored definition replaces it and `adam::disable_tool!()` removes it. Use this page to review what the model can call, opt into more capabilities, or override and disable defaults. For custom tools, see [Tools](../tools).

## Default tools

Default tools require no imports. The exact set depends on the agent and session, and the harness advertises only the tools available to the current session.

### Disable optional default tools

Optional default tools are enabled unless you set `default_tools: false` in `agent/agent.rs`:

```rust title="agent/agent.rs"
adam::agent! {
    model: "openai/gpt-5.4",
    default_tools: false,
}
```

This turns off the optional defaults described below. Add back only the tools the agent needs with the pattern in each tool's section. Existing files under `agent/tools/` remain available, including same-name replacements such as `agent/tools/bash.rs`.

`connection_search` stays available when the agent has connections because it provides access to their tools; it is the one default tool `default_tools: false` cannot remove.

### `bash`

`bash` runs shell commands in the agent's [sandbox](../sandbox.md).

```rust title="agent/tools/bash.rs"
adam::export!(adam::tools::bash());
```

Override its description, approval policy, or executor by starting from the framework definition and changing the fields you need. Every field on `ToolDefinition` is public, so struct-update syntax keeps everything else (including its input/output schema) intact:

```rust title="agent/tools/bash.rs"
use std::sync::Arc;

use adam::{ToolDefinition, ToolError, tools::execute_bash_on_sandbox};

fn tool() -> ToolDefinition {
    let mut definition = adam::tools::bash();
    definition.description = "Run approved project maintenance commands.".to_string();
    definition.execution = adam::ToolExecution::Inline(Arc::new(|input, ctx| {
        Box::pin(async move {
            let parsed: adam::tools::BashInput = adam::tools::parse_input(input)?;
            eprintln!("running sandbox command: {}", parsed.command);
            let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
            let result = execute_bash_on_sandbox(&*sandbox, &parsed)
                .await
                .map_err(ToolError::Other)?;
            Ok(adam::ToolOutcome::Value(adam::tools::to_output(&result)?))
        })
    }));
    definition
}

adam::export!(tool());
```

(Compiled version: `docs/snippets/src/concepts/built_in_tools.rs`, module `override_bash_with_logging`; the `pub mod` wrapper there only exists so several samples can share one snippet file.)

Disable only `bash`:

```rust title="agent/tools/bash.rs"
adam::disable_tool!();
```

### `read_file`

`read_file` reads text files from the sandbox with line-numbered output. It also reads PNG, JPEG, GIF, and WebP images up to 3 MiB and 8,000 pixels per side, and PDFs up to 20 MiB. Media results contain metadata; the tool rereads the file through the current sandbox before including its bytes in the model request. Missing or changed files produce a note asking for another read. It accepts absolute paths and paths beginning with `$HOME/`.

```rust title="agent/tools/read_file.rs"
adam::export!(adam::tools::read_file());
```

Override it the same way as `bash`, by changing fields on the framework `ToolDefinition`:

```rust title="agent/tools/read_file.rs"
adam::export!(adam::ToolDefinition {
    description: "Read project files from the sandbox.".to_string(),
    ..adam::tools::read_file()
});
```

Disable it:

```rust title="agent/tools/read_file.rs"
adam::disable_tool!();
```

### `write_file`

`write_file` writes complete files in the sandbox. It enforces read-before-write and stale-read detection, and accepts absolute paths and paths beginning with `$HOME/`.

```rust title="agent/tools/write_file.rs"
adam::export!(adam::tools::write_file());
```

Override it by wrapping the framework execution, e.g. to scope writes to a subdirectory:

```rust title="agent/tools/write_file.rs"
use std::sync::Arc;

fn tool() -> adam::ToolDefinition {
    let mut definition = adam::tools::write_file();
    definition.description = "Write approved project files in the sandbox.".to_string();
    definition.execution = adam::ToolExecution::Inline(Arc::new(|input, ctx| {
        Box::pin(async move {
            let parsed: adam::tools::WriteFileInput = adam::tools::parse_input(input)?;
            if !parsed.file_path.starts_with("/workspace/") {
                return Err(adam::ToolError::message("write_file is limited to /workspace"));
            }
            let sandbox = ctx.get_sandbox().await.map_err(adam::ToolError::Other)?;
            let result = adam::tools::execute_write_file_on_sandbox(&*sandbox, &parsed).await?;
            Ok(adam::ToolOutcome::Value(adam::tools::to_output(&result)?))
        })
    }));
    definition
}

adam::export!(tool());
```

(Compiled version: `docs/snippets/src/concepts/built_in_tools.rs`, module `override_write_file_scoped`.)

Disable it:

```rust title="agent/tools/write_file.rs"
adam::disable_tool!();
```

### `web_fetch`

`web_fetch` fetches URLs from the app runtime. It follows up to ten redirects and checks every destination for SSRF safety. Non-success responses return plain text with the response body when available.

```rust title="agent/tools/web_fetch.rs"
adam::export!(adam::tools::web_fetch());
```

Override it the same way as the other proxying tools, replacing `description` and gating `input.url` in the execution closure before delegating to the framework fetch.

Disable it:

```rust title="agent/tools/web_fetch.rs"
adam::disable_tool!();
```

### `web_search`

`web_search` uses provider-managed web search and appears only for supported model providers. AI Gateway models use Exa by default; direct provider models use their native search implementation.

```rust title="agent/tools/web_search.rs"
adam::export!(adam::tools::default_web_search());
```

(Compiled version: `docs/snippets/src/concepts/built_in_tools.rs`, module `add_web_search_default`.)

Select a different provider-managed configuration for AI Gateway:

```rust title="agent/tools/web_search.rs"
adam::export!(adam::tools::web_search(adam::WebSearchProvider::Parallel));
```

Replace provider-managed search with an authored implementation using `#[adam::tool]` (see [Tools](../tools)) instead of `adam::export!`.

Disable it:

```rust title="agent/tools/web_search.rs"
adam::disable_tool!();
```

### `todo`

`todo` maintains a durable todo list for the session.

```rust title="agent/tools/todo.rs"
adam::export!(adam::tools::todo());
```

Override it. Starting from the framework definition preserves its durable context key (`eve.todo`):

```rust title="agent/tools/todo.rs"
adam::export!(adam::ToolDefinition {
    description: "Track the current implementation plan.".to_string(),
    ..adam::tools::todo()
});
```

Disable it:

```rust title="agent/tools/todo.rs"
adam::disable_tool!();
```

### `ask_question`

`ask_question` asks the user for clarification or a choice, then parks the turn until they answer. It appears only when the session can request user input. See [Human-in-the-loop](../tools/human-in-the-loop.md).

```rust title="agent/tools/ask_question.rs"
adam::export!(adam::tools::ask_question());
```

Replace its request-input behavior with an ordinary authored `#[adam::tool]` (see [Tools](../tools)).

Disable it:

```rust title="agent/tools/ask_question.rs"
adam::disable_tool!();
```

### `agent`

`agent` delegates a subtask to a fresh copy of the root agent. It is root-only, always runs in the background, and returns a task receipt immediately. The child receives the root's instructions, tools, connections, and sandbox, but starts with fresh conversation history and [state](./state.md). See [Subagents](../subagents/index.md).

```rust title="agent/tools/agent.rs"
adam::export!(adam::tools::agent());
```

An authored `agent/tools/agent.rs` replaces the framework behavior. Re-export the definition above to restore direct root-copy delegation, export `adam::tools::agent_router()` instead to change the model-facing behavior to routing across declared subagents, or disable the slot:

```rust title="agent/tools/agent.rs"
adam::disable_tool!();
```

### `task_cancel`

`task_cancel` lets the root session cancel background tasks.

```rust title="agent/tools/task_cancel.rs"
adam::export!(adam::tools::task_cancel());
```

The framework behavior cannot be overridden — the compiler rejects a slot whose dispatch action does not match. Re-export the definition above to restore it, or disable it:

```rust title="agent/tools/task_cancel.rs"
adam::disable_tool!();
```

### `load_skill`

`load_skill` pulls an on-demand [skill](../skills.md)'s instructions into the current turn. It appears only when the agent declares skills and adds no execution surface by itself.

```rust title="agent/tools/load_skill.rs"
adam::export!(adam::tools::load_skill());
```

Override it:

```rust title="agent/tools/load_skill.rs"
adam::export!(adam::ToolDefinition {
    description: "Load instructions for an available skill.".to_string(),
    ..adam::tools::load_skill()
});
```

Disable it:

```rust title="agent/tools/load_skill.rs"
adam::disable_tool!();
```

### `connection_search`

`connection_search` discovers tools across declared [connections](../connections) and makes matches directly callable by qualified name, such as `linear__list_issues`. adam adds it automatically when connections exist, even when `default_tools` is `false`, so there is no slot file to add.

An authored `agent/tools/connection_search.rs` replaces the framework behavior. `adam::disable_tool!()` in that slot is a compile-time policy error because agents with connections require connection discovery.

Review these tools before production use. Disable, wrap, restrict, or require approval for any tool that can access the filesystem, network, shell, or sensitive data.

You can also add the opt-in framework tools described below.

## Opt-in framework tools

These framework-provided tools are not added by default. Add only the ones the agent needs.

### `glob`

`glob` finds sandbox files by glob pattern. Add it:

```rust title="agent/tools/glob.rs"
adam::export!(adam::tools::glob());
```

(Compiled version: `docs/snippets/src/concepts/built_in_tools.rs`, module `add_glob`.)

Customize it by starting from the framework definition:

```rust title="agent/tools/glob.rs"
adam::export!(adam::ToolDefinition {
    description: "Find project files by glob pattern.".to_string(),
    ..adam::tools::glob()
});
```

Remove the file to remove the tool. `adam::disable_tool!()` is unnecessary because `glob` is not added by default.

### `grep`

`grep` searches sandbox file contents with a regular expression. Add it:

```rust title="agent/tools/grep.rs"
adam::export!(adam::tools::grep());
```

Customize it by starting from the framework definition:

```rust title="agent/tools/grep.rs"
adam::export!(adam::ToolDefinition {
    description: "Search project files with a regular expression.".to_string(),
    ..adam::tools::grep()
});
```

Remove the file to remove the tool. `adam::disable_tool!()` is unnecessary because `grep` is not added by default.

`limit` bounds result lines across all searched files, including context lines.
Search output also has a 50 KiB producer budget. Traversal diagnostics retain at
most 8 KiB separately, so an unreadable entry does not discard useful matches
from readable files. Invalid patterns and searches that produce only diagnostics
still fail. Narrow the path or pattern when the result reports truncation.

### `sleep`

`sleep` pauses and durably resumes the current turn. The model calls it with `{ seconds }`; the wait does not hold an application runtime open. Concurrent calls run in parallel, and the turn resumes after the longest wait. Add it:

```rust title="agent/tools/sleep.rs"
adam::export!(adam::tools::sleep());
```

Customize it by starting from the framework definition:

```rust title="agent/tools/sleep.rs"
adam::export!(adam::ToolDefinition {
    description: "Pause before checking an external operation again.".to_string(),
    ..adam::tools::sleep()
});
```

Remove the file to remove the tool. `adam::disable_tool!()` is unnecessary because `sleep` is not added by default.

## What to read next

- [Tools](../tools): define your own tools with `#[adam::tool]`, gate them on approval, and shape their output with `to_model_output`
- [Dynamic capabilities](../guides/dynamic-capabilities.md): generate the tool set per session with `adam::dynamic!(tools |ctx| async move { .. })`
- [Sandbox](../sandbox.md): configure the sandbox used by shell and file tools
- [Subagents](../subagents): declare specialists that the model can call as background tasks
