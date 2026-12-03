---
title: "Run Analysis"
description: "Part 4 of the Build an Agent tutorial. Seed the sample database schema into the sandbox workspace, then compute and chart beyond SQL."
---

SQL tells the analytics assistant the numbers, but a cohort curve, a forecast, or a chart needs
real computation. That's what the sandbox is for. It's an isolated bash environment with a
`/workspace` filesystem, and every agent gets exactly one — see [Sandbox](../sandbox.md).

This takes two pieces. First seed reference files the model can read, then compute against them.

## Seed the schema into the workspace

Mount the sample database schema into the sandbox so the model isn't guessing at table shapes.
Seeding uses the folder sandbox layout, where anything under `agent/sandbox/workspace/` lands in
the live `/workspace` cwd at session bootstrap:

```text
agent/sandbox/
  workspace/
    schema.sql        ← lands at /workspace/schema.sql
    notes/grain.md    ← lands at /workspace/notes/grain.md
```

```sql
-- agent/sandbox/workspace/schema.sql
-- Reference only: table shapes the analyst can read before writing queries.
CREATE TABLE orders     (id INTEGER, customer_id INTEGER, amount_cents INTEGER, created_at TEXT);
CREATE TABLE customers  (id INTEGER, name TEXT, plan TEXT);
```

Top-level workspace entries get advertised to the model automatically, so it knows `schema.sql` is
there to read. A `workspace/` folder seeds your files without requiring a sandbox definition. Add
one next to install the chart dependencies.

## Install the chart dependencies

Python needs a sandbox that runs real binaries. For local development, start a Docker-compatible
daemon and run `docker info` to verify it is reachable before restarting your server. adam's
sandbox chain also includes a microvm backend on compatible hosts (in progress — see
[Sandbox](../sandbox.md)); the pure-Rust `shell` fallback cannot run Python or install packages.
Installing Python on your laptop does not add it to the sandbox. You can continue to the next
chapter if you do not want to set up a local container or VM yet.

Add a sandbox definition alongside `workspace/` to install matplotlib in a virtual environment. It
uses the same environment for installation and chart execution, without changing the system
Python:

```rust title="agent/sandbox/sandbox.rs"
use std::sync::Arc;
use adam_sandbox::definition::SandboxDefinition;
use adam::SandboxRunOptions;

adam::sandbox!(SandboxDefinition {
    bootstrap: Some(Arc::new(|use_sandbox| {
        Box::pin(async move {
            let sandbox = use_sandbox().await?;
            let commands = [
                "sudo apt-get update && sudo apt-get install -y python3 python3-venv",
                "python3 -m venv /workspace/.venv",
                "/workspace/.venv/bin/python -m pip install matplotlib==3.10.8",
                "/workspace/.venv/bin/python -c \"import matplotlib.pyplot; print('Chart dependencies ready')\"",
            ];
            for command in commands {
                let result = sandbox.run(SandboxRunOptions::shell(command)).await?;
                if result.exit_code != 0 {
                    anyhow::bail!("Chart setup failed (exit {}): {}", result.exit_code,
                        if !result.stderr.is_empty() { &result.stderr } else { &result.stdout });
                }
            }
            Ok(())
        })
    })),
    revalidation_key: None,
});
```

(Illustrative — the `bootstrap` closure's exact `use_sandbox` parameter type and
`SandboxCommandResult`'s field names are drawn from `crates/adam-definitions/src/sandbox.rs`'s
`SandboxBootstrapFn`/`SandboxDefinition`, which are real, but this snippet is not run through
`cargo test -p docs-snippets`; confirm the exact closure signature there before relying on this
verbatim.)

Bootstrap runs when adam builds the sandbox template, and sessions inherit the installed
environment. The first build needs network access to Ubuntu package repositories and PyPI. Keep
the default network policy while following this example; a custom deny-all or allow-list policy
must permit these downloads during bootstrap.

Restart the server after adding the definition. Before asking for a chart, verify with a message
that runs a shell command in the sandbox (the built-in `bash` tool proxies into it — see
[Built-in tools](../concepts/built-in-tools.md)):

```text
Run /workspace/.venv/bin/python -c "import matplotlib; print(matplotlib.__version__)" in the sandbox.
```

The command should print `3.10.8`. If setup fails, check the server's sandbox logs for the failing
command. Resolve the package download or backend error before continuing.

## Compute and chart in the sandbox

The built-in `bash`, `read_file`, and `write_file` tools already target the sandbox. When you
write your own analysis steps, grab a live handle with `ctx.get_sandbox()`:

```rust title="agent/tools/chart_series.rs"
use adam::prelude::*;
use adam::SandboxRunOptions;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Point {
    pub date: String,
    pub value: f64,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub title: String,
    pub points: Vec<Point>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub chart: String,
    pub png_base64: String,
}

/// Plot a time series to a PNG in the workspace. Pass {date, value} points; returns the chart
/// path and PNG data for the client to save.
#[adam::tool(to_model_output = "chart_series_summary")]
pub async fn chart_series(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let sandbox = ctx.get_sandbox().await?;
    let directory = format!("analysis/{}", uuid::Uuid::new_v4());
    sandbox.write_text_file(&format!("{directory}/series.json"),
        &adam::serde_json::to_string(&input)?).await?;
    let script = "import json, matplotlib\n\
        matplotlib.use('Agg')\n\
        import matplotlib.pyplot as plt\n\
        d = json.load(open('series.json'))\n\
        plt.figure(figsize=(8, 4), dpi=100)\n\
        plt.plot([p['date'] for p in d['points']], [p['value'] for p in d['points']])\n\
        plt.title(d['title']); plt.savefig('chart.png')";
    sandbox.write_text_file(&format!("{directory}/plot.py"), script).await?;

    let root = sandbox.resolve_path(&directory);
    let result = sandbox.run(SandboxRunOptions::shell(
        &format!("cd {root:?} && /workspace/.venv/bin/python plot.py"),
    )).await?;
    if result.exit_code != 0 {
        anyhow::bail!("Chart generation failed (exit {}): {}", result.exit_code, result.stderr);
    }
    let chart = format!("{root}/chart.png");
    let png = sandbox.read_binary_file(&chart).await?
        .ok_or_else(|| anyhow::anyhow!("The chart command did not produce a PNG."))?;
    if png.is_empty() {
        anyhow::bail!("The chart command did not produce a PNG.");
    }
    if png.len() > 1024 * 1024 {
        anyhow::bail!("The chart exceeds the 1 MiB download limit. Plot fewer points.");
    }
    Ok(Output { chart, png_base64: base64_encode(&png) })
}

fn chart_series_summary(output: &Output) -> adam::ToolModelOutput {
    adam::ToolModelOutput::text(format!(
        "Created {}. The PNG is available in the tool result for the client to save.",
        output.chart
    ))
}
```

(Illustrative — the exact method names on the sandbox handle (`write_text_file`, `read_binary_file`,
`resolve_path`) and `SandboxRunOptions::shell`/`SandboxCommandResult`'s field names should be
confirmed against `crates/adam-definitions/src/sandbox.rs`/`RuntimeSandboxSession` before relying on
this verbatim; `SandboxRunOptions::shell` itself is verified — see [Session context](../guides/session-context.md#ctxget_sandbox).
Also needs a `uuid` crate dependency and a base64-encoding helper, neither shown here.)

The tool uses the Python environment installed in bootstrap. `matplotlib.use('Agg')` selects a
renderer that writes PNGs without a desktop display.

`sandbox.run()` returns an exit code even when the command fails. Check it before returning a
chart path. Returning an error gives the model the failed command's output, including a missing
Python executable or matplotlib import, so it can report the failure instead of claiming a chart
exists.

Ask for a chart using the sample data from Step 3:

```text
Plot daily order revenue in dollars for May 2026.
```

The model queries `run_sql` for daily totals, divides `amount_cents` by 100, and passes date/value
points to `chart_series`. The sample data has four dates with revenue of $42, $15, $99, and $8.
The chart uses the same data you queried in Step 3.

## Save the chart to your computer

A sandbox path is not a download URL or a file on your laptop. `read_binary_file` copies the
generated PNG out of the sandbox into the tool result, where your client can use it.
`to_model_output` sends the model only a short description, so the image's base64 data does not
fill its context.

Use [the Client SDK](../guides/client/overview.md) to fetch a chart and save it locally — the
Rust equivalent of eve's Node script, using `client.sessions.create`, `response.result()`, and
scanning `action.result` events for the `chart_series` tool's output (see
[Messages](../guides/client/messages.md#answer-a-pending-input-request) for reading events off a
result, and [Output schema](../guides/client/output-schema.md) for typed results generally).

This step does not require approvals. If you return after adding the approval gate in
[Guard the spend](./guard-the-spend.md), your client script should report any pending request with
its session ID before collecting that session's chart result.

The same client can save a chart from a hosted agent: point it at the deployment URL and configure
[client authentication](../guides/client/overview.md#auth-and-headers) for that deployment.

This example caps charts at 1 MiB because tool outputs are persisted with session events. For
larger files, copy the bytes to your application's file storage and return an authorized download
URL instead. Sandbox files themselves are not permanent artifact storage.

## Secrets stay out of the sandbox

The sandbox has no access to your app's secrets. The `run_sql` tool and sample database run in
your app. You pass only the query results to the chart tool; the sandbox does not need database
credentials.

Lifecycle, backends, and network policy are in [Sandbox](../sandbox.md).

→ Next: [Remember definitions](./remember-definitions.md)

Learn more: [Sandbox](../sandbox.md)
