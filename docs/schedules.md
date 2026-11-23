---
title: "Schedules"
description: "Run an agent on a cron cadence, either a fire-and-forget prompt or a handler that hands work off to a channel."
---

A schedule starts the agent on its own clock instead of waiting for an inbound message. Use one for daily digests, data syncs, cleanup sweeps, heartbeats, or anything that should fire on a cadence. Root-authored schedules are single files under `agent/schedules/`, and mounted extensions can contribute them from `extension/schedules/`. Declared subagents cannot have a `schedules/` directory.

The name comes from the path under `schedules/` (`agent/schedules/billing/sweep.rs` → `"billing/sweep"`), and nested directories are fine. An extension mount prefixes that name (`extension/schedules/sweep.rs` mounted as `crm` → `"crm__sweep"`) without changing its cron expression.

## The `schedule!` macro

Every schedule provides a `cron` and exactly one of `markdown` or `run`:

```rust
adam::ScheduleDefinition {
    cron: String,
    body: adam::ScheduleBody, // Markdown(String) or Run(ScheduleRunFn)
}
```

The macro is what enforces the one-of rule at compile time: passing both `markdown` and `run`, or neither, is a compile error (`"a schedule has exactly one body: \`markdown\` or \`run\`"` / `"a schedule needs a body: \`markdown\` or \`run\`"`).

`cron` is a standard 5-field string (`minute hour day-of-month month day-of-week`) with minute granularity, evaluated in UTC. `adam dev` never fires schedules on their cron cadence. `adam start` does run production scheduled tasks. To trigger one while iterating in dev, use the dispatch route below.

## Markdown form (fire-and-forget)

This is the minimal schedule. adam runs the agent on the prompt and throws away the output, though the agent can still call tools, write to backends, and log along the way. We call this task mode. A task-mode session runs to completion or fails, and cannot park to wait for a person or an OAuth sign-in.

```rust title="agent/schedules/heartbeat.rs"
adam::schedule! {
    cron: "*/5 * * * *",
    markdown: "Pull open Linear issues and POST a summary to the metrics endpoint.",
}
```

You can write the same thing as a plain `.md` file: its frontmatter takes `cron` and nothing else, and the body is the prompt. Mirrors [`examples/weather-agent/agent/schedules/weekly.md`](https://github.com/gethamster/adam/blob/main/examples/weather-agent/agent/schedules/weekly.md):

```md title="agent/schedules/cleanup.md"
---
cron: "0 0 * * 0"
---

Sweep stale workflow state.
```

## Handler form (`run`)

Use a handler when the schedule needs to deliver to a channel, branch on conditions, or compute its arguments at fire time. The handler is in full control. It has no channel of its own, so it selects a channel target with `to(...)` and sends through the returned target.

`run` takes a closure of `Box<dyn ScheduleHandlerArgs> -> impl Future<Output = Result<(), E>>`. `ScheduleHandlerArgs` is a trait exposing `to(channel, target_json) -> Box<dyn ProactiveTarget>`, `wait_until(future)`, and `app_auth() -> SessionAuthContext` — eve's `to`/`waitUntil`/`appAuth` fields, as methods instead of struct fields:

```rust title="agent/schedules/critical_alerts.rs"
adam::schedule! {
    cron: "* * * * *",
    run: |args: ::std::boxed::Box<dyn ::adam::ScheduleHandlerArgs>| async move {
        // A real handler selects a channel target and sends through it, e.g.:
        //   let target = args.to(&slack_channel, serde_json::json!({ "channelId": "C0123ABC" }));
        //   let auth = args.app_auth();
        //   args.wait_until(Box::pin(async move {
        //       let _ = target.send("Check for new critical alerts.".into(), Default::default()).await;
        //   }));
        Ok::<(), anyhow::Error>(())
    },
}
```

The agent does not have to deliver a message on every run. When a prompt makes delivery conditional, as in the alert check above, adam tells the agent how to finish successfully without sending anything to the channel. Frequent polling schedules do not need a separate filter or delivery setting.

- `args.to(channel, target).send(message, options)`: starts a session on another channel. It has the same contract as a route handler's proactive-send handle.
- `args.wait_until(future)`: extends the cron task's lifetime so the parked session and any in-flight work settle before the task ends. Wrap the `send` call in it.
- `args.app_auth()`: the app principal. Pass it as the `auth` option to `send(..)` for work the agent does on its own behalf.

`ProactiveSendOptions.history` supplies prior plain user/assistant conversation. It reaches
the receiving session before the send's context and message, with the same validation as
native channel sends. Imported history does not change schedule provenance or caller identity.

The `auth` option controls which principal the session runs as. A handler may instead supply a user principal when scheduled work needs that user's grants; a session created by that dispatch still retains schedule provenance and conditional delivery behavior.

A handler-form session runs on the same durable runtime engine as any other session, so it can park (durably suspend), for instance when the channel handoff is waiting for a Slack reply. The default unattended markdown schedule has no human-input capability.

## Session continuity

Markdown schedules start a new session on every fire. Handler schedules do too, unless they send to an existing conversation, such as a Slack thread. Store data that must survive across fires outside session state.

## Trigger a schedule while iterating

The dev server mounts a one-shot dispatch route that fires a schedule by name, out of band, exactly once. Since `adam dev` never runs schedules on their cron cadence, this is how you trigger one without waiting for the next production tick.

```bash
curl -X POST http://localhost:2000/eve/v1/dev/schedules/heartbeat
# -> { "scheduleId": "heartbeat", "sessionIds": ["..."] }
```

`:scheduleId` is the path-derived schedule name (`agent/schedules/heartbeat.rs` → `heartbeat`; URL-encode the `/` in nested names). It runs the exact dispatch path the production cron handler uses and returns the started session ids as JSON, so you can subscribe to each one's [stream](./concepts/sessions-runs-and-streaming.md) at `GET /eve/v1/session/:sessionId/stream`. An unknown id comes back `404` with `availableScheduleIds`, listing the schedules the app actually defines.

The route is dev-only. Production builds never mount it, and it needs no auth since the dev server is local-only.

## Running schedules in production

adam has no hosted platform equivalent of Vercel Cron — `adam deploy` targets Docker and systemd (see [Deployment](./guides/deployment/overview.md)), and there is no build step that turns `schedule!` definitions into a hosting platform's own cron registrations. Self-hosting is the only path today: build a release binary (`adam build --release`) and run it (`./target/release/<bin> serve`); the running process is responsible for firing its own schedules on their cron cadence for as long as it stays up. If you stop and restart the process, or run it behind a process manager that restarts it frequently, confirm your durable backend picks scheduled runs back up rather than silently dropping missed fires — read the durable-runtime (`adam-workflow`) documentation for your chosen backend (`sqlite`, `postgres`) before depending on this in production.

The gotcha eve calls out for custom hosting — a process manager or container platform that only serves HTTP and never starts the scheduled-task runner — applies identically here, just earlier in adam's lifecycle: there is no separate "task runner" process to forget to start, but there is exactly one process (the built agent binary in `serve` mode) that must keep running for schedules to fire at all.

### Run schedules on one replica

Each production replica normally fires every authored schedule. Start the other replicas with
`adam start --no-schedules`, pass `--no-schedules` directly to the built binary's `serve`
command, or set `ADAM_SCHEDULES_DISABLED=1` in their runtime environment. The switch also
suppresses the authenticated cron trigger route before it resolves or executes schedule handlers.
It does not change the compiled application or coordinate replicas automatically.

Only `1` and case-insensitive `true` disable schedules; every other value leaves them enabled.
The CLI preserves an inherited environment value when the flag is omitted. Development schedule
dispatch is unchanged. Leave one production replica's schedules enabled when in-process ticking
is responsible for daily work.

## What to read next

- [Channels](./channels/overview.md): deliver schedule output to users.
- [Sessions, runs & streaming](./concepts/sessions-runs-and-streaming.md): inspect a schedule run.
- [Dynamic scheduling](./patterns/dynamic-scheduling.md): manage schedule rows in your own store behind one dispatcher schedule.
