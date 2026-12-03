---
title: "Skills"
description: "Author load-on-demand procedures the model pulls into context with load_skill."
---

A skill is a model-loadable procedure that follows the `SKILL.md` convention. It is a markdown document, optionally a packaged directory with supporting files, that the model pulls into context on demand rather than carrying on every turn. adam advertises each skill's description, and the model loads the full body only when a turn calls for it. This is progressive disclosure, the same model the broader Agent Skills standard uses, so a skill authored against that standard ports over as-is.

## How loading works

adam scans the files under `agent/skills/` and exposes each one's description to the model alongside a framework-owned `load_skill` tool. When a request matches a skill's description (or you name the skill outright), the model calls `load_skill`, and adam appends that skill's markdown to the active turn's context.

Static skills do not require a sandbox: `load_skill` returns their instructions directly from the compiled agent. Dynamic skills and access to supporting package files require a sandbox. Builds may also prewarm sandbox templates that contain static package files. Supporting files are available under `$HOME/.agents/skills/<skill>/`, with `/workspace/skills/<skill>/` as the fallback when `$HOME` is unavailable. Sibling references inside `SKILL.md`, such as `references/checklist.md`, are relative to the directory containing that specific `SKILL.md`.

The description is a routing hint, not a label. Write it as the task that should trigger activation:

```md
Use when the user needs a release checklist or changelog workflow.
```

Loading a skill adds instructions, never a new execution surface. Tools stay visible whether a skill is loaded or not. If you need typed runtime behavior, reach for a [tool](./tools/overview.md) instead.

## Markdown vs the `skill!` macro

The smallest skill is a flat markdown file. The content is the procedure, and the name comes from the path — this is what [`examples/weather-agent/agent/skills/forecasting/SKILL.md`](https://github.com/gethamster/adam/blob/main/examples/weather-agent/agent/skills/forecasting/SKILL.md) uses:

```md title="agent/skills/forecasting/SKILL.md"
---
description: How to produce a three-day forecast summary.
---

# Forecasting

Summarize highs, lows and precipitation chance per day.
```

A flat markdown skill can skip the `description` frontmatter. When it does, adam advertises the first non-empty, non-code-fence line of the body with any leading `#`, `>`, `*`, or `-` marker stripped. If the body has no such line, adam falls back to the literal `Instructions for the <name> skill.`, which is a weak routing hint, so add a `description` when you want the model to route on intent.

A packaged skill is a directory with a `SKILL.md` plus sibling files like `references/`, `assets/`, and `scripts/`. The packaged `SKILL.md` must carry `description` frontmatter; it has no filename slug to fall back on.

```md title="agent/skills/research/SKILL.md"
---
description: Research unfamiliar topics before answering with confidence.
---

When the task is novel or ambiguous, gather evidence first, then answer with the
key facts and the remaining uncertainty.
```

adam reads `description`, optional `license`, and string `metadata`; other `SKILL.md` frontmatter is accepted as a no-op.

When markdown can't express what you need (typed values, generated content, or inline sibling files), author the skill in Rust with the `skill!` macro:

```rust title="agent/skills/research.rs"
adam::skill! {
    description: "Research unfamiliar topics before answering with confidence.",
    markdown: "When the task is novel or ambiguous, gather evidence first, then answer with the key facts and the remaining uncertainty.",
    files: ::std::collections::BTreeMap::from([(
        "references/checklist.md".to_string(),
        ::adam::SkillFileContent::Text("# Checklist\n\n- Find primary sources.\n".to_string()),
    )]),
}
```

adam generates `SKILL.md` from `markdown`, and each `files` entry becomes a package-relative sibling (`SkillFileContent::Text` for UTF-8 content, `SkillFileContent::Bytes` for raw bytes such as an image). Start with plain markdown and move to `skill!` only when you hit its limits.

A static `skill!` module is evaluated during compilation and its resolved definition is stored in the manifest; a dynamic skill module is also retained as a runtime entry.

## Find and install community skills

Search [skills.sh](https://skills.sh) with `adam registry search <query>` (it is available as the `@skills` source without configuration) and install a result with `adam add`, or copy its `SKILL.md` (and sibling files, if packaged) into `agent/skills/` by hand. See [Add Integrations](./install-integrations.md). Review the source first: skills.sh skills are community-authored project files, and the same review discipline applies whether the copy is automated or manual.

## Skills are scoped per agent

Skills are scoped to the agent that declares them. A [subagent](./subagents/index.md)'s `skills/` are invisible to the root agent, and the reverse holds too. To share one skill definition across agents, package it in a [workspace extension](./extensions.md#use-an-extension-in-a-workspace) and mount that extension in each agent. Put shared executable helpers in ordinary Rust modules alongside your agent.

## Read skill files at runtime

Loading a skill adds its `SKILL.md` to context. To reach a packaged skill's sibling files (references, assets, scripts) from inside a tool or hook, use `ctx.get_skill(id)`:

```rust
let research = ctx.get_skill("research")?;
let checklist = research.file("references/checklist.md").text().await?;
```

The handle exposes the skill's `name()` and `file(relative_path)`; file content is read lazily from the active sandbox, relative to that skill package directory.

## Dynamic skills

To serve a different skill per principal, tenant, or channel (the caller's own team playbook, say), use `adam::dynamic!(skills |ctx| async move { .. })` keyed on the session's auth. See [Dynamic capabilities](./guides/dynamic-capabilities.md).

## What to read next

- [Connections](./connections/overview.md): add tools from external MCP and OpenAPI servers
- [Dynamic capabilities](./guides/dynamic-capabilities.md): resolve skills per caller with `dynamic!`
- [Context control](./concepts/context-control.md): how skills fit the full context model
