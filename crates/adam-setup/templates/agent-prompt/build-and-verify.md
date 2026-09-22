## Build it out, then verify

Work from the project directory. The full docs are bundled with the `adam`
crate and match its version exactly; read `README.md` first, then the guide
for what you're adding, such as `connections`, `channels/slack`, or the
integration guide for the credential flow.

Before implementing an integration yourself, use `adam registry search
<query>` or `adam registry list` to discover available integrations. Inspect
one with `adam registry show <item>`, then install it with `adam integration
add <item>`.

- Put the purpose in `agent/instructions.md` (the always-on system prompt),
  replacing the scaffold's placeholder with what the user said the agent
  should do.
- Add a first typed tool under `agent/tools/<name>.rs` with `#[adam::tool]`
  and a `schemars`-derived input type.

`{{devCommand}}` starts adam's development server and opens the agent's
terminal REPL. It does not start or control this coding-agent session, so
don't use the bare command as a background verification process. Start adam
without the terminal UI in a controllable background process instead:

    {{devCommand}} --no-ui

Wait for the server URL, then exercise the HTTP API: create a session with
`POST /eve/v1/session`, attach to `GET /eve/v1/session/:id/stream`, and send a
follow-up to `POST /eve/v1/session/:id`. Stop the dev process after
verification.

When the user is ready to use their agent's REPL, give them the interactive
command to run from the project directory:

    {{devCommand}}

Verify the project builds (`adam build`), adapt the model and provider to the
user's data and use case, and don't commit unless the user asks.
