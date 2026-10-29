# System agent plugin

This package connects an existing agent to an organization's System instance. It
uses the portable Agent Plugins manifest, the `system-delivery` connection skill,
and the shared System engineering skills.
The checked-in `mcp.json` deliberately points at a non-routable example domain.
Generate an instance-specific copy before installation:

```sh
python3 examples/branch-agent/plugin/package.py \
  --instance https://your-system.example \
  --system-source /path/to/system \
  --output /tmp/system-agent-plugin
```

For Claude Code, export its native adapter separately:

```sh
python3 examples/branch-agent/plugin/package.py \
  --system-source /path/to/system \
  --format claude-code --output /tmp/system-claude-code-plugin
```

The adapter writes `.claude-plugin/plugin.json` and copies the skills and their
references. It contains no MCP configuration, instance URL, or credentials.
Configure the private HTTP MCP connection separately in Claude Code's supported
private configuration, with transport `type: "http"` and `alwaysLoad: true` where
required by the installed host. Store a manually supplied project credential in
private operator configuration; never put it in the exported adapter.

Install the appropriate directory with the host's supported local/team plugin mechanism.
The generated package contains no credentials. Do not commit a personal token,
put one in the manifest, or send one in chat. Published directory submission and
host review are separate from generating this package.

## Shared engineering guidance

System owns the operating principles and general skills in
`apps/agent/agent/operating-principles.md` and `apps/agent/agent/skills/`.
`system-guidance.json` pins the exact System commit this plugin exports. Supply
an existing local checkout with that commit available; packaging performs no
network access. It reads committed Git objects, so local edits and the checkout's
current branch cannot silently change the packaged guidance. Use
`--system-revision <full-commit-sha>` only when intentionally qualifying another
revision, and update the pin in the same reviewed release.

Both package formats embed the same operating principles in `system-delivery`
and copy the general skill Markdown and resources unchanged. Organization-specific
guidance and Adam's upstream-maintenance routine are excluded. Native tool
instructions stay in System; the plugin keeps its external workflow protocol.
The output's `system-guidance.json` records the selected repository, full commit,
and each shared file's SHA-256 for comparison with the native source.

The general skills are available on demand. Load the relevant skill for the work;
do not turn discovery, architecture, planning, review, and release into mandatory
stages for every request. `system-delivery` still owns the connection-specific
operations and actual decision requirements below.

## Authorize the connection

System exposes `/eve/v1/mcp` through its authenticated Adam host. It uses the
organization's Foundry member identity, not a new identity derived from the AI provider.
Choose a project in System and authorize the client. A credential grants access
only to that project and is rechecked on every MCP request. Revoking it prevents
future requests; it does not cancel accepted work.

OAuth-capable clients discover the Foundry authorization server from the MCP
401 challenge. Operators must register the exact client ID and redirect URI with
the instance before use; arbitrary dynamic client registration is not supported.
The installed host must be tested with that registration before it is advertised
as supported. System login and internal model-provider billing credentials are
separate from this authorization.

For a client that explicitly supports a manually configured Bearer header, use
its private credential store with the project token shown once by System. The
wire header is `Authorization: Bearer <project token>`. Do not add it to a shared
MCP config file. A generic MCP connection needs:

```json
{
  "mcpServers": {
    "system": {
      "type": "streamable-http",
      "url": "https://your-system.example/eve/v1/mcp"
    }
  }
}
```

The configuration shape above is the portable plugin format. Client-specific
configuration may use a different transport label or storage mechanism.

## Client setup and qualification

| Client | Setup route | Required verification |
| --- | --- | --- |
| Claude | Add a custom remote connector pointing to the instance MCP URL; complete its OAuth authorization. Claude Code may use its remote MCP configuration. | Exact OAuth client registration, connect/reconnect, complete lifecycle, scoped denial, revocation |
| ChatGPT / Codex | Install the generated portable plugin where local/team plugins are supported, or register the remote MCP integration through the host's supported distribution route. | Import, OAuth registration, skill discovery, complete lifecycle, scoped denial, revocation |
| Grok at grok.com | Use its documented custom MCP connector route when available to the account. | Current account support, OAuth registration, complete lifecycle, scoped denial, revocation |
| Grok Bot desktop | Its plugin marketplace is a separate host surface from grok.com. | Compatible package import and connector authorization must be demonstrated; grok.com support is not evidence for this host |
| Other MCP clients | Configure Streamable HTTP with OAuth or supported private Bearer storage. | Authentication and all four lifecycle tools |

These are qualification requirements, not claims that every installed client has
passed them. Server and package tests do not prove native client interoperability.
The native System agent owns the application runtime. The MCP App view includes status,
input requests, results, artifact/preview links, and approve/request-changes
controls tied to the exact assigned artifact and version. The server checks the
user's permissions and assignment when those controls submit a decision.
`branch-agent` provides a bounded compatibility fixture; installing its plugin
does not promote it into the native runtime. Other hosts use conversational
results and authenticated links. Cross-host rendering parity is not claimed.
Preview links require normal System authorization.

Installed Claude Code 2.1.263 loaded the generated adapter through `--plugin-dir`,
invoked `system:system-delivery`, read its protocol reference, and read the shared
document through `system_workflow`. Earlier canaries used an ephemeral native
manifest wrapper around the portable assets: two separate fixture members edited
that document, observed each other's revisions, and verified an identical-operation
retry returned the saved revision. These tests used a separately configured private
HTTP MCP connection with manual credentials. Direct import of the portable manifest
remains unqualified, as do OAuth, other clients, a native embedded App view, and a
build/release workflow. Package tests verify the exported directory; each installed
host still needs its own lifecycle and permission qualification.

## Delivery contract

The durable MCP tools are `agent_start`, `agent_get`, `agent_update`, and
`agent_cancel`; `system_workflow` exposes direct workspace operations. The direct `system_workflow` tool calls Foundry’s workspace APIs without an inner model. The server agent can also delegate durable work.
A unique `idempotencyKey` plus unchanged start arguments recovers the same task
after a lost response. Save the `invocationId` and obey `pollAfterMs`. Use the
skill for input requests, errors, and evidence-based delivery reporting.

The directly exposed `system_workflow` tool supplies project threads, documents,
checkpoints, conversations, and revision-bound command requests through Foundry.
Use `operation` and `arguments` from the tool schema. Mutations carry a stable
`operationId`; document edits include the last-read `expectedSequence`. Responses
include `httpStatus` and the unchanged owner payload as `data`. Non-2xx responses
are rejected or uncertain, never success. Foundry rechecks membership, grant
revocation and resource policy on every operation. Approval and promotion require the user's
explicit decision on the exact preview and commit, plus server-side permissions.
Qualify this complete workflow in each installed host before advertising support.
Do not expose downstream private services or change production-readiness gates
to make a client demo pass.

## Operator configuration

Set `ADAM_FOUNDRY_TOOLS_URL` to the private Foundry origin and
`ADAM_FOUNDRY_SERVICE_SECRET` to the service credential matching Foundry's
`FOUNDRY_ADAM_SERVICE_SECRET`. Set `ADAM_EXTERNAL_MCP_RESOURCE` to the full public
Adam MCP URL and `ADAM_FOUNDRY_PUBLIC_ORIGIN` to the browser-facing Foundry origin.
The protected resource advertises Foundry and scope `system:access`; the agent
never authenticates against a provider account or stores an external access token.
These environment values are deployment inputs, not values to put in this package.
Local cleartext transport is limited to loopback; `host.docker.internal` additionally
requires `ADAM_LOCAL_MODE=loopback-compose`. Private Kubernetes service transport
retains the authenticated service boundary. Public resources use HTTPS.

## Validation and format references

```sh
python3 -m unittest discover -s examples/branch-agent/plugin -p 'test_*.py'
CARGO_BUILD_JOBS=4 cargo test -p branch-agent --test agent_mcp
```

The manifest follows [OpenAI's portable plugin packaging documentation](https://developers.openai.com/plugins/build/plugins)
and the [Agent Plugins 1.0 schema](https://agent-plugins.org/schemas/1.0.0/plugin.schema.json).
Authentication follows the [MCP integration documentation](https://developers.openai.com/plugins/build/auth).
Current client entry points are documented by [Claude](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp)
and [Grok](https://docs.x.ai/grok/connectors). Check the current installed host
instead of inferring support from a provider's API or another app by that provider.
