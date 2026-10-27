# Local filesystem knowledge workload

Build from the Adam repository root:

```sh
docker build -f examples/local-knowledge-agent/openshell/Dockerfile \
  -t supabuild/local-knowledge-agent:qualified .
docker image inspect --format '{{.Id}}' supabuild/local-knowledge-agent:qualified
```

Use the returned immutable image ID with OpenShell, never the mutable tag in an
acceptance receipt. The image pins Rust 1.99.0, the builder and Ubuntu base digests,
and includes `/usr/local/share/adam-source.sha256`. Its compiled `.adam` directory
belongs to workload UID 1000, so Adam can create its persistent session and vault
stores. Private stores remain inside the OpenShell workspace, outside source.

The tool edits only `knowledge/decision.md` through `adam-openshell-file`, then
calls System's actual `system_workflow` MCP tool. The helper traverses directory
descriptors without following symlinks, bounds input and output to 8 MiB, and
atomically replaces file contents. The authored tool further limits document
content to 128 KiB. Include this helper in any image selected by the OpenShell
backend; generic Ubuntu images are no longer sufficient for its file API.

The operator supplies `/sandbox/connection.json` containing only `endpoint`, a
project-scoped `token`, and a stable `document_id`. The endpoint is fixed to
`https://host.docker.internal:18784`; upload its public test CA as
`/sandbox/system-ca.pem`. Never upload TLS private keys, storage credentials,
cloud credentials, runtime sockets, or host home directories. Attach the existing
`anthropic` provider through OpenShell; do not place its real key in the workload.

`policy.yaml` permits only the Adam executable to reach that System endpoint.
Its `tls: skip` setting tunnels this one connection without OpenShell TLS
inspection; reqwest still verifies the certificate and hostname against the
uploaded CA. It does **not** disable client TLS verification. Managed Anthropic
traffic uses the provider's separately composed policy. Review the effective
policy with `openshell policy get NAME --full -o json`.

System's `apps/studio/server/examples/qualify_local_knowledge.py` owns the complete
acceptance adapter. It runs Adam `serve --dev` on sandbox loopback port 18785 and
uses OpenShell's loopback forwarding for the local test controller. Development
mode is explicit controller authentication for this isolated proof; every System
knowledge operation still uses the real scoped grant and live authorization.
The adapter stops/starts the same sandbox, submits a follow-up to the original
Adam session ID, verifies recalled conversation context, and compares exact
published bytes. `adam-invoke` alone is not a session recovery proof.

The reusable backend creates deny-all tool workspaces. It verifies deny-all
against the effective policy, including provider-composed grants. The separate
model-host workload above deliberately has operator-authorized model/MCP egress;
it must never be represented as a deny-all workspace.
