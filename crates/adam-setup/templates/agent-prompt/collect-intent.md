## Collect intent

If the user's intent is not already clear, ask the questions one at a time, use
the coding harness's prompt tools when available, and do not guess.

1. What should the agent do? This becomes its always-on purpose.
2. Where should it be reachable? Every agent ships the built-in HTTP channel.
   Add others after scaffolding with `adam integration add channel/slack` (and
   similar for other platforms). Credentials run through adam's own
   credential store, so there is no bot token or signing secret to manage by
   hand.
3. Which external systems does it need programmatic read/write access to, such
   as Slack, Salesforce, Linear, GitHub, or your own API? Each becomes a
   connection under `agent/connections/`, added with `adam integration add
   connection/<kind>`, which handles consent, encrypted credential storage,
   and refresh.
4. Does the user want a specific model or reasoning effort? If so, pass its
   `provider/model-id` to `adam init --model` and its reasoning effort to
   `--reasoning`; otherwise, use adam's defaults.
