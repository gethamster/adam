# Test parity summary

Generated from the per-file map in [TEST-PARITY.md](TEST-PARITY.md) by `cargo xtask parity-summary`.
Do not edit or commit this file from a PR: the `parity-summary` workflow regenerates it after every push to `main`.

| Area | eve test files | ported | partial | missing | adapted | eve cases | cases matched |
|---|---:|---:|---:|---:|---:|---:|---:|
| eve-buzz-acp-adapter | 10 | 8 | 1 | 1 | 0 | 39 | 34 |
| eve-catalog | 1 | 1 | 0 | 0 | 0 | 27 | 27 |
| eve/acp | 3 | 1 | 2 | 0 | 0 | 20 | 6 |
| eve/ai | 2 | 0 | 0 | 2 | 0 | 7 | 0 |
| eve/approval | 1 | 1 | 0 | 0 | 0 | 3 | 3 |
| eve/channel | 14 | 9 | 4 | 1 | 0 | 112 | 97 |
| eve/cli | 101 | 38 | 26 | 35 | 2 | 1339 | 1006 |
| eve/client | 18 | 18 | 0 | 0 | 0 | 200 | 196 |
| eve/compiler | 16 | 11 | 0 | 4 | 1 | 117 | 98 |
| eve/connections | 1 | 1 | 0 | 0 | 0 | 13 | 10 |
| eve/context | 19 | 7 | 9 | 3 | 0 | 193 | 162 |
| eve/discover | 10 | 10 | 0 | 0 | 0 | 102 | 98 |
| eve/evals | 30 | 27 | 3 | 0 | 0 | 224 | 214 |
| eve/eve-channel | 5 | 0 | 1 | 4 | 0 | 14 | 0 |
| eve/execution | 144 | 55 | 42 | 37 | 10 | 1086 | 612 |
| eve/harness | 56 | 53 | 0 | 3 | 0 | 871 | 832 |
| eve/instrumentation | 22 | 13 | 1 | 6 | 2 | 191 | 137 |
| eve/internal | 142 | 26 | 12 | 43 | 61 | 1107 | 487 |
| eve/models | 1 | 0 | 0 | 1 | 0 | 7 | 0 |
| eve/protocol | 8 | 8 | 0 | 0 | 0 | 67 | 56 |
| eve/public | 105 | 76 | 10 | 6 | 13 | 1282 | 1107 |
| eve/react | 1 | 0 | 0 | 0 | 1 | 18 | 0 |
| eve/runtime | 36 | 24 | 7 | 5 | 0 | 320 | 277 |
| eve/self-modification | 21 | 12 | 6 | 3 | 0 | 132 | 109 |
| eve/services | 7 | 1 | 4 | 1 | 1 | 61 | 15 |
| eve/setup | 101 | 24 | 66 | 6 | 5 | 785 | 380 |
| eve/shared | 31 | 11 | 8 | 10 | 2 | 184 | 101 |
| eve/source-change | 3 | 0 | 2 | 1 | 0 | 28 | 0 |
| eve/subagents | 19 | 12 | 6 | 1 | 0 | 179 | 155 |
| eve/svelte | 1 | 0 | 0 | 0 | 1 | 4 | 0 |
| eve/tasks | 7 | 6 | 1 | 0 | 0 | 27 | 26 |
| eve/test (package-level) | 81 | 7 | 3 | 59 | 12 | 443 | 163 |
| eve/tools | 12 | 7 | 2 | 0 | 3 | 59 | 33 |
| eve/tracing | 26 | 17 | 2 | 4 | 3 | 250 | 184 |
| eve/vue | 1 | 0 | 0 | 0 | 1 | 12 | 0 |
| **all** | 1056 | 484 | 218 | 236 | 118 | 9523 | 6625 |
