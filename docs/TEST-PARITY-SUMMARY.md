# Test parity summary

Generated from the per-file map in [TEST-PARITY.md](TEST-PARITY.md) by `cargo xtask parity-summary`.
Do not edit or commit this file from a PR: the `parity-summary` workflow regenerates it after every push to `main`.

9572 of 9647 eve cases determined (99.2%): 7952 ported, 1620 eve-only, 75 undecided.

| Area | eve test files | complete | ported | partial | missing | adapted | eve cases | cases matched | eve-only | undecided |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| eve-buzz-acp-adapter | 10 | 9 | 0 | 0 | 0 | 1 | 39 | 35 | 4 | 0 |
| eve-catalog | 1 | 1 | 0 | 0 | 0 | 0 | 27 | 27 | 0 | 0 |
| eve/acp | 3 | 3 | 0 | 0 | 0 | 0 | 20 | 20 | 0 | 0 |
| eve/ai | 2 | 1 | 0 | 0 | 0 | 1 | 7 | 5 | 2 | 0 |
| eve/approval | 1 | 1 | 0 | 0 | 0 | 0 | 3 | 3 | 0 | 0 |
| eve/channel | 14 | 14 | 0 | 0 | 0 | 0 | 117 | 111 | 6 | 0 |
| eve/cli | 101 | 91 | 3 | 2 | 0 | 5 | 1362 | 1239 | 93 | 30 |
| eve/client | 18 | 18 | 0 | 0 | 0 | 0 | 201 | 198 | 3 | 0 |
| eve/compiler | 16 | 15 | 0 | 0 | 0 | 1 | 118 | 107 | 11 | 0 |
| eve/connections | 1 | 1 | 0 | 0 | 0 | 0 | 13 | 10 | 3 | 0 |
| eve/context | 19 | 18 | 0 | 0 | 0 | 1 | 199 | 180 | 19 | 0 |
| eve/discover | 10 | 10 | 0 | 0 | 0 | 0 | 102 | 102 | 0 | 0 |
| eve/evals | 30 | 30 | 0 | 0 | 0 | 0 | 231 | 221 | 10 | 0 |
| eve/eve-channel | 6 | 6 | 0 | 0 | 0 | 0 | 15 | 15 | 0 | 0 |
| eve/execution | 144 | 122 | 1 | 3 | 0 | 18 | 1114 | 906 | 188 | 20 |
| eve/harness | 56 | 53 | 1 | 0 | 0 | 2 | 853 | 837 | 15 | 1 |
| eve/instrumentation | 22 | 16 | 0 | 0 | 0 | 6 | 193 | 142 | 51 | 0 |
| eve/internal | 142 | 54 | 0 | 0 | 0 | 88 | 1124 | 582 | 542 | 0 |
| eve/models | 1 | 1 | 0 | 0 | 0 | 0 | 7 | 5 | 2 | 0 |
| eve/protocol | 8 | 8 | 0 | 0 | 0 | 0 | 67 | 67 | 0 | 0 |
| eve/public | 106 | 92 | 0 | 0 | 0 | 14 | 1291 | 1170 | 121 | 0 |
| eve/react | 1 | 0 | 0 | 0 | 0 | 1 | 18 | 0 | 18 | 0 |
| eve/runtime | 36 | 36 | 0 | 0 | 0 | 0 | 321 | 313 | 8 | 0 |
| eve/self-modification | 21 | 19 | 0 | 0 | 0 | 2 | 134 | 128 | 6 | 0 |
| eve/services | 7 | 6 | 0 | 0 | 0 | 1 | 61 | 45 | 16 | 0 |
| eve/setup | 101 | 83 | 0 | 0 | 0 | 18 | 814 | 536 | 278 | 0 |
| eve/shared | 31 | 26 | 0 | 0 | 0 | 5 | 187 | 149 | 38 | 0 |
| eve/source-change | 3 | 3 | 0 | 0 | 0 | 0 | 29 | 27 | 2 | 0 |
| eve/subagents | 19 | 19 | 0 | 0 | 0 | 0 | 177 | 176 | 1 | 0 |
| eve/svelte | 1 | 0 | 0 | 0 | 0 | 1 | 4 | 0 | 4 | 0 |
| eve/tasks | 7 | 7 | 0 | 0 | 0 | 0 | 30 | 30 | 0 | 0 |
| eve/test (package-level) | 81 | 51 | 2 | 3 | 3 | 22 | 447 | 325 | 98 | 24 |
| eve/tools | 12 | 10 | 0 | 0 | 0 | 2 | 60 | 34 | 26 | 0 |
| eve/tracing | 26 | 22 | 0 | 0 | 0 | 4 | 250 | 207 | 43 | 0 |
| eve/vue | 1 | 0 | 0 | 0 | 0 | 1 | 12 | 0 | 12 | 0 |
| **all** | 1058 | 846 | 7 | 8 | 3 | 194 | 9647 | 7952 | 1620 | 75 |
