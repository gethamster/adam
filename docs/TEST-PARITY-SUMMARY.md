# Test parity summary

Generated from the per-file map in [TEST-PARITY.md](TEST-PARITY.md) by `cargo xtask parity-summary`.
Do not edit or commit this file from a PR: the `parity-summary` workflow regenerates it after every push to `main`.

9424 of 9644 eve cases determined (97.7%): 7901 ported, 1523 eve-only, 220 undecided.

| Area | eve test files | complete | ported | partial | missing | adapted | eve cases | cases matched | eve-only | undecided |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| eve-buzz-acp-adapter | 10 | 9 | 0 | 0 | 0 | 1 | 39 | 35 | 4 | 0 |
| eve-catalog | 1 | 1 | 0 | 0 | 0 | 0 | 27 | 27 | 0 | 0 |
| eve/acp | 3 | 3 | 0 | 0 | 0 | 0 | 20 | 20 | 0 | 0 |
| eve/ai | 2 | 1 | 0 | 0 | 0 | 1 | 7 | 5 | 2 | 0 |
| eve/approval | 1 | 1 | 0 | 0 | 0 | 0 | 3 | 3 | 0 | 0 |
| eve/channel | 14 | 14 | 0 | 0 | 0 | 0 | 117 | 111 | 6 | 0 |
| eve/cli | 101 | 87 | 4 | 4 | 1 | 5 | 1362 | 1234 | 89 | 39 |
| eve/client | 18 | 18 | 0 | 0 | 0 | 0 | 201 | 198 | 3 | 0 |
| eve/compiler | 16 | 15 | 0 | 0 | 0 | 1 | 118 | 107 | 11 | 0 |
| eve/connections | 1 | 1 | 0 | 0 | 0 | 0 | 13 | 10 | 3 | 0 |
| eve/context | 19 | 18 | 0 | 0 | 0 | 1 | 199 | 180 | 19 | 0 |
| eve/discover | 10 | 10 | 0 | 0 | 0 | 0 | 102 | 102 | 0 | 0 |
| eve/evals | 30 | 30 | 0 | 0 | 0 | 0 | 231 | 221 | 10 | 0 |
| eve/eve-channel | 6 | 6 | 0 | 0 | 0 | 0 | 15 | 15 | 0 | 0 |
| eve/execution | 144 | 111 | 8 | 6 | 2 | 17 | 1101 | 887 | 174 | 40 |
| eve/harness | 56 | 53 | 1 | 0 | 0 | 2 | 853 | 837 | 15 | 1 |
| eve/instrumentation | 22 | 12 | 3 | 0 | 1 | 6 | 192 | 140 | 48 | 4 |
| eve/internal | 142 | 45 | 1 | 7 | 2 | 87 | 1126 | 579 | 521 | 26 |
| eve/models | 1 | 1 | 0 | 0 | 0 | 0 | 7 | 5 | 2 | 0 |
| eve/protocol | 8 | 8 | 0 | 0 | 0 | 0 | 67 | 67 | 0 | 0 |
| eve/public | 106 | 76 | 14 | 2 | 0 | 14 | 1289 | 1160 | 101 | 28 |
| eve/react | 1 | 0 | 0 | 0 | 0 | 1 | 18 | 0 | 18 | 0 |
| eve/runtime | 36 | 33 | 2 | 1 | 0 | 0 | 321 | 312 | 2 | 7 |
| eve/self-modification | 21 | 19 | 0 | 0 | 0 | 2 | 134 | 128 | 6 | 0 |
| eve/services | 7 | 6 | 0 | 0 | 0 | 1 | 61 | 45 | 16 | 0 |
| eve/setup | 101 | 81 | 0 | 2 | 1 | 17 | 813 | 536 | 272 | 5 |
| eve/shared | 31 | 26 | 0 | 0 | 0 | 5 | 187 | 149 | 38 | 0 |
| eve/source-change | 3 | 3 | 0 | 0 | 0 | 0 | 29 | 27 | 2 | 0 |
| eve/subagents | 19 | 17 | 1 | 1 | 0 | 0 | 180 | 175 | 0 | 5 |
| eve/svelte | 1 | 0 | 0 | 0 | 0 | 1 | 4 | 0 | 4 | 0 |
| eve/tasks | 7 | 7 | 0 | 0 | 0 | 0 | 30 | 30 | 0 | 0 |
| eve/test (package-level) | 81 | 41 | 7 | 6 | 5 | 22 | 456 | 316 | 82 | 58 |
| eve/tools | 12 | 10 | 0 | 0 | 0 | 2 | 60 | 34 | 26 | 0 |
| eve/tracing | 26 | 20 | 2 | 0 | 0 | 4 | 250 | 206 | 37 | 7 |
| eve/vue | 1 | 0 | 0 | 0 | 0 | 1 | 12 | 0 | 12 | 0 |
| **all** | 1058 | 783 | 43 | 29 | 12 | 191 | 9644 | 7901 | 1523 | 220 |
