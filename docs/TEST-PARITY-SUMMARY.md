# Test parity summary

Generated from the per-file map in [TEST-PARITY.md](TEST-PARITY.md) by `cargo xtask parity-summary`.
Do not edit or commit this file from a PR: the `parity-summary` workflow regenerates it after every push to `main`.

9000 of 9620 eve cases determined (93.6%): 7836 ported, 1164 eve-only, 620 undecided.

| Area | eve test files | complete | ported | partial | missing | adapted | eve cases | cases matched | eve-only | undecided |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| eve-buzz-acp-adapter | 10 | 8 | 1 | 0 | 0 | 1 | 39 | 35 | 2 | 2 |
| eve-catalog | 1 | 1 | 0 | 0 | 0 | 0 | 27 | 27 | 0 | 0 |
| eve/acp | 3 | 3 | 0 | 0 | 0 | 0 | 20 | 20 | 0 | 0 |
| eve/ai | 2 | 0 | 1 | 0 | 0 | 1 | 7 | 5 | 1 | 1 |
| eve/approval | 1 | 1 | 0 | 0 | 0 | 0 | 3 | 3 | 0 | 0 |
| eve/channel | 14 | 12 | 0 | 2 | 0 | 0 | 117 | 111 | 0 | 6 |
| eve/cli | 101 | 70 | 6 | 16 | 6 | 3 | 1356 | 1196 | 44 | 116 |
| eve/client | 18 | 14 | 4 | 0 | 0 | 0 | 201 | 197 | 0 | 4 |
| eve/compiler | 16 | 12 | 2 | 1 | 0 | 1 | 117 | 105 | 5 | 7 |
| eve/connections | 1 | 0 | 1 | 0 | 0 | 0 | 13 | 10 | 0 | 3 |
| eve/context | 19 | 11 | 3 | 4 | 0 | 1 | 198 | 179 | 3 | 16 |
| eve/discover | 10 | 9 | 1 | 0 | 0 | 0 | 102 | 98 | 0 | 4 |
| eve/evals | 30 | 26 | 1 | 3 | 0 | 0 | 224 | 215 | 0 | 9 |
| eve/eve-channel | 6 | 6 | 0 | 0 | 0 | 0 | 15 | 15 | 0 | 0 |
| eve/execution | 144 | 104 | 13 | 7 | 8 | 12 | 1105 | 897 | 129 | 79 |
| eve/harness | 56 | 44 | 10 | 0 | 0 | 2 | 866 | 846 | 4 | 16 |
| eve/instrumentation | 22 | 12 | 3 | 0 | 1 | 6 | 192 | 140 | 48 | 4 |
| eve/internal | 142 | 41 | 3 | 9 | 6 | 83 | 1127 | 579 | 506 | 42 |
| eve/models | 1 | 0 | 0 | 1 | 0 | 0 | 7 | 5 | 0 | 2 |
| eve/protocol | 8 | 2 | 6 | 0 | 0 | 0 | 67 | 56 | 0 | 11 |
| eve/public | 106 | 73 | 14 | 4 | 1 | 14 | 1284 | 1159 | 91 | 34 |
| eve/react | 1 | 0 | 0 | 0 | 0 | 1 | 18 | 0 | 18 | 0 |
| eve/runtime | 36 | 29 | 5 | 2 | 0 | 0 | 321 | 309 | 0 | 12 |
| eve/self-modification | 21 | 15 | 0 | 3 | 2 | 1 | 132 | 120 | 1 | 11 |
| eve/services | 7 | 6 | 0 | 0 | 0 | 1 | 61 | 45 | 16 | 0 |
| eve/setup | 101 | 58 | 10 | 19 | 1 | 13 | 794 | 534 | 123 | 137 |
| eve/shared | 31 | 19 | 6 | 0 | 1 | 5 | 187 | 143 | 31 | 13 |
| eve/source-change | 3 | 2 | 1 | 0 | 0 | 0 | 28 | 26 | 0 | 2 |
| eve/subagents | 19 | 17 | 1 | 1 | 0 | 0 | 180 | 175 | 0 | 5 |
| eve/svelte | 1 | 0 | 0 | 0 | 0 | 1 | 4 | 0 | 4 | 0 |
| eve/tasks | 7 | 7 | 0 | 0 | 0 | 0 | 30 | 30 | 0 | 0 |
| eve/test (package-level) | 81 | 41 | 7 | 6 | 5 | 22 | 456 | 316 | 82 | 58 |
| eve/tools | 12 | 9 | 1 | 0 | 0 | 2 | 60 | 34 | 25 | 1 |
| eve/tracing | 26 | 16 | 6 | 0 | 0 | 4 | 250 | 206 | 19 | 25 |
| eve/vue | 1 | 0 | 0 | 0 | 0 | 1 | 12 | 0 | 12 | 0 |
| **all** | 1058 | 668 | 106 | 78 | 31 | 175 | 9620 | 7836 | 1164 | 620 |
