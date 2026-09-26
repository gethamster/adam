# Test parity summary

Generated from the per-file map in [TEST-PARITY.md](TEST-PARITY.md) by `cargo xtask parity-summary`.
Do not edit or commit this file from a PR: the `parity-summary` workflow regenerates it after every push to `main`.

9153 of 9617 eve cases determined (95.2%): 7854 ported, 1299 eve-only, 464 undecided.

| Area | eve test files | complete | ported | partial | missing | adapted | eve cases | cases matched | eve-only | undecided |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| eve-buzz-acp-adapter | 10 | 8 | 1 | 0 | 0 | 1 | 39 | 35 | 2 | 2 |
| eve-catalog | 1 | 1 | 0 | 0 | 0 | 0 | 27 | 27 | 0 | 0 |
| eve/acp | 3 | 3 | 0 | 0 | 0 | 0 | 20 | 20 | 0 | 0 |
| eve/ai | 2 | 0 | 1 | 0 | 0 | 1 | 7 | 5 | 1 | 1 |
| eve/approval | 1 | 1 | 0 | 0 | 0 | 0 | 3 | 3 | 0 | 0 |
| eve/channel | 14 | 12 | 0 | 2 | 0 | 0 | 117 | 111 | 0 | 6 |
| eve/cli | 101 | 78 | 6 | 10 | 3 | 4 | 1358 | 1218 | 73 | 67 |
| eve/client | 18 | 14 | 4 | 0 | 0 | 0 | 201 | 197 | 0 | 4 |
| eve/compiler | 16 | 12 | 2 | 1 | 0 | 1 | 117 | 105 | 5 | 7 |
| eve/connections | 1 | 1 | 0 | 0 | 0 | 0 | 13 | 10 | 3 | 0 |
| eve/context | 19 | 11 | 3 | 4 | 0 | 1 | 198 | 179 | 3 | 16 |
| eve/discover | 10 | 9 | 1 | 0 | 0 | 0 | 102 | 98 | 0 | 4 |
| eve/evals | 30 | 26 | 1 | 3 | 0 | 0 | 224 | 215 | 0 | 9 |
| eve/eve-channel | 6 | 6 | 0 | 0 | 0 | 0 | 15 | 15 | 0 | 0 |
| eve/execution | 144 | 107 | 11 | 7 | 2 | 17 | 1109 | 895 | 162 | 52 |
| eve/harness | 56 | 46 | 8 | 0 | 0 | 2 | 853 | 834 | 8 | 11 |
| eve/instrumentation | 22 | 12 | 3 | 0 | 1 | 6 | 192 | 140 | 48 | 4 |
| eve/internal | 142 | 44 | 2 | 7 | 5 | 84 | 1126 | 579 | 510 | 37 |
| eve/models | 1 | 0 | 0 | 1 | 0 | 0 | 7 | 5 | 0 | 2 |
| eve/protocol | 8 | 4 | 4 | 0 | 0 | 0 | 67 | 58 | 0 | 9 |
| eve/public | 106 | 76 | 14 | 2 | 0 | 14 | 1289 | 1160 | 101 | 28 |
| eve/react | 1 | 0 | 0 | 0 | 0 | 1 | 18 | 0 | 18 | 0 |
| eve/runtime | 36 | 29 | 5 | 2 | 0 | 0 | 321 | 309 | 0 | 12 |
| eve/self-modification | 21 | 15 | 0 | 3 | 2 | 1 | 132 | 120 | 1 | 11 |
| eve/services | 7 | 6 | 0 | 0 | 0 | 1 | 61 | 45 | 16 | 0 |
| eve/setup | 101 | 66 | 5 | 16 | 1 | 13 | 794 | 535 | 150 | 109 |
| eve/shared | 31 | 26 | 0 | 0 | 0 | 5 | 187 | 149 | 38 | 0 |
| eve/source-change | 3 | 2 | 1 | 0 | 0 | 0 | 28 | 26 | 0 | 2 |
| eve/subagents | 19 | 17 | 1 | 1 | 0 | 0 | 180 | 175 | 0 | 5 |
| eve/svelte | 1 | 0 | 0 | 0 | 0 | 1 | 4 | 0 | 4 | 0 |
| eve/tasks | 7 | 7 | 0 | 0 | 0 | 0 | 30 | 30 | 0 | 0 |
| eve/test (package-level) | 81 | 41 | 7 | 6 | 5 | 22 | 456 | 316 | 82 | 58 |
| eve/tools | 12 | 9 | 1 | 0 | 0 | 2 | 60 | 34 | 25 | 1 |
| eve/tracing | 26 | 20 | 2 | 0 | 0 | 4 | 250 | 206 | 37 | 7 |
| eve/vue | 1 | 0 | 0 | 0 | 0 | 1 | 12 | 0 | 12 | 0 |
| **all** | 1058 | 709 | 83 | 65 | 19 | 182 | 9617 | 7854 | 1299 | 464 |
