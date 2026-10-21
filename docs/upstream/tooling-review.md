# Upstream tooling source review

This first tooling slice is based on Adam `aeeb1e17f887c4dea8bc0f24e5a933e19d9dfefa` and the existing frozen AI/Eve ledgers: AI `4022ccf683bbfd7795f79fc7e4aa0716d83f80dc`, Eve `8aba0f6a6ee3c719bd4465e5849b9a53011c126a`, September 20 through October 20, 2026 at `22:37:13Z`. It is independent of pending feature work and the packaging follow-up. It changes no frozen inventory, existing receipt, implementation or release identity.

## Frozen selection and unfinished scope

The complete changed-path sets, not titles, selected candidates. The initial conservative filter considered remaining pull requests after excluding every `Version Packages` row, all original packaging-receipt IDs and rows with another existing complete receipt. It accepted only root workspace/toolchain metadata; `.github/**`; `scripts/**` or package `scripts/**`; package manifests; named TypeScript/Next/Vite/Vitest/tsdown/tsup/Rollup/Webpack/Jest/ESLint/Playwright/Tailwind/PostCSS configs; and ancillary `.changeset/**` markdown. This broad metadata filter found 65 candidates. It confers no disposition.

From that list, this coherent first slice freezes the 24 workflow/build/config rows listed below and fully reviews all of them. The 34 dependency/lock candidates are explicitly deferred, unreviewed and pending; seven other metadata matches contain generated runtime, model announcements or security-reporting policy and stay with their owning behavior/policy reviews. Mixed production/source changes outside the filter are not disposed. The broader tooling audit is unfinished; complete review of this 24-row slice is not an exhaustive-tooling completion claim.

## Full immutable deltas

Every selected full first-parent diff was read, including all workflow permissions, action/dependency SHA changes and Eve benchmark tests: 53,715 bytes, 1,284 lines, 33 changed-path occurrences, no binary patches. Actual Git paths were checked against each complete frozen ledger file list. Reproduce the exact bytes with `git diff --no-ext-diff --binary --full-index SOURCE^1 SOURCE`. The SHA-256 values below bind those bytes. Source selection did not truncate searches or diff files.

The new [receipt](receipts/tooling-followup.json) records 15 bounded inapplicable deltas and nine partial/pending changes. No implementation/release is claimed. No missing adapter/provider or backport label establishes inapplicability. Every source branch is inspected independently, including repeated numeric threshold changes.

| Source | Exact merge SHA | Full diff SHA-256 | Lines/files | Disposition |
|---|---|---|---|---|
| [vercel/ai#21282](https://github.com/vercel/ai/pull/21282) | `a0053ebdea41d2acd3c826a517c24a83dbe1996c` | `6eeb50536ff3e5600034c796e02f7bf770fb079acae5becb66b1bf3bf11f7fc7` | 12/1 | partial: pending portable qualification |
| [vercel/ai#21399](https://github.com/vercel/ai/pull/21399) | `e1dd5c4bae2f0a99081738cb36da124ec65bc9d9` | `4050e4ecbd0c1c268577146c6ba435491644f2147d5796189cda2711d2761065` | 22/1 | inapplicable: target-specific tooling |
| [vercel/ai#21440](https://github.com/vercel/ai/pull/21440) | `a0db79a514cab8391cb7a0069b26331d4964a5b4` | `c0f9fbe6227ba411aae46147c8ef1adbb19c06c1f1d26a34b2f98bc0aed5506b` | 12/1 | partial: pending portable qualification |
| [vercel/ai#21460](https://github.com/vercel/ai/pull/21460) | `d23443d36bc1dfd87867b2ed08d7f7517a997007` | `2e4438567d6a2de16b9f70569bd2c91053719ef6e6cd29792625670d043a721b` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#21469](https://github.com/vercel/ai/pull/21469) | `372ecff0d66270174e18a09265105cd229839e04` | `466af23f6697b8c04325898209dc1e43b4093edd03accd7ad8dacadaad387d6b` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#21471](https://github.com/vercel/ai/pull/21471) | `89dd8a58a6ccdd3ce7c2887781f53cf3db8e639a` | `52a62feaf24e6d5810104849b68d31f8a77eae7032f497edfa335105337b6f19` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#21482](https://github.com/vercel/ai/pull/21482) | `9f577e812189cae8e204f19a69d95e3c6078dbb9` | `bcd3fe170660f413f4bed3d725bd92f426773f07bd3244d82aa56149ba586a7d` | 45/3 | partial: pending portable qualification |
| [vercel/ai#21496](https://github.com/vercel/ai/pull/21496) | `28c16c94a1f4f4ad032b1a86a752adf49db54371` | `452c4781a43defdb7cd8daf2241867cd6935db3beac8d89116305f82ee026496` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#21522](https://github.com/vercel/ai/pull/21522) | `52d2d1ba8b8e906f489343d0f923fa95e45512fc` | `18b25fa4aa72dad0921426c639d910eb5974b52fbf322f71801d575ff4a150ad` | 38/1 | inapplicable: target-specific tooling |
| [vercel/ai#21788](https://github.com/vercel/ai/pull/21788) | `c1fa3df98bfbd5ab9149c6434e9ab227ff241b8e` | `6ac5bc880cd07d1755e6a3120c96c8fead1b19d89b921f173b8f551146085295` | 31/1 | inapplicable: target-specific tooling |
| [vercel/ai#21802](https://github.com/vercel/ai/pull/21802) | `c937f88ffa230f4d9867ca81d1f180cd0a351a07` | `8015683209635d1a8a6713339870bc083042267dbbaf99415f818e95d0d1868d` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#21803](https://github.com/vercel/ai/pull/21803) | `89dd2467f18e21b3ce3c56fc1a3a04decef5def4` | `a5eec06e3cb38c7385eba430ccf1d85b03d2b712b30164d8528fc6947480c953` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#21973](https://github.com/vercel/ai/pull/21973) | `2699f11e3e18e864d90ef0d8a324e119c9b38df7` | `cddbab72c07ee81a0b93429f9ad0b2d787cd63e8f632f5e400410c831a7b5e74` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#19425](https://github.com/vercel/ai/pull/19425) | `2a73c9797e0bb11a55d3bda37cea2c0e53daabcb` | `aae4a6aa1bef6f87869630c65a315244b219f85626ce5cd91c9756359f8d0c8d` | 116/2 | partial: pending portable qualification |
| [vercel/ai#19426](https://github.com/vercel/ai/pull/19426) | `dc0210c535269bbd1faf1dd53e84f2ddce2627c8` | `3bc46c0f5a3a6493f3066abe489748a81b5857a665d4a47af4e11831c26f4344` | 129/3 | partial: pending portable qualification |
| [vercel/ai#20057](https://github.com/vercel/ai/pull/20057) | `fba8b95cda19fdb051d500295991dd226598df34` | `96a1a355f62b93ddbdd8a99708bf9bfe8bdf89b35c7b4578b37051aac088a50a` | 173/3 | partial: pending portable qualification |
| [vercel/ai#22531](https://github.com/vercel/ai/pull/22531) | `eff3091af9bd1a9c139cb723c86969343b649e23` | `76614af9fed6481b186360862efa0c13d00be8926f12621dcfc5928cb4a916dc` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#22532](https://github.com/vercel/ai/pull/22532) | `a0306decde1b73c9254752d15de6166e3dea42c0` | `5118826a493921e628d5322d849f072a0ba1527290f8e8c64427dbf787eb3354` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#22533](https://github.com/vercel/ai/pull/22533) | `d0a088ebb8bec979088218ac0bc0bd7184d40f62` | `3ad85ee1eb356db8a8197c6ef171e86714785028441aed9359cd8f961873c59b` | 13/1 | inapplicable: target-specific tooling |
| [vercel/ai#15394](https://github.com/vercel/ai/pull/15394) | `f71c877e43fe04d6b17563d434ac2a0ccb8a4368` | `0d5d4d5cdd121de35ef49c2965946b7e582caded363b9d784199c38ffc6fa8ed` | 116/1 | partial: pending portable qualification |
| [vercel/ai#23420](https://github.com/vercel/ai/pull/23420) | `57924a9ba6abd703da82a53054daab60a5bfcbd3` | `ee231400ebee88acd0c738f35bbf761f00e1633566972122a374eebf9742856e` | 60/1 | partial: pending portable qualification |
| [vercel/ai#23425](https://github.com/vercel/ai/pull/23425) | `545a3121774962cce9df1b6c4b809090f3a1e345` | `900a2972f0e4953e9e05756e9fff912b075a533d80630857f0e0200f6d594721` | 25/1 | inapplicable: target-specific tooling |
| [vercel/ai#23563](https://github.com/vercel/ai/pull/23563) | `34dd75dd0cf6dc3b03ece034aef78aa32c6670b3` | `a2d090b6b2d4c18160383bf8b593592f3b0c06f6343a1d620ed3ebb5e3540b3b` | 38/1 | inapplicable: target-specific tooling |
| [vercel/eve#4019](https://github.com/vercel/eve/pull/4019) | `a7b0fb2bf24d57e6bb3613d557c0af53a171d558` | `631a38a2958ad822b6c59479299448ef3c738a24117fa5d7d8fde07cded11543` | 337/3 | partial: pending portable qualification |

## Exact effects and bounded decisions

| Source | Complete changed-path set | Full-delta effect and disposition basis |
|---|---|---|
| [vercel/ai#21282](https://github.com/vercel/ai/pull/21282) | `examples/harness-e2e-next/next.config.ts` | Adds @cline/core to serverExternalPackages in the Next harness example so Cline routes can execute under Turbopack. This is a real module-loading/build compatibility change. Native harness discovery/loading and its corresponding regression have not been qualified by this source-only review; an absent Cline adapter is not an exclusion. |
| [vercel/ai#21399](https://github.com/vercel/ai/pull/21399) | `packages/ai/scripts/check-bundle-size.ts` | Changes only the JavaScript esbuild bundle LIMIT from 620 to 625 KiB and corrects the diagnostic to point at that source constant rather than a GitHub variable. This npm bundle-size policy does not define a portable runtime size or native artifact gate. |
| [vercel/ai#21440](https://github.com/vercel/ai/pull/21440) | `examples/harness-e2e-next/next.config.ts` | Adds pi-mcp-adapter to transpilePackages in the Next harness example. This activates compilation needed by the actual MCP adapter and must be reconciled with native harness/MCP loading and meaningful consumer regressions. Missing adapters do not make it inapplicable. |
| [vercel/ai#21460](https://github.com/vercel/ai/pull/21460) | `packages/ai/scripts/check-bundle-size.ts` | Changes only the Node JavaScript generateText esbuild probe allowance from 275 to 280 KiB. No implementation, dependency, public API or validation algorithm changes; Rust native artifact limits are not these npm bundle byte constants. |
| [vercel/ai#21469](https://github.com/vercel/ai/pull/21469) | `.github/workflows/ci.yml` | Changes only the npm @ai-sdk/openai import/load-time threshold from 80 to 85 ms. This target-specific Node module-load allowance does not alter model behavior or define a native Rust startup performance requirement. |
| [vercel/ai#21471](https://github.com/vercel/ai/pull/21471) | `packages/ai/scripts/check-bundle-size.ts` | Changes only the browser JavaScript generateText esbuild probe allowance from 275 to 280 KiB. This row was independently read; no duplicate/backport inference is used and no native runtime or release check is weakened. |
| [vercel/ai#21482](https://github.com/vercel/ai/pull/21482) | `apps/docs/tsconfig.json`; `examples/nest/tsconfig.json`; `packages/devtools/tsconfig.json` | Removes TypeScript baseUrl from docs, Nest example and devtools configs; also removes the docs @/.source path alias. This is actual compiler/module resolution configuration, not a title-only cleanup. Native generated-module/alias discovery compatibility needs explicit source and regression evidence before whole-row disposition. |
| [vercel/ai#21496](https://github.com/vercel/ai/pull/21496) | `packages/ai/scripts/check-bundle-size.ts` | Changes only the JavaScript esbuild bundle LIMIT from 531 to 535 KiB. The source comment about realtime transports is unchanged; this PR adds no transport or runtime implementation. It only retunes the npm bundle allowance. |
| [vercel/ai#21522](https://github.com/vercel/ai/pull/21522) | `.github/workflows/ci.yml` | Changes only the ai-sdk-docs Next site CI: stops treating every workspace pnpm-lock change as a docs rebuild trigger, retains docs/shared-manifest triggers, and restores apps/docs/.next/cache with its manifest/lock key. No SDK dependency or portable agent/compiler gate changes; this exclusion is limited to that upstream website build. |
| [vercel/ai#21788](https://github.com/vercel/ai/pull/21788) | `apps/docs/next.config.ts` | Adds four HTTPS remote-image patterns solely to the upstream Next docs image optimizer (Langfuse docs images, LangWatch integration images, a Confident trace PNG, and a Maxim GIF). No SDK fetch, credential scope, adapter, arbitrary-host policy or native agent API changes; this is the website asset configuration only. |
| [vercel/ai#21802](https://github.com/vercel/ai/pull/21802) | `packages/ai/scripts/check-bundle-size.ts` | Changes only the JavaScript esbuild bundle LIMIT from 625 to 630 KiB. No portable behavior is introduced or excluded by this npm target-specific byte allowance. |
| [vercel/ai#21803](https://github.com/vercel/ai/pull/21803) | `packages/ai/scripts/check-bundle-size.ts` | Changes only the JavaScript esbuild bundle LIMIT from 560 to 565 KiB on its own source branch. The complete delta is independently inspected; branch/backport naming is not parity evidence. |
| [vercel/ai#21973](https://github.com/vercel/ai/pull/21973) | `packages/ai/scripts/check-bundle-size.ts` | Changes only the JavaScript esbuild bundle LIMIT from 540 to 545 KiB; the realtime-transport explanation remains unchanged. No model, streaming, tool or dependency implementation is part of this delta. |
| [vercel/ai#19425](https://github.com/vercel/ai/pull/19425) | `.github/workflows/ci.yml`; `.github/workflows/release.yml` | Repins pnpm/action-setup 6.0.9→6.1.0 throughout upstream CI/release and changesets/action a45c4d594aa4e2c509dc14a9f2b3b67ba3780d0d→ae32849d5ba541f9ae29e40e22a623bc13562f51 in release. Keep partial/pending: adopted action behavior includes portable credential-source/token precedence, GitHub API versus checkout-credential pushes, tag-push error handling, branch reset and cache restore-key questions. Full immutable action-dependency deltas and native release/cache authority qualification are required; absence of a native pnpm invocation cannot close those boundaries. |
| [vercel/ai#19426](https://github.com/vercel/ai/pull/19426) | `.github/workflows/ci.yml`; `.github/workflows/release.yml`; `.github/workflows/update-model-settings.yml` | Repins pnpm/action-setup 6.0.9→6.1.0 in upstream CI/release/model-settings workflows and changesets/action a45c4d594aa4e2c509dc14a9f2b3b67ba3780d0d→ae32849d5ba541f9ae29e40e22a623bc13562f51 in release. No model-settings data or updater logic changes, but adopted token/credential precedence, GitHub API push behavior, tag failure handling, branch reset and cache restore keys require full immutable dependency review and native release/cache authority qualification. Keep partial/pending; no package-manager absence or backport inference disposes these portable concerns. |
| [vercel/ai#20057](https://github.com/vercel/ai/pull/20057) | `.github/workflows/ci.yml`; `.github/workflows/release.yml`; `.github/workflows/update-model-settings.yml` | Updates pnpm/Changesets pins and generic checkout 6.0.2→7.0.1, setup-node 6.4.0→7.0.0 and a pnpm 5 job to 6.1.0. Keep partial/pending for runner/action compatibility and adopted credential/token precedence, API-versus-checkout push authority, tag-push errors, branch reset and cache restore-key behavior. Full immutable dependency deltas and native CI/release/cache qualification are needed; this mixed update is not excluded as npm publisher bookkeeping. |
| [vercel/ai#22531](https://github.com/vercel/ai/pull/22531) | `.github/workflows/ci.yml` | Changes only the npm @ai-sdk/openai import/load-time threshold from 85 to 90 ms. No model behavior or native performance gate changes; the source delta is independently reviewed. |
| [vercel/ai#22532](https://github.com/vercel/ai/pull/22532) | `.github/workflows/ci.yml` | Changes only the npm @ai-sdk/openai import/load-time threshold from 80 to 90 ms on this source branch. No duplicate inference or model implementation claim is made. |
| [vercel/ai#22533](https://github.com/vercel/ai/pull/22533) | `.github/workflows/ci.yml` | Changes only the npm @ai-sdk/openai import/load-time threshold from 80 to 90 ms on this source branch. Identical-looking threshold text is not used to close another source row. |
| [vercel/ai#15394](https://github.com/vercel/ai/pull/15394) | `.github/workflows/ci.yml` | Adds Turborepo OIDC cache setup and id-token:write to five CI jobs; removes long-lived TURBO_TOKEN/TURBO_TEAM environment wiring from the test job. This changes CI authentication and trust boundaries. Native credential/cache authority and fork behavior require explicit adaptation/qualification; no blanket toolchain exclusion is made. |
| [vercel/ai#23420](https://github.com/vercel/ai/pull/23420) | `.github/workflows/ci.yml` | Sets TURBO_CACHE to local-only for forks/community execution and invokes authenticated remote-cache setup only for vercel/ai pushes or same-repository PRs. This is portable CI trust/cache isolation behavior. Adam main-only Rust-cache saving is a source observation, not demonstrated equivalence for the full cache/auth boundary; keep pending. |
| [vercel/ai#23425](https://github.com/vercel/ai/pull/23425) | `.github/workflows/ci.yml` | Changes only Node npm import/load-time allowances: ai 110→115 ms, openai 90→95 ms, openai-compatible 70→75 ms, anthropic 75→80 ms, google 70→75 ms. No provider behavior, cache policy or validation algorithm changes. |
| [vercel/ai#23563](https://github.com/vercel/ai/pull/23563) | `.github/workflows/ci.yml` | Changes only the upstream Next docs job from validate:site to test:site and removes its .next cache restoration and 12 GiB swap setup. This website build policy does not change SDK artifacts or native cargo doc/runtime qualification; Adam required checks remain unchanged. |
| [vercel/eve#4019](https://github.com/vercel/eve/pull/4019) | `.github/scripts/resolve-benchmark-request.mjs`; `.github/scripts/resolve-benchmark-request.test.mjs`; `.github/workflows/eve-code-benchmark.yml` | Adds explicit swe-lean/deepswe-lean dataset selection, per-dataset reasoning/attempt settings, command and dispatch validation, dataset-qualified cancellation/artifact identity, and a 120-minute benchmark timeout. The full resolver, workflow and tests preserve writer permission and exact-head checks. Benchmark authority, dataset/result identity and native evaluation qualification remain portable work; no benchmark was dispatched and no metrics or parity are certified. |

## Native boundary evidence

These are source observations at Adam `aeeb1e17f887c4dea8bc0f24e5a933e19d9dfefa`, not newly run CI or live qualification:

- [Native CI](../../.github/workflows/ci.yml) runs Cargo workspace tests, all-target Clippy, deny/dependency checks, rustdoc, fixture E2E groups and PostgreSQL checks. Its Rust cache saves only on main. It does not invoke pnpm, Turborepo, the upstream docs-site build, esbuild bundle budgets or npm provider import-time probes.
- [Native publication](../../.github/workflows/release.yml) runs [the tag/crate-version gate](../../xtask/src/release.rs), builds locked Cargo CLI targets, and packages native tarballs and SHA-256 sums. It does not invoke npm Changesets or pnpm setup. These observations identify the tooling targets; they do not qualify adopted token/push/tag or cache authority semantics. Action-pin rows #19425/#19426/#20057 remain pending alongside the generic runner and cache-trust changes.
- The only tracked package.json is [the private browser-test package](../../crates/adam-web/tests/browser/package.json): Node test commands plus Playwright. There is no tracked Next config, pnpm workspace/lock, Turborepo config or JavaScript bundle-budget script. This identifies the actual tooling target; it is not an argument to exclude absent provider behavior.

The pending Cline/Pi/TypeScript rows require native loading, generated-module or consumer-build evidence; the current compiler is not declared equivalent from a config-file name. The pending Action/cache rows require actual trust and credential-boundary review. The Eve benchmark row requires supported dataset, permission, exact-source and result/cancellation identity behavior with meaningful regressions. Static source inspection here neither launches a paid benchmark nor invents a result.

## Deferred dependency/lock candidates: metadata only

These 34 complete-path matches were not source-reviewed in this slice. No receipt/disposition is assigned to them. Their dependency changes may activate portable runtime/security/compiler behavior; they must be read in full, mapped to native behavior and qualified independently before closure. Missing packages, “dev” labels or lock-only paths are not exclusions.

| Source | Frozen merge SHA | Metadata title (selection only) |
|---|---|---|
| [vercel/ai#21463](https://github.com/vercel/ai/pull/21463) | `3899f1ad5b1ed36d03788ca17231ab356d4eaf82` | chore(deps): bump ip-address from 10.2.0 to 10.7.2 |
| [vercel/ai#20501](https://github.com/vercel/ai/pull/20501) | `ff9aa08a5fceb526fb0ae65c3c2833dde51c0bf4` | chore(deps): bump sharp from 0.33.5 to 0.35.4 in /examples/ai-functions |
| [vercel/ai#21987](https://github.com/vercel/ai/pull/21987) | `15f1a4d0531ac641a4a4d9cc602c0536c1906834` | chore(docs): update Geistdocs to 2.7.9 |
| [vercel/ai#21846](https://github.com/vercel/ai/pull/21846) | `44abda0179090dc7b03647098cc455d0994251be` | chore(deps): bump next from 16.3.3 to 16.3.6 in /apps/docs |
| [vercel/ai#22168](https://github.com/vercel/ai/pull/22168) | `b572ed018a329feb173e7636c3e93953fdb37b52` | chore(deps): update dependency @vercel/geistdocs to v2.9.0 |
| [vercel/ai#21845](https://github.com/vercel/ai/pull/21845) | `b5465a6bdd13ac10039dc9d4ca4b11271f66ef45` | chore(deps): bump @grpc/grpc-js from 1.14.4 to 1.14.5 |
| [vercel/ai#22129](https://github.com/vercel/ai/pull/22129) | `576453f5667c0046b494f6d80be1466c31ec546e` | chore(deps): bump proxy-addr from 2.0.7 to 2.0.8 |
| [vercel/ai#22131](https://github.com/vercel/ai/pull/22131) | `8f69112432f54f1d9520e3d610b89c8f38f69826` | chore(deps): bump katex from 0.16.46 to 0.16.47 |
| [vercel/ai#22127](https://github.com/vercel/ai/pull/22127) | `dfe951dba736ab2a342c04a5664d1fe51c0dabde` | chore(deps): bump compression from 1.8.1 to 1.8.2 |
| [vercel/ai#21667](https://github.com/vercel/ai/pull/21667) | `f545cb658c9c02547c24097ad0e6d0432048a22f` | chore(deps): bump dompurify from 3.4.3 to 3.4.16 |
| [vercel/ai#21464](https://github.com/vercel/ai/pull/21464) | `6256939abccfb4f7957c30720effacda51d32eb2` | chore(deps): bump fast-uri from 3.1.2 to 3.1.8 |
| [vercel/ai#21064](https://github.com/vercel/ai/pull/21064) | `c7b4e164a66e27ee10710c1f0f7b17363e5b999f` | chore(deps): bump @xmldom/xmldom from 0.9.10 to 0.9.12 |
| [vercel/ai#21062](https://github.com/vercel/ai/pull/21062) | `515eff9b70ba45307c124c6fba005eb0f84a27c8` | chore(deps): bump nanoid from 3.3.12 to 3.3.19 |
| [vercel/ai#21843](https://github.com/vercel/ai/pull/21843) | `b28ae0897fe9a267ad53def65ae40976df792a74` | chore(deps): bump next from 16.3.3 to 16.3.6 |
| [vercel/ai#20229](https://github.com/vercel/ai/pull/20229) | `68cf615bafc35b56ce4d99c898555228e9bce896` | chore(deps-dev): bump esbuild from 0.28.1 to 0.28.2 |
| [vercel/ai#21671](https://github.com/vercel/ai/pull/21671) | `e80e4b31b3d50621f74f3b627403d68d4bf9d85a` | chore(deps): bump smol-toml from 1.6.1 to 1.9.0 |
| [vercel/ai#21899](https://github.com/vercel/ai/pull/21899) | `dfc8d2c24eeeb1589176337be7bb9e37b14fa254` | chore(deps): bump fastify from 5.8.5 to 5.12.5 |
| [vercel/ai#21898](https://github.com/vercel/ai/pull/21898) | `affd8a32752dab82e59a188f3fae934c203465fc` | chore(deps): bump hono from 4.12.34 to 4.13.7 |
| [vercel/ai#21070](https://github.com/vercel/ai/pull/21070) | `90d64c15e9b5e64662a50d9d9d322ce9dec53390` | chore(deps): bump mermaid from 11.15.0 to 11.17.2 |
| [vercel/ai#21831](https://github.com/vercel/ai/pull/21831) | `3ee47daae8a1c5d8d5db2484cea4c344814489b5` | chore(deps-dev): bump vitest from 4.1.6 to 4.1.11 |
| [vercel/ai#22172](https://github.com/vercel/ai/pull/22172) | `5555f25bcce0522fe35588375772f68f9e040f37` | chore(deps): bump @modelcontextprotocol/sdk from 1.29.0 to 1.31.0 |
| [vercel/ai#22171](https://github.com/vercel/ai/pull/22171) | `be3985cd2e3509ec8b4b04ea7f10d9a82713cbaa` | chore(deps-dev): bump @modelcontextprotocol/sdk from 1.31.0 to 1.32.0 in /packages/harness-claude-code |
| [vercel/ai#22170](https://github.com/vercel/ai/pull/22170) | `532b55a4f70a7484016d03f0f2388f6a21003953` | chore(deps-dev): bump @modelcontextprotocol/sdk from 1.31.0 to 1.32.0 in /packages/harness-acp |
| [vercel/ai#22199](https://github.com/vercel/ai/pull/22199) | `6ad3f30497b1ffbb5558b6a76cbf5cca08ac814c` | chore(deps): bump @modelcontextprotocol/sdk from 1.31.0 to 1.32.0 |
| [vercel/ai#22130](https://github.com/vercel/ai/pull/22130) | `263bd612e915344223a40727fec7ff3aaa00ae84` | chore(deps): align Angular example dependencies at 21.2.24 |
| [vercel/ai#20230](https://github.com/vercel/ai/pull/20230) | `8dc39b0834776b8c93bc953d34f4e79f5665e788` | chore(deps-dev): bump vite from 6.4.3 to 7.3.5 |
| [vercel/ai#22275](https://github.com/vercel/ai/pull/22275) | `e0fdae62c4ecb980c40e17d3fe87bacce7d14c1f` | chore: update vulnerable dependencies to patched versions |
| [vercel/ai#22309](https://github.com/vercel/ai/pull/22309) | `4bed111f7779e603a7964efd7c87894bb45be9f4` | chore(deps): update dependency @vercel/geistdocs to v2.9.1 |
| [vercel/ai#22310](https://github.com/vercel/ai/pull/22310) | `2fdbde7f4b3e817540bc7bdce33a9d5113ff9706` | chore(workflow): upgrade Workflow SDK to 5.1.0 |
| [vercel/eve#3874](https://github.com/vercel/eve/pull/3874) | `213ba9be3dcbfd4dc5cc345bc74f3939a05f2785` | chore(eve): workflow - upgrade SDK to 5.0.0-beta.57 |
| [vercel/eve#3885](https://github.com/vercel/eve/pull/3885) | `127f3d63f3d252934404138e0dd7d9e74daf0c7c` | chore: upgrade vitest 5, vite 8.3.1, and pnpm 12.7.0 with autoDedupe |
| [vercel/eve#4513](https://github.com/vercel/eve/pull/4513) | `967ddb64e7e91a90c1709d45844086952ddb2177` | chore(docs): remove portless |
| [vercel/eve#4529](https://github.com/vercel/eve/pull/4529) | `a4d38b365df91b8e6ed3dc018e17ab55f9af924b` | chore(eve): update workflow to 5.2.0 |
| [vercel/eve#4402](https://github.com/vercel/eve/pull/4402) | `fe3ee423f27c61de8107a95cab79d0459cb50383` | Update dependency @vercel/geistdocs to v2.9.3 |

## Other tooling-looking matches retained by their owners

These seven metadata matches are also not reviewed/disposed by this slice. In particular, a generated file under scripts is not thereby developer-only code.

| Source | Frozen merge SHA | Why it is outside this narrow slice |
|---|---|---|
| [vercel/eve#3809](https://github.com/vercel/eve/pull/3809) | `9bb7988721f303d5ec32334d295c7538747f2aae` | Generated vendored runtime/registry behavior; retain whole behavioral review. |
| [vercel/eve#4335](https://github.com/vercel/eve/pull/4335) | `e554ff0b22c4a6229398a05a4b8d9bf652765cc6` | Generated vendored runtime/registry behavior; retain whole behavioral review. |
| [vercel/eve#4443](https://github.com/vercel/eve/pull/4443) | `0d6e2e26fff9dc9c973f2ebad57efe8d6ea55dab` | Generated vendored runtime/registry behavior; retain whole behavioral review. |
| [vercel/ai#21676](https://github.com/vercel/ai/pull/21676) | `33602bb4c6290fbef14fd8b179a35bec662e4835` | Security disclosure/response policy; retain owning policy review. |
| [vercel/ai#21677](https://github.com/vercel/ai/pull/21677) | `b216a7d4c0c937b3f8165fa82a9fae9aac67e4e7` | Security disclosure/response policy; retain owning policy review. |
| [vercel/ai#20539](https://github.com/vercel/ai/pull/20539) | `78cac2ead68b29438e96658f81fe18cf495a2aca` | Provider-model announcement; retain source/capability audit, without inferring a backport duplicate. |
| [vercel/ai#21390](https://github.com/vercel/ai/pull/21390) | `fda09068bced989678eea32e5ba47f15f75179c7` | Provider-model announcement; retain source/capability audit, without inferring a backport duplicate. |

## Mixed-path follow-ups: metadata only

The same scan found 60 additional PRs touching scripts/workflows/tsdown config together with paths outside this conservative whole-path filter. They were not read or disposed here; many are intentionally broad model/runtime/API changes. Several (for example packed bundler testing #21651, load-time statistics #21840, test/cache tuning #22463/#22470/#22471, tsdown package config #23564, pnpm 12 #23684, Eve CLI/typecheck #3636 and Vercel CLI provisioning #3671/#4493) warrant later portable tooling review. This list is frozen so a path-filter boundary does not hide unfinished work.

| Source | Frozen merge SHA | Paths outside this filter |
|---|---|---|
| [vercel/ai#21216](https://github.com/vercel/ai/pull/21216) | `c0e5d1d46f4cb5556f21e98a73bf7ae607e8948e` | 34; see complete frozen ledger paths |
| [vercel/ai#21429](https://github.com/vercel/ai/pull/21429) | `137a8feeb70cbeb4f3e9516d48e334940e138b39` | 51; see complete frozen ledger paths |
| [vercel/ai#21497](https://github.com/vercel/ai/pull/21497) | `31742b9a1b5a1da4970b15f8e8703e9d1c97c98a` | 653; see complete frozen ledger paths |
| [vercel/ai#21651](https://github.com/vercel/ai/pull/21651) | `3ee9c78b8f4b37963eb1f2945dd03c1b6cb72e33` | 9; see complete frozen ledger paths |
| [vercel/ai#21663](https://github.com/vercel/ai/pull/21663) | `ce660b0124b970babb74b15998569f48bfd96087` | 5; see complete frozen ledger paths |
| [vercel/ai#21599](https://github.com/vercel/ai/pull/21599) | `b2049fa75051feb98b8d183d6a6a833b8dfd776d` | 15; see complete frozen ledger paths |
| [vercel/ai#21642](https://github.com/vercel/ai/pull/21642) | `ede5b890d6760ead18da248a97861d7bba9a4703` | 16; see complete frozen ledger paths |
| [vercel/ai#21828](https://github.com/vercel/ai/pull/21828) | `8182916d3856364433724826732d9745fd3db2c0` | 5; see complete frozen ledger paths |
| [vercel/ai#20378](https://github.com/vercel/ai/pull/20378) | `09aa6c2af27ec15482c5476f601984a9c7361890` | 24; see complete frozen ledger paths |
| [vercel/ai#21840](https://github.com/vercel/ai/pull/21840) | `4315dea086f9f5607627663065df018d8885e371` | 1; see complete frozen ledger paths |
| [vercel/ai#21935](https://github.com/vercel/ai/pull/21935) | `2959d35d2ffd1eea92311a4f21811fbd0181ce05` | 120; see complete frozen ledger paths |
| [vercel/ai#22342](https://github.com/vercel/ai/pull/22342) | `1f1b512c1bfa2dbb5c55c65cc8b13edb0426cc10` | 20; see complete frozen ledger paths |
| [vercel/ai#22352](https://github.com/vercel/ai/pull/22352) | `812fd6e1b83b3627ac8d7a8113addb36eb234a6b` | 20; see complete frozen ledger paths |
| [vercel/ai#22368](https://github.com/vercel/ai/pull/22368) | `6bacd30f9c0f8ab7f1ab5242e396fb640bb71ae3` | 20; see complete frozen ledger paths |
| [vercel/ai#22465](https://github.com/vercel/ai/pull/22465) | `8eb55d7c80571a8cbb56cc077faad1e01bf14403` | 20; see complete frozen ledger paths |
| [vercel/ai#22463](https://github.com/vercel/ai/pull/22463) | `5938026f57bf371db2d365700e6db61db3bea8d8` | 1; see complete frozen ledger paths |
| [vercel/ai#22470](https://github.com/vercel/ai/pull/22470) | `ad86c06b37b18468ce4d253d2a2138fb9b8f496a` | 1; see complete frozen ledger paths |
| [vercel/ai#22471](https://github.com/vercel/ai/pull/22471) | `5ce44acc707167b6aaab7cbe1951f9eaa0751503` | 1; see complete frozen ledger paths |
| [vercel/ai#22367](https://github.com/vercel/ai/pull/22367) | `1bebfcfe26d741aea39e99603ca5612255265e44` | 74; see complete frozen ledger paths |
| [vercel/ai#23564](https://github.com/vercel/ai/pull/23564) | `eec6f494170ddef332e7c5e51f53fb973f535482` | 1; see complete frozen ledger paths |
| [vercel/ai#23580](https://github.com/vercel/ai/pull/23580) | `9f4472b2e51f04f4a6036fc70eb3e4c10648cd22` | 1; see complete frozen ledger paths |
| [vercel/ai#22457](https://github.com/vercel/ai/pull/22457) | `f64657e0c3a62abb10e16c144c6a3a5801ffd9f9` | 10; see complete frozen ledger paths |
| [vercel/ai#23684](https://github.com/vercel/ai/pull/23684) | `b343f67c493011837ddd06c17d7474399795a19d` | 1; see complete frozen ledger paths |
| [vercel/eve#3577](https://github.com/vercel/eve/pull/3577) | `87219fb396f6064245b7cf449116fc6c7ac8f7be` | 12; see complete frozen ledger paths |
| [vercel/eve#3271](https://github.com/vercel/eve/pull/3271) | `49971b7ef4147a56995b12946fa7e09ea1301e4a` | 296; see complete frozen ledger paths |
| [vercel/eve#3636](https://github.com/vercel/eve/pull/3636) | `9f174533d55bfb9fde077bc29b0e29e96c26ea34` | 10; see complete frozen ledger paths |
| [vercel/eve#3671](https://github.com/vercel/eve/pull/3671) | `30169b350056095face68a4afb44e57d94c3a3da` | 2; see complete frozen ledger paths |
| [vercel/eve#3652](https://github.com/vercel/eve/pull/3652) | `162a489cd869881043ee172b81e0d1753123b862` | 1; see complete frozen ledger paths |
| [vercel/eve#3448](https://github.com/vercel/eve/pull/3448) | `d50a774e8ca37e6d62041d4fd7a8dff850227dbc` | 80; see complete frozen ledger paths |
| [vercel/eve#3851](https://github.com/vercel/eve/pull/3851) | `16e2913cf6c613274d3238df9e2a6dd324929192` | 82; see complete frozen ledger paths |
| [vercel/eve#3869](https://github.com/vercel/eve/pull/3869) | `03d1f42101f9d8feb752366fea393623cbaed80f` | 542; see complete frozen ledger paths |
| [vercel/eve#3877](https://github.com/vercel/eve/pull/3877) | `52a18ac620c4f7b2d343f3642c9601fcac0e1793` | 26; see complete frozen ledger paths |
| [vercel/eve#3924](https://github.com/vercel/eve/pull/3924) | `e574dd323d6608632769866a46611bcaee33bad6` | 5; see complete frozen ledger paths |
| [vercel/eve#3840](https://github.com/vercel/eve/pull/3840) | `efa0869033ce0379899ffd1f5f1600e785c92372` | 620; see complete frozen ledger paths |
| [vercel/eve#3850](https://github.com/vercel/eve/pull/3850) | `c8d38a8f1d1ec09877e7686702450180eeb4241c` | 373; see complete frozen ledger paths |
| [vercel/eve#4042](https://github.com/vercel/eve/pull/4042) | `23dc0da1ccafdbcef4ec199e4016a8e5e16420bd` | 14; see complete frozen ledger paths |
| [vercel/eve#4182](https://github.com/vercel/eve/pull/4182) | `dc50f62df36f839f1ff699cb9ada1d3d791c0432` | 15; see complete frozen ledger paths |
| [vercel/eve#4191](https://github.com/vercel/eve/pull/4191) | `a53f2808ccc7762bc79271634ca979d89aec01a7` | 16; see complete frozen ledger paths |
| [vercel/eve#4271](https://github.com/vercel/eve/pull/4271) | `4b880a5ee07d396e952707395afb15b0a78b900e` | 8; see complete frozen ledger paths |
| [vercel/eve#4192](https://github.com/vercel/eve/pull/4192) | `21712c10af7f12e112b9e0a1a09164151b2c010b` | 7; see complete frozen ledger paths |
| [vercel/eve#4222](https://github.com/vercel/eve/pull/4222) | `ccb19ce8395097d07c32f04a9d3b75a7fc65700b` | 9; see complete frozen ledger paths |
| [vercel/eve#4392](https://github.com/vercel/eve/pull/4392) | `dd902e294f89a29c79a80ecd013e742c6736f4e9` | 48; see complete frozen ledger paths |
| [vercel/eve#4177](https://github.com/vercel/eve/pull/4177) | `4bef05e9de931f592fbf3eb79b7db625c2ed897c` | 207; see complete frozen ledger paths |
| [vercel/eve#4468](https://github.com/vercel/eve/pull/4468) | `ac6d499e60c6852f6126fc4bc54e79ec119fa657` | 2; see complete frozen ledger paths |
| [vercel/eve#4413](https://github.com/vercel/eve/pull/4413) | `b393469a5425953a5f872180f57a8bad524b2a8b` | 241; see complete frozen ledger paths |
| [vercel/eve#4418](https://github.com/vercel/eve/pull/4418) | `da273471d0fcd915038597afeb52cb2a66fd5ab2` | 106; see complete frozen ledger paths |
| [vercel/eve#4493](https://github.com/vercel/eve/pull/4493) | `dbfe2b2d3e4f65bf6b6c289fe87eacc4a016e586` | 1; see complete frozen ledger paths |
| [vercel/eve#4526](https://github.com/vercel/eve/pull/4526) | `3b69d6674a39b3d4e2bde89ee1a2a013f0b067ec` | 1; see complete frozen ledger paths |
| [vercel/eve#4534](https://github.com/vercel/eve/pull/4534) | `c2aff23a705270ea038274a602510b029c597f1e` | 1; see complete frozen ledger paths |
| [vercel/eve#4400](https://github.com/vercel/eve/pull/4400) | `8c55ea7c132f9a23829214bda48069d710da77fa` | 428; see complete frozen ledger paths |
| [vercel/eve#4439](https://github.com/vercel/eve/pull/4439) | `2cc43caed3745262eededfc4654736f73a69775f` | 41; see complete frozen ledger paths |
| [vercel/eve#4577](https://github.com/vercel/eve/pull/4577) | `44c8a9bca65d538bc165637246859df7f73f4819` | 32; see complete frozen ledger paths |
| [vercel/eve#4394](https://github.com/vercel/eve/pull/4394) | `89bd6256f2d3849b90796dc90b40998e6bd02169` | 35; see complete frozen ledger paths |
| [vercel/eve#4515](https://github.com/vercel/eve/pull/4515) | `9559de83b65e89c24172c2b9c1a80382033556aa` | 22; see complete frozen ledger paths |
| [vercel/eve#4160](https://github.com/vercel/eve/pull/4160) | `422b628a106f8afd788263206173032bf8dad7d3` | 38; see complete frozen ledger paths |
| [vercel/eve#4566](https://github.com/vercel/eve/pull/4566) | `1a8db93b3b5df5477b949d2531752e954b7e6318` | 53; see complete frozen ledger paths |
| [vercel/eve#4727](https://github.com/vercel/eve/pull/4727) | `b1ecb511fff3f3a57a05d30b189569f3f24040d0` | 62; see complete frozen ledger paths |
| [vercel/eve#4910](https://github.com/vercel/eve/pull/4910) | `c1b079ca1e4049110ea36237e3a44a6f55703890` | 54; see complete frozen ledger paths |
| [vercel/eve#5050](https://github.com/vercel/eve/pull/5050) | `522223eee4686ae9b472008e0f3b2f8eea4d7e1a` | 7; see complete frozen ledger paths |
| [vercel/eve#4845](https://github.com/vercel/eve/pull/4845) | `a50871f66df6568caae0f2fa5f451c56edc9265d` | 20; see complete frozen ledger paths |

## Validation

Validation binds the 24 exact IDs and merge SHAs to the frozen ledgers, verifies complete diff hashes/path sets, confirms no overlap with existing complete receipts, checks 15 complete inapplicable/nine partial pending entries and null Adam/release fields, and runs the existing deterministic upstream integrity checker. Only the two new documentation paths are written. All prior receipts, ledgers and watermarks remain unchanged. No build, model call, live state, credentials, provider dispatch or benchmark run is involved.


## Vendor reporting contacts

Full immutable review of AI SDK [#21676](https://github.com/vercel/ai/commit/33602bb4c6290fbef14fd8b179a35bec662e4835) and [#21677](https://github.com/vercel/ai/commit/b216a7d4c0c937b3f8165fa82a9fae9aac67e4e7) found only one-line edits to `.github/SECURITY.md`: Vercel changes its reporting-program URL, then adds its own disclosure email. These vendor destinations do not define Adam's private reporting ownership. The two contact-only rows are inapplicable; neither disposition excludes any runtime security behavior.

Chat [#964](https://github.com/vercel/chat/commit/208a5ec2062a213acc64eed878ecfcb9fcd5b4bd) and [#970](https://github.com/vercel/chat/commit/86b2fa4b97102d084100c463e3290c21f4675b4c) remain partial/pending after full primary-diff review. Their portable guidance distinguishes webhook authenticity from application authorization, bot access from user access, and review scope from bounty eligibility. Adam still needs its own reporting policy and reconciliation of generic adapter contribution examples with explicit published-package placeholders. Missing adapters, unsafe examples, and misleading security guidance are not exclusions. No reporting address or bounty promise is invented from the upstream policies.

This follow-up writes source evidence and two scoped dispositions only. It runs ledger integrity, without a build or live service change, and does not complete the broader tooling/security review.
