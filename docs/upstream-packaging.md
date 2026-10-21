# Upstream npm packaging source evidence

This bounded review uses the existing frozen ledgers: AI `4022ccf683bbfd7795f79fc7e4aa0716d83f80dc`, Eve `8aba0f6a6ee3c719bd4465e5849b9a53011c126a`, interval September 20 through October 20, 2026 at `22:37:13Z`. It does not move collection cutoffs, alter existing receipts, implement behavior or certify a release.

Metadata selection found 96 AI and 40 Eve rows titled `Version Packages`. That is an inventory, not completed review. This first batch fully reads 16 such rows and 19 narrowly selected release/Changesets entries. The receipt records 34 packaging-only exclusions and keeps one real dependency-activation change pending. Every other row remains governed by its own ledger/receipt; no whole-backlog completion is claimed.

## Review boundary

Each immutable merge delta was read in full, including tests, workflow permissions, package metadata and removed changesets. Reproduction uses `git diff --no-ext-diff --binary --full-index SOURCE^1 SOURCE`; the table binds its exact bytes with SHA-256 and line count. Actual Git file paths were compared with the complete ledger file list. There were no omitted binary patches or truncated review inputs. For the metadata-only version rows, parsed package JSON before/after objects differ exclusively in `version`; changelog dependency notices do not themselves change dependency ranges.

The exclusion is npm/Vercel release infrastructure or version bookkeeping, never a missing Rust provider/adapter. Adam already owns native tag/version checks in `xtask/src/release.rs` and native CLI publication in `.github/workflows/release.yml`; these receipts do not relax that workflow, repository protections, SLSA verification, System shipping gates or immutable artifact identity. No upstream JavaScript was executed. No build, model call, credential read or live operation was performed.

## Reviewed source deltas

| Source | Immutable merge SHA | Full diff SHA-256 | Lines / files | Bounded disposition |
|---|---|---|---|---|
| [vercel/ai#21261](https://github.com/vercel/ai/pull/21261) | `bbcd297fcbdf275e64c2d8772b7d93ee3c624c9f` | `6304250d446143ff0ae76decf91eeacf516786bea0803bcb59d2d0d2c61d5229` | 39 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#21262](https://github.com/vercel/ai/pull/21262) | `2cc60edf831d02f389e19f833cede1b0cbc94395` | `d22907ac3b589231d4d4ecab0522941d4cb3f6173ecace5c69b5ad3761df03b2` | 39 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#21922](https://github.com/vercel/ai/pull/21922) | `7955520cd1db50cda289be9bb810ca1f89460546` | `08399108c19fdd96586af235bf3aabd31c4853bcf5dfc0b8fcdc5c57584f597f` | 155 / 11 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#21932](https://github.com/vercel/ai/pull/21932) | `63eecd18c8fe25b921021666fbaf1d9f43081f6d` | `633366ee452a6e9fbec681e3d792b4d64695f20542149c4fe25d436ca9ed0be9` | 194 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#21933](https://github.com/vercel/ai/pull/21933) | `4a8a961e190de7fbea69fea553b0c0163696fc5d` | `9a481406e8a1b3f0e11faf4b7c37a539a1ec85f41c787b13f2afde519b448a2e` | 194 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#21934](https://github.com/vercel/ai/pull/21934) | `354068e8cc26d3e73ac46f0388eb6535ebd30c63` | `c0489b7a51131a26ce63d455c158fb6de484eb6a92099c89244ded7be3783a75` | 194 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#21976](https://github.com/vercel/ai/pull/21976) | `7ee80c045632e5ef28d9784f815098d39d213e41` | `8cc4f7c1c44cb6ded95d53b6496bb1a6cb1dd47e4b092f752b433c9e012c857a` | 61 / 2 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22078](https://github.com/vercel/ai/pull/22078) | `3a1072d9b0e799e9005ae75970d1e38d3506a549` | `3c8702ef81a90af7f02cbe3700b5bac3a8bfe88a315e9ea857fe911f6f46e20b` | 78 / 6 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22066](https://github.com/vercel/ai/pull/22066) | `3daaac06021000d76bc6b294b8dcc057e5f90205` | `0bc01dc874eeb7931f985f9ab76617a790d9081a1bf8ab0a2378dbd1383fdf17` | 178 / 4 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22189](https://github.com/vercel/ai/pull/22189) | `7e3af92c5e60c3f897ba13cca5e48a2513c923a1` | `382530b95c4e06b668a56fbf10cd136bacf8df356d0a2a043f41978fe943ceea` | 112 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22188](https://github.com/vercel/ai/pull/22188) | `7dd820dbf1cf8a780b7e23a41dba4a20e30e3d25` | `f3f4e5d3b2f3ebd30262f5f5ebf55ef0d222ae899e154edd5e3568e7bbd3419e` | 112 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22231](https://github.com/vercel/ai/pull/22231) | `1efa99158bd0dcb6139ccb6250178adca5944bfb` | `5dae3f305754b18e53fb12c8b8425cf9cf58ec16f40e9ca0defdb61e94a47ecd` | 12 / 1 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22232](https://github.com/vercel/ai/pull/22232) | `e4ae677a977a403509cd86e4b784888f4e2f8028` | `45c927f1c9fcda6db0ba46407cb93837c8ef66a5e692b2480eef80921960be00` | 12 / 1 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22230](https://github.com/vercel/ai/pull/22230) | `2a3cfb77fb84ba0bcd5d865613bcef1472dff4bd` | `9c73fe2a209dc828292c8ff5ce5557984e556757d408b256b7b478f0951e9b6d` | 18 / 1 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22234](https://github.com/vercel/ai/pull/22234) | `eaf8f6b3dc0540fd51888ee07a038a65793e3634` | `ccbe7f64387ba8678c6885e2efaf3aa3709c0cdcf3236490b0cc94f420f66685` | 13 / 1 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22235](https://github.com/vercel/ai/pull/22235) | `2136d29c3bbe375ae80ab71a63bfcc05020f9dc9` | `2c711f93a3e1f8575a90d8c5deebde38c934185ed421a908827adee50f2690e4` | 13 / 1 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22236](https://github.com/vercel/ai/pull/22236) | `318bc206a97ac5da55cd91d0805bb7651fd8f5fb` | `97fa7dc0ec9021d4117293a2ce9b3cb79d6a44c5e7aea2638e3305119f3d7eff` | 13 / 1 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22246](https://github.com/vercel/ai/pull/22246) | `fb1f6b09a543851823990f93da34c8c6fb3b03c8` | `a8deb58c076d08e0b2be3c36e37e8d5141949a931de270cc990487cef3868c9a` | 137 / 3 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22243](https://github.com/vercel/ai/pull/22243) | `c5815174a13847f7ac19cda126c819353cb71989` | `368fcf3fba99cd8bb69e66799d0adee8845237672794fe899ffe54a6a47864f2` | 53 / 2 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22245](https://github.com/vercel/ai/pull/22245) | `51da57b5d786995c93a2660449c5295a34041612` | `2c7588d99cdfac639f83f6947d529d4d5dcd974e2c1a9591c36fb738e105e139` | 50 / 2 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22244](https://github.com/vercel/ai/pull/22244) | `14916c778be77efa57382095711198609f0de55d` | `ef27cd93f9ad2d8e2f1eb4508136922da4c402a8d0f0782520e3c4d62d66e443` | 50 / 2 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22273](https://github.com/vercel/ai/pull/22273) | `974af09d31f8fcfe441c52535209f8c917c55e3b` | `3b31f73487569a25c08b24d23ee696683f342905fe70cb509172c05f30a4d703` | 68 / 5 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#22252](https://github.com/vercel/ai/pull/22252) | `1fae647ff9f44cf2ec030634314530c5a027c99f` | `5dba03e1e22e1d63eb27e56a8dab21a4c6b139988dc29895ee98ae79655b203b` | 151 / 10 | pending: example dependency activation |
| [vercel/ai#23372](https://github.com/vercel/ai/pull/23372) | `46a5d9788bc75ff1236b8e3475d0067d1ef98892` | `ca8b7d4eb06717864dc3eac25b355fd89d3348a966a0dd37b3dddaae7a1060bf` | 68 / 5 | inapplicable: npm/Vercel packaging only |
| [vercel/ai#23414](https://github.com/vercel/ai/pull/23414) | `ffcd52f0ec6939d57ba3f80dd1608e2840b30b57` | `37a7c79107b20b13524673fb73f166898d87009f0cbfe0e9228b9011c0286f15` | 146 / 11 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#3599](https://github.com/vercel/eve/pull/3599) | `44e39a3945690f248f49c500b5f45ecb62f9266d` | `1aef997f528495469aa61d4c0a6d71bf3370dc298b41d57384eb4f774eaa96b2` | 142 / 5 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#3737](https://github.com/vercel/eve/pull/3737) | `77fbc693279ef02877ab1606cf2ca6fa35f95c83` | `0e390b138803316120d0a0ff3f1fe4c0c1fa846fafb13f52ca892555c729e683` | 63 / 5 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#3770](https://github.com/vercel/eve/pull/3770) | `205413b5cf049faef3ab50ec109ec28a51de9b01` | `ad5a2d7acdb32d04dab42ce87361687e60e1dfc9bab849945a32b004d8c3f3ba` | 87 / 7 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#3868](https://github.com/vercel/eve/pull/3868) | `bf1fed8539a32dde3b4d51cf77b5f6cc429436c9` | `f290d4c80cae6ab2fbe0aede989e84171bd1962e0f2e9a02fa431cb321dbe696` | 75 / 6 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#3870](https://github.com/vercel/eve/pull/3870) | `04fa5b9d9b4f8d1aaef2df485c68a5b135e29b74` | `39e177fba9a2ad2ea370cef19a1ebb15838642fe60c227349bae46561ba9781a` | 87 / 7 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#4308](https://github.com/vercel/eve/pull/4308) | `6ea109ffd963dd1c23cb8a2ad9bf6795434ea42d` | `17ada5a375ee50042ef552751e2518f426a94ba0337a92ec595c0bfbff819307` | 84 / 6 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#4355](https://github.com/vercel/eve/pull/4355) | `143fe5717aa8a77d64185c00d1dbb363f307882f` | `5c71458c4e1240cd54c9608976abf8d942129555492113325062bef20565667a` | 51 / 4 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#4436](https://github.com/vercel/eve/pull/4436) | `3cb71dfff9b32f79da7876d9964313193cce34ca` | `7fbbf7fd5ba4986a6bc80728658644e1037790aee1277d8409b1bbe7d731a94a` | 51 / 4 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#4573](https://github.com/vercel/eve/pull/4573) | `ea80c4b743fd2cb46bd2f00a7c249cb24fc88e89` | `f507641f99083561e12ed7cde929976ab8aca15546ab10ff93d39edff9a3e148` | 24 / 1 | inapplicable: npm/Vercel packaging only |
| [vercel/eve#4642](https://github.com/vercel/eve/pull/4642) | `d72c98a30a693df56d6d7fbbe8a1a32ecde7b6aa` | `e0d181383a874182faeb3dbf6b80cf79fff1c46ae3cf9becc149f3e5a5e0b15e` | 39 / 3 | inapplicable: npm/Vercel packaging only |


## Exact packaging effects

- AI #21932/#21933/#21934: npm propagation polling and PR/issue warning comments, composite notification action; release publishing waits remain distinct from user-facing agent behavior.

- AI #22066/#22188/#22189: successful-release notification workflow, pinned release revision and artifact handoff; main additionally carries snapshot package metadata.

- AI #22230/#22231/#22232: include the hidden notification directory in artifact uploads.

- AI #22234/#22235/#22236: restore the pinned Changesets npm release action.

- AI #22243/#22244/#22245: relocate npm SLSA provenance uploads to the notification workflow with its required write permission. This is not a waiver of Adam artifact provenance checks.

- AI #21976/#22246: scope only the upstream npm Changesets checker to package production code; mixed-source and directory-boundary tests remain.

- Eve #3599: pkg.eve.dev Vercel PR tarball hosting accepts current same-repository stacked PRs; stale/closed/fork guards remain. Eve #4573 only documents npm/pnpm artifact URLs and immutable full-SHA cache avoidance. Neither entry concerns `task.started` or session publication.


## Announced behavior stays on its source rows

These are exact changelog-commit references resolved to unique frozen ledger rows, not behavioral parity findings. This review does not assign those rows a disposition or infer their implementation from a published npm version. The version-only exclusions below close only their own no-code release delta.

| Version row | Announced source commits and independently tracked behavior |
|---|---|
| vercel/ai#21261 | [vercel/ai#21259](https://github.com/vercel/ai/pull/21259) (`1f0e0af04eb4a259b6969a12918c23d178483852`) |
| vercel/ai#21262 | [vercel/ai#21258](https://github.com/vercel/ai/pull/21258) (`3e59b313809e863277b9a12aad4c1a17a0ec9ba7`) |
| vercel/ai#21922 | [vercel/ai#21826](https://github.com/vercel/ai/pull/21826) (`58030b5b588384449d236ad52c40390e7e2f1fa4`) |
| vercel/ai#22078 | [vercel/ai#22094](https://github.com/vercel/ai/pull/22094) (`35347c338dbd0dfa2a623cba092341d3d320999a`); [vercel/ai#22019](https://github.com/vercel/ai/pull/22019) (`d9e04cbbfc928a352c9ca14ca6834abcab4d8bef`) |
| vercel/ai#22273 | [vercel/ai#22270](https://github.com/vercel/ai/pull/22270) (`83ce55ad8a41d0db9bef002233150b552d016c09`) |
| vercel/ai#22252 | [vercel/ai#22267](https://github.com/vercel/ai/pull/22267) (`e5924599358aba6cf36b116f7a882104d96f6457`); [vercel/ai#22249](https://github.com/vercel/ai/pull/22249) (`ff05827d59959839b42076574624b27fc64f9605`) |
| vercel/ai#23372 | [vercel/ai#23371](https://github.com/vercel/ai/pull/23371) (`5111e989c1053f64a83e615043d5d2d2e8a61ca1`) |
| vercel/ai#23414 | [vercel/ai#14227](https://github.com/vercel/ai/pull/14227) (`4cb3dec83c27850e96f5955f4504b4ee27dabca9`); [vercel/ai#23410](https://github.com/vercel/ai/pull/23410) (`66c7df26403b6b026fb8ed7bb05833d379e0a145`); [vercel/ai#23362](https://github.com/vercel/ai/pull/23362) (`a0cd44215ea3500fe1e8bd872398578b920aa434`) |
| vercel/eve#3737 | [vercel/eve#3734](https://github.com/vercel/eve/pull/3734) (`306f2ce2fdc9b6126cd03b2e9c11313b66fd902b`); [vercel/eve#3751](https://github.com/vercel/eve/pull/3751) (`8565550b7a547495cfcbfa1c0f22a0f488319503`); [vercel/eve#3733](https://github.com/vercel/eve/pull/3733) (`fdf136461d13aedc40fba75230ad75f91bf0516a`) |
| vercel/eve#3770 | [vercel/eve#3605](https://github.com/vercel/eve/pull/3605) (`0aad786e7b780d0a6896e2353d85ceb8a6d1fa3b`); [vercel/eve#3697](https://github.com/vercel/eve/pull/3697) (`15ad358c7b1f470eb3c9b36a53bf9140eb4f3191`); [vercel/eve#3775](https://github.com/vercel/eve/pull/3775) (`e148d8fd04641c5582b7f4989f00dc98382b79c1`); [vercel/eve#3709](https://github.com/vercel/eve/pull/3709) (`faab7139a8a9eae7adc3559f4f0fb275221772a8`) |
| vercel/eve#3868 | [vercel/eve#3851](https://github.com/vercel/eve/pull/3851) (`16e2913cf6c613274d3238df9e2a6dd324929192`); [vercel/eve#3865](https://github.com/vercel/eve/pull/3865) (`8cac212f225765887522087b9ee1ede956544d1e`); [vercel/eve#3861](https://github.com/vercel/eve/pull/3861) (`aaea9b6b768fd166902eb4463466b7bd26ef9c59`) |
| vercel/eve#3870 | [vercel/eve#3869](https://github.com/vercel/eve/pull/3869) (`03d1f42101f9d8feb752366fea393623cbaed80f`); [vercel/eve#3874](https://github.com/vercel/eve/pull/3874) (`213ba9be3dcbfd4dc5cc345bc74f3939a05f2785`); [vercel/eve#3873](https://github.com/vercel/eve/pull/3873) (`a6ae201c30a5071d40f045bca11989d0fdcb74c7`) |
| vercel/eve#4308 | [vercel/eve#4300](https://github.com/vercel/eve/pull/4300) (`8582a3661cacb5b089eeab754d3dc1928ea208e1`); [vercel/eve#4309](https://github.com/vercel/eve/pull/4309) (`de6b7e1c5ee9b990838d2ceed3a0ad30c27d60b9`) |
| vercel/eve#4355 | [vercel/eve#4265](https://github.com/vercel/eve/pull/4265) (`52ebf7df2cdf398276eb150c681c1ab7dd48ef4a`); [vercel/eve#3403](https://github.com/vercel/eve/pull/3403) (`76e907927057b2212079822983161d68c1d6b7f8`) |
| vercel/eve#4436 | [vercel/eve#4415](https://github.com/vercel/eve/pull/4415) (`c230e94e54d6cc591c168d24aabbe07832cae494`); [vercel/eve#4438](https://github.com/vercel/eve/pull/4438) (`e3c509fb6e17aa88dc89c63819b243647333a45c`) |
| vercel/eve#4642 | [vercel/eve#4639](https://github.com/vercel/eve/pull/4639) (`592f77307406a85212c1acec0ed57bb170b9d2a9`) |


AI #22252 remains **pending** because its example package and pnpm lock actually activate newer Bedrock and MCP versions. Its exact changes are `4.0.192 → 4.0.193` and `1.0.91 → 1.0.92`. Source rows #22267 and #22249 retain ownership of non-ASCII SigV4 handling and repeated-slash OAuth authorization-server validation. There is no blanket dependency-update exclusion.


## Remaining review

The other 120 `Version Packages` rows have only been selected from metadata here, not source-reviewed or disposed. Other CI/build/package changes also remain open, including harness dependency upgrades, Eve build/typecheck provisioning, bundled identity, authored-module publication, published tracing APIs, and AI tsdown configuration. A packaging-looking title cannot exclude portable build, discovery, tool, model or security behavior. Backport labels confer no duplicate disposition in this batch; all listed deltas were read individually.
