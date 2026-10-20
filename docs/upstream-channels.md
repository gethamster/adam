# Chat SDK and channel upstream receipts

The inventory below records all 69 Chat SDK PRs in the collector’s frozen September 20–October 20, 2026 window. A pending row has no completed behavioral disposition. This file does not establish whole-repository parity or release qualification.

The first native batch passed `cargo test -q -p adam-chat-adapter -p adam-channel-slack -p adam-channel-github -p adam-channel-chat --lib`: 26 adapter, 468 Slack, 85 GitHub, and 28 Chat channel tests. The catch-all tests failed to compile before the new method existed. No live vendor request or external release was performed.

## Chat SDK PRs

| Source | Disposition | Evidence or remaining work |
| --- | --- | --- |
| [#918](https://github.com/vercel/chat/pull/918) | pending | Current-message typing context and native send_twilio_typing_indicator WhatsApp/RCS Messaging v3 JSON calls are implemented. Automatic provider-adapter thread/history resolution remains pending. |
| [#921](https://github.com/vercel/chat/pull/921) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#923](https://github.com/vercel/chat/pull/923) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#949](https://github.com/vercel/chat/pull/949) | adapted | Native send_twilio_template sends approved Content SIDs and object/serialized-object variables with the existing phone-pair credentials and routing. Invalid variables fail before network; fixtures assert no plain Body field. |
| [#957](https://github.com/vercel/chat/pull/957) | implemented | Native Slack formatting preserves literal emphasis and code; contact links escape Markdown labels and destinations. Source `b37a550e35010c637c3ec5c845333ea612ccef92`. |
| [#959](https://github.com/vercel/chat/pull/959) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#960](https://github.com/vercel/chat/pull/960) | implemented | Native Slack formatting renders broadcast and labeled/unlabeled user-group mentions. Source `44423bdc9ca71f5447154c3494497baa5f939502`. |
| [#964](https://github.com/vercel/chat/pull/964) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#965](https://github.com/vercel/chat/pull/965) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#967](https://github.com/vercel/chat/pull/967) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#970](https://github.com/vercel/chat/pull/970) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#972](https://github.com/vercel/chat/pull/972) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#973](https://github.com/vercel/chat/pull/973) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#974](https://github.com/vercel/chat/pull/974) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#975](https://github.com/vercel/chat/pull/975) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#976](https://github.com/vercel/chat/pull/976) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#977](https://github.com/vercel/chat/pull/977) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#978](https://github.com/vercel/chat/pull/978) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#980](https://github.com/vercel/chat/pull/980) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#981](https://github.com/vercel/chat/pull/981) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#984](https://github.com/vercel/chat/pull/984) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#990](https://github.com/vercel/chat/pull/990) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#992](https://github.com/vercel/chat/pull/992) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#995](https://github.com/vercel/chat/pull/995) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#996](https://github.com/vercel/chat/pull/996) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#997](https://github.com/vercel/chat/pull/997) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#998](https://github.com/vercel/chat/pull/998) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#999](https://github.com/vercel/chat/pull/999) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1000](https://github.com/vercel/chat/pull/1000) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1005](https://github.com/vercel/chat/pull/1005) | pending | Native adam-chat-adapter-twitch implements signed EventSub challenge/message routing, Unicode-limited chat/whispers, replies, guarded delete, subscriptions, buffered streaming, OAuth refresh and optional encrypted durable token cache. Eight fixtures pass, including a RED→GREEN expired rotated-refresh-token cold-start regression. Dynamic token providers, user discovery, distributed refresh races, complete catalog/scaffolding and live Twitch qualification remain open. |
| [#1006](https://github.com/vercel/chat/pull/1006) | pending | Native adam-chat-adapter-gitlab implements authenticated public Note Hook routing, scoped discussions and writes, filtered paginated history, own-award reactions, multipart files and buffered streams. Nine fixtures pass. Reaction webhook delivery, complete catalog/scaffolding, broader API parity and live GitLab qualification remain open. |
| [#1008](https://github.com/vercel/chat/pull/1008) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1009](https://github.com/vercel/chat/pull/1009) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1010](https://github.com/vercel/chat/pull/1010) | adapted | Native Slack ButtonElement and LinkButtonElement carry optional visibleTo; rendering emits visible_to_user_ids only for nonempty lists. Display metadata does not authorize actions. |
| [#1011](https://github.com/vercel/chat/pull/1011) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1012](https://github.com/vercel/chat/pull/1012) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1013](https://github.com/vercel/chat/pull/1013) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1017](https://github.com/vercel/chat/pull/1017) | adapted | Native TeamsActivityBase::is_bot_sender recognizes bot roles case-insensitively, Teams 28: account IDs and self identity. Both default auth classification and dispatch use it; custom hooks still receive bot activity. RED routing fixture reproduced unwanted turn creation; all 91 Teams tests pass. |
| [#1019](https://github.com/vercel/chat/pull/1019) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1020](https://github.com/vercel/chat/pull/1020) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1022](https://github.com/vercel/chat/pull/1022) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1028](https://github.com/vercel/chat/pull/1028) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1030](https://github.com/vercel/chat/pull/1030) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1031](https://github.com/vercel/chat/pull/1031) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1032](https://github.com/vercel/chat/pull/1032) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1035](https://github.com/vercel/chat/pull/1035) | implemented | `Chat::on_any_new_message`; attachment-only, registration order and higher-priority routing regressions in `upstream_tests.rs`. |
| [#1037](https://github.com/vercel/chat/pull/1037) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1038](https://github.com/vercel/chat/pull/1038) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1039](https://github.com/vercel/chat/pull/1039) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1040](https://github.com/vercel/chat/pull/1040) | pending | Native card text guards implemented with UTF-16 limits, intact mrkdwn tokens and fences; stream message-ID aggregation and rotation task cleanup remain open. |
| [#1041](https://github.com/vercel/chat/pull/1041) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1042](https://github.com/vercel/chat/pull/1042) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1043](https://github.com/vercel/chat/pull/1043) | implemented | Optional fixed installation scope rejects signed foreign and malformed installation IDs before dispatch; configuration validates positive safe IDs. Source `0990f08754d1ebc27efc1fc8ccb2dc3ed729619c`. |
| [#1045](https://github.com/vercel/chat/pull/1045) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1046](https://github.com/vercel/chat/pull/1046) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1047](https://github.com/vercel/chat/pull/1047) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1050](https://github.com/vercel/chat/pull/1050) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1051](https://github.com/vercel/chat/pull/1051) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1052](https://github.com/vercel/chat/pull/1052) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1053](https://github.com/vercel/chat/pull/1053) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1054](https://github.com/vercel/chat/pull/1054) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1056](https://github.com/vercel/chat/pull/1056) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1059](https://github.com/vercel/chat/pull/1059) | adapted | Render-aware literal/code mention suppression is wired into native Slack webhook routing; Enterprise Grid tokens outside code still invoke. Legacy Eve payloads lacking tokens and blocks retain their explicit event signal. All 471 Slack tests passed. |
| [#1060](https://github.com/vercel/chat/pull/1060) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1061](https://github.com/vercel/chat/pull/1061) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1062](https://github.com/vercel/chat/pull/1062) | adapted | Native Slack channel prefers supported rendered layout bodies over notification fallback regardless of length, retaining its existing richer actions/image extraction. Unknown blocks retain fallback. Source `48bb9052a37eef462cdd86bf2906dfc1bed2ffc5`. |
| [#1064](https://github.com/vercel/chat/pull/1064) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1066](https://github.com/vercel/chat/pull/1066) | pending | Source metadata collected; full behavioral reconciliation remains open. |
| [#1067](https://github.com/vercel/chat/pull/1067) | pending | Source metadata collected; full behavioral reconciliation remains open. |

## Native follow-up validation

The follow-up Slack suite passed 475 tests, including rendered mention evidence, UTF-16 card limits, intact links/entities and code fences, and opt-in button visibility. Typing/template fixtures passed as part of 64 native Twilio tests. The new GitLab crate passed nine HTTP/parser/signature tests; no live GitLab installation was used.

The next shared streaming batch passed 29 Chat channel tests and nine GitLab tests. `ChatAdapter::streams_with_edits` keeps buffered-only providers from publishing partial anchors or attempting edits; a regression confirms only the canonical completed answer posts. The Twitch suite passed eight signature, scope, delivery, streaming and encrypted-token recovery tests. All four affected crates passed all-target Clippy with warnings denied. Twitch's modern HMAC path bounds both past and future clock skew; its adapter configuration requires an explicit numeric bot ID and username. These native adaptations do not claim complete upstream adapter or live-provider qualification.

## Eve channel receipts

Eve #4846 (`a1c18f5cc313065eebee85308f2dc68ce51fe91a`) is adapted in native Teams. Shared cards contain an Action.Execute reveal button with attempt and thread references, never the authorization URL, code or instructions. A signed Teams invoke is authenticated through the existing input-response hook, then reads the owning durable session's recent events and compares the exact pending attempt's trusted principal. Other users, completed attempts, wrong attempt IDs and legacy events missing principal identity cannot reveal a challenge. Credentials supplied in button data are ignored. Personal conversations retain direct sign-in cards and completion updates. The shared-card leak fixture failed before the change; 91 Teams tests and all-target Clippy pass afterward. Protocol principalId is backward compatible; trusted runtime emission is coordinated with the runtime owner and remains a qualification dependency. No live Teams tenant was used.

## Review-driven qualification fixes

The next batch passes 92 Teams, ten GitLab and ten Twitch tests, plus all-target Clippy with warnings denied. These checks close three concrete review findings, with GitLab confidentiality and Twitch duplicate regressions observed failing before implementation:

- GitLab note and history helpers re-read parent visibility before exposing ordinary notes from privileged tokens. The deprecated per-note confidential/internal flags do not establish parent issue visibility. Individual note and award operations use the parent notes endpoint even for discussion addresses.
- Twitch verifies the signed subscription's bot and broadcaster conditions. Its owning state adapter atomically claims a delivery ID under the issuer/client/bot installation key; completed retries return 200, while processing, failed or unknown outcomes return 503 without redispatch. Receipts persist until the host reconciles them. The host-only reconciliation method requires fencing the earlier worker and determining whether effects completed or no effects occurred before acknowledging or permitting retry. Automated unknown-outcome reconciliation, receipt retention cleanup and live provider qualification remain open.
- Teams reveal compares principalId plus principalIdentity (authenticator, issuer, principal type and ID). Attributes are excluded. Legacy events without the full identity cannot reveal credentials. It consumes Runtime::get_event_snapshot rather than deriving event counts from byte-chunk tail indices or waiting for live-stream EOF. The additive runtime method defaults to an unsupported error, which fails closed. A fixture with a nonterminating live stream and a finite snapshot returns a reveal promptly. Production bounded-byte snapshot decoding, split/coalesced NDJSON recovery and trusted identity captured at challenge mint are dependencies owned by the runtime and connection lanes; #4846 is not end-to-end qualified until those pass.

Eve #5038 (`dd8c231f328d3e56477ca1c4555ab6e54fbd7558`) remains pending, with native quoted-reply context now wired through Linq and Photon dispatch. Photon extracts webhook previews and nested gateway reply/group text; Linq preserves the reply target even when lookup is unavailable. Shared lookup has a three-second deadline and rejects mismatched message/thread identities; the GitLab adapter exposes its already-scoped note lookup through the new optional trait method. Context formatting neutralizes its own delimiter tags in all untrusted fields and truncates without splitting Unicode scalars. Channel fixtures assert the original reply and context reach the model, and the lookup fixture rejects foreign scope and a stalled provider. Fresh isolated suites passed 32 Chat, 12 Linq and 15 Photon tests. Actual vendor wire normalization, Linq by-ID HTTP lookup and provider qualification remain open.

The earlier-omission audit retrieved official `@linqapp/chat-sdk-adapter@0.5.1`, `@linqapp/sdk@0.47.1` and `@photon-ai/chat-adapter-imessage@3.2.0` tarballs, verifying their SHA-512 integrity against the frozen Eve lockfile. Their real webhook/API shapes differ from the original native adapters' explicitly reconstructed flat-payload and v1 REST clients. That is an implementation gap, not an exclusion or a tested parity claim. The audited JavaScript is reference material only; Adam executes native Rust.

The first vendor-contract correction adds native Standard Webhooks verification for Linq (`webhook-id`, `webhook-timestamp`, `webhook-signature`) and Spectrum v0 verification for Photon (`x-spectrum-timestamp`, `x-spectrum-signature`). Both bind exact request bytes and reject past or future clock skew beyond five minutes. Secret-backed channel defaults now use those protocols and resolve rotated secrets per request. The original public body-only HmacWebhookVerifier types remain available for explicitly configured legacy forwarding contracts; they are not direct-provider qualification evidence. Low-level adapters without configured verification now reject before parsing or dispatch instead of implicitly trusting requests. Source-derived signature tests failed before the new verifier APIs existed, then passed with tampered-body and clock-window controls. Fresh suites passed eight Linq adapter, seven Photon adapter, 12 Linq channel and 15 Photon channel tests; all-target Clippy passed. Actual provider envelope and outbound API ports are still pending.
