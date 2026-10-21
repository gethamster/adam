# Earlier Gateway has-filter source review

These exact source changes precede the conservative September 20 collection
boundary and are consumed by the first frozen version rows. They are audited
source dependencies, not new collection rows or completion claims for whole
version releases.

| Source commit | Original PR | Consuming frozen row | Full-diff SHA256 | Native client disposition |
| --- | --- | --- | --- | --- |
| `20dd00abba618d5a516e0fee40ccd3e18a2bd1fb` | [AI #21173](https://github.com/vercel/ai/commit/20dd00abba618d5a516e0fee40ccd3e18a2bd1fb) | `vercel/ai#21170` | `d9a5abbb21792b61be44107d5591f8fd0aa638fd906e46b4d8d9ef4bd5d5d001` | Source-complete adapted |
| `5f2d0789d231c0415cab8ffbd400d4f6467e427c` | [AI #21179](https://github.com/vercel/ai/commit/5f2d0789d231c0415cab8ffbd400d4f6467e427c) | `vercel/ai#21168` | `ea57591821589c9c2b38322555f052b3e529d6a301b0ec2143a1e7f350c55127` | Source-complete adapted |
| `d22c28b788a277b7ee478eaae78aba220ebfe06f` | [AI #21180](https://github.com/vercel/ai/commit/d22c28b788a277b7ee478eaae78aba220ebfe06f) | `vercel/ai#21169` | `e1cca155351ad9725c85d005c9d9b256e8966f50c054413b7f11d9d37a60af8a` | Source-complete adapted |

Each full four-file diff was read: package change note, provider guide, weather
stream/tool-loop example and provider options. The main delta widens a TypeScript
property; the v6/v5 backports additionally widen a runtime schema. The native client
validates and forwards reasoning/tool-use alongside all later frozen capability
conditions. Documentation's all-required/BYOK/system/no-eligible contract stays
service-owned; the client never weakens a filter or infers local eligibility.

The SDK's `/language-model` envelope is deliberately adapted to Vercel's separately
documented `/v1/chat/completions` extension. Explicit Vercel construction sends
`providerOptions.gateway.has` and request-scoped credentials together; generic
Gateways retain their original contract. Malformed fields/conflicts fail before
I/O. Source-derived HTTP error and privacy tests preserve failure/status/retry
behavior while excluding reflected credential material. No source SDK JavaScript
is vendored into the product.

Evidence is in `crates/adam-model/src/providers/gateway_options.rs`,
`crates/adam-model/src/providers/gateway.rs`, the narrow resolver selection in
`crates/adam-model/src/resolve.rs`, and
`crates/adam-model/tests/upstream_gateway_filtering.rs`. Two
`crates/adam-harness/tests/upstream_gateway_filtering.rs` journeys execute the
weather tool through public `run_model_step`, preserve the constraint through
serialized response-history recovery and the second actual HTTP request, and
verify one tool effect with no BYOK credential fields in saved history. Their RED
control uses the old generic wire; explicit Vercel construction makes both pass.
Model HTTP, identity/transport/budget controls and relevant prior regressions pass.
Independent OAuth-lane source/security review clears the implementation and final
harness fixture without running reviewer builds.

Implementation commit `688965c9254cb8503924813e31c75d838c155c58` binds this
source review and the frozen-dependency receipt. Publication remains unqualified
(`release:null`).
The broader version rows and typed incremental structured-object output remain
pending. These local fixtures establish native client behavior; they do not
establish remote credential availability, live Vercel eligibility or database/
process recovery. Consumer qualification and protected release remain with the
integration owner. No old private audit file, ledger item or watermark is changed.
