# OpenAI early-stream error review

The full frozen error corrections
[#21348](https://github.com/vercel/ai/commit/57256a0e136d37905ab44b5c8a4a57cdc58dbf43)
and [#22427](https://github.com/vercel/ai/commit/fde0b6c476b64be4031fe2d7b77c5abb298a4bb6)
are covered by the native parser and focused regressions recorded in the
[receipt](receipts/openai-error-review-20261022.json). Release fields remain
null. The [source report](openai-error-review-20261022.json) records all six
source paths, exact patch hashes, the immutable complete classifier helper,
native code/test bindings and actual qualification evidence hashes.

The complete #21348 delta adds an explicit retryability decision to an existing
early-stream API error constructor and changes exhausted quota from retryable
to terminal. Reviewing the full immutable helper exposed native prerequisites
beyond that quota example: integer-valued JSON numbers such as `400.0` must be
accepted; numeric strings must contain exactly three ASCII digits; and a
`response.failed` frame uses the literal `response.failed` discriminator rather
than its nested error's type. Invalid messages use the helper's status-500
fallback. JavaScript's object check also lets a nested error array shadow the
parent, so such an array cannot make a parent status code authoritative.

The native shared parser now follows those rules. Status and retryability use
the same normalized fields; exact quota equality is case-sensitive while
status discriminator substring matching is case-insensitive and ordered.
The full raw frame remains available, and the printable body stays bounded to
1000 characters. Existing native `Result` stream errors adapt the source's
early `doStream` rejection. Initial metadata is not provider output; failures
after real output remain terminal.

The regression matrix first failed against unchanged production on `400.0`
(actual 500, expected 400). A second test-first control failed on a nested
error array with parent code 401 (actual 401, expected fallback 500). The matrix
covers all 200 HTTP error statuses as integer-valued numbers, floats and
three-digit strings, malformed representations, each discriminator family and
precedence, exact/case/prefix quota controls, normalized `response.failed`,
invalid-message fallback, raw-data retention and bounded bodies. Public
`ModelError` controls separately preserve status-based HTTP retryability when
an HTTP response contains a malformed stream-like envelope.

The complete #22427 delta permits omitted/null nested error codes and adds a
`server_error`, `code:null`, `sequence_number:2` regression. The actual native
fixture sends that shape through production `parse_responses_stream`, observes
the initial metadata part, then asserts status 500, retryability and the exact
source message. Quota and post-output controls remain terminal. Owned JSON
parsing and native `Result` items adapt the source Zod/promise representation.

The final six-test target passes in ordinary and instrumented profiles, and
all-target Clippy passes with warnings denied. The exact final classifier has
85/88 executable lines and 12/12 functions covered using its retained current
test object and only its own final profiles. No branch or whole-workspace
coverage claim is made. The source report distinguishes this fresh focused
qualification from previous qualified Adam 18 evidence for the unchanged
nullable assertion. It does not claim the repaired classifier was already correct or
unchanged in 18. Actual command exits, test output, source hashes and the
retained instrumented test object/profile establish the focused result; no
live provider call, credential action or new target directory is used.

These dispositions cover the two complete source deltas. They do not certify
the broader OpenAI/Azure provider contract, unrelated validation or media/API
foundations, real-provider behavior, assembled consumers or publication. The
integrating owner retains final workspace and release qualification. No frozen
collection, queue or review/shipping watermark advances.
