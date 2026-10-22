# OpenAI early-stream error review

The remaining frozen early-stream error corrections
[#21348](https://github.com/vercel/ai/commit/57256a0e136d37905ab44b5c8a4a57cdc58dbf43)
and [#22427](https://github.com/vercel/ai/commit/fde0b6c476b64be4031fe2d7b77c5abb298a4bb6) are adapted by unchanged qualified Adam 18 source. The
[receipt](receipts/openai-error-review-20261022.json) names their exact frozen
merge identities and leaves release fields null. The
[source report](openai-error-review-20261022.json) records all six source paths,
complete per-file and concatenated patch hashes, original additions/deletions,
four native blob hashes and the successful qualification evidence hashes.

The complete #21348 source delta adds an explicit `isRetryable` decision to the
existing early-stream API error constructor and changes the insufficient-quota
assertion from retryable to terminal. Native `before_output` retains the full
structured error frame and computes status 429 for the quota discriminator;
`ModelError::is_retryable` checks the exact quota code/type before considering
transient HTTP status. The actual native regression feeds an exhausted-quota
frame before output and asserts status 429 and nonretryability. The same test
also feeds failures after output and asserts they have no retryable API status.

The complete #22427 source delta makes a nested error code nullable/optional and
adds a `server_error`, `code:null`, `sequence_number:2` regression. The native
parser fixture feeds that exact shape through production `parse_responses_stream`,
observes the initial metadata part and then asserts API status 500, retryability
and the source message. It does not reject the valid nullable-code frame before
classification. The quota and post-output controls preserve terminal behavior.

Native `Result` stream errors adapt the source's early `doStream` promise
rejection, and metadata-only `StreamStart` is not provider output. The relevant
error classifier, Responses parser and regression file are byte-identical to
qualified source `95fde1aedb94ae28360b797cb08ec44f8d270bb5`. Both exact regression
executions pass in the successful qualified workspace log; the earlier failed
attempt is not used. No new tests, builds or live-provider calls were run.

These dispositions cover the two full source deltas. They do not certify the
whole OpenAI/Azure provider contract, unrelated schema validation or media/API
foundations, real-provider behavior, assembled consumers or publication. The
remaining broad provider review continues independently, and no collection,
review or shipping watermark advances.
