# Browser chat checks

These tests load the production WASM bundle in headless Chromium against a local HTTP server. Authentication, session grants, Eve messages, and streams are mocked. The browser blocks requests outside that local origin, so the tests never contact Google or an agent provider.

Build the bundle before running tests:

```sh
rustup target add wasm32-unknown-unknown
cargo install trunk --version 0.21.14 --locked
cd crates/adam-web
NO_COLOR=true trunk build --release --locked --public-url /assets/
cd tests/browser
npm ci
npx playwright install chromium
npm test
```

To check the native host mounting as well, build branch-agent after the web bundle, then run the smoke test from the repository root:

```sh
cargo build --locked -p branch-agent
node crates/adam-web/tests/browser/native_host_smoke.mjs
```

The smoke test starts the real host with an in-memory workflow store and a local Runs mock, checks its root and session pages and embedded assets, and boots chat in Chromium. It supplies a fake HTTPS public-origin setting for configuration validation; it never authenticates with Google.

The `adam-browser-auth` marker may set a public `data-login-method` hint: `local-token` labels the login link “Sign in to this installation”, and `google-oidc` labels it “Sign in with Google”. Unknown or absent hints use “Sign in”. This hint selects fixed display copy only; it does not configure authentication or carry credentials. Branch-agent derives it from the same local-mode setting as its existing login route.

The framework's default HTML opens anonymous chat. The branch-agent host adds the `adam-browser-auth` marker to its embedded shell, which enables login, logout, and session checks. Hosts with the browser delivery API also show authorized project selection and a Run panel alongside chat. Project selection locks to the server-owned conversation association. Hosts without that API retain the existing authenticated chat.

Eve requests, feedback, acceptance, release, and logout remain on the current origin. The browser uses its HttpOnly cookie and fetches the current CSRF token from `/auth/session` before each operation; provider credentials never enter the UI. Private loopback previews open only after the server grants their exact configured origin.

The shell checks the session on focus and every 30 seconds. An expired or unavailable session detaches the local stream and removes the workspace until authentication can be checked again. Durable server work continues unless the person explicitly cancels it. Requests are saved before dispatch; an explicit retry uses the same identity and payload. Reload reconciles pending review operations with server receipts. Requests are never automatically replayed after login. Existing `/s/<sessionId>` links resume their stream and project association; another person's session remains an access error for a signed-in user.

The delivery browser tests use actual compiled WASM with fixture project grants, model tool events, Run checkpoints, and asynchronous operation receipts. They cover separate acceptance and release, stale previews, feedback revisions, pipeline holds, lost responses, reload, session expiry, and browser storage failures. These fixtures prove UI behavior; fresh live model delivery evidence is recorded separately by System acceptance.

Production requires a HTTPS public origin and the existing Google browser-login configuration. Tests prove the browser contract against mocks; they do not establish a live Google login or a public deployment.
