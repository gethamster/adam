//! Port of eve's `public/channels/eve.test.ts`: the native eve HTTP channel's routes, request
//! parsing, upload policy, auth walk, controls, stream cursor, and forwarded principals. Each
//! test's doc comment quotes the eve title it ports.

mod controls;
mod create;
mod events;
mod forwarded;
mod on_message;
mod session_routes;
mod stream;
mod support;
