//! Port of eve's `public/channels/eve.test.ts`: the native eve HTTP channel's routes, request
//! parsing, upload policy, auth walk, controls, stream cursor, and forwarded principals. Each
//! test's doc comment quotes the eve title it ports.

mod attachment_markers;
mod controls;
mod create;
mod descendants;
mod events;
mod forwarded;
mod host_context;
mod info_access;
mod on_message;
mod run_stream_channel;
mod session_routes;
mod stream;
mod subagent_stream;
mod support;

mod ownership;

mod workflow_answers;
