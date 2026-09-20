//! SSRF guard ranges (`shared/network-address.ts`); the implementation lives in `adam-protocol`
//! so channel crates can share it without depending on the tool runtime.

pub use adam_protocol::network_address::*;
