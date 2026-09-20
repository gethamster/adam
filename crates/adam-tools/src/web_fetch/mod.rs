//! SSRF-safe HTTPS fetching for the `web_fetch` tool (`execution/web-fetch/*`).

pub mod execute;
pub mod request;

pub use execute::*;
pub use request::*;
