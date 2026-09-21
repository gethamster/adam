//! Firecracker process/API layer: spawning the VM ([`process`]), driving its Unix-socket REST API
//! ([`client`]), and the request/response wire types ([`types`]).

pub mod client;
pub mod process;
pub mod types;
pub mod vsock;

pub use client::{FirecrackerApiError, FirecrackerClient};
pub use process::FirecrackerProcess;
pub use vsock::FirecrackerVsockConnector;
