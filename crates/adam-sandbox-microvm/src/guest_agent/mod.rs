//! The guest-agent protocol: wire types ([`protocol`]), the connection-owning client
//! ([`client`]), and the request handler shared by the real `guest/` binary and the in-process
//! fake ([`server`]).

pub mod client;
pub mod protocol;
pub mod server;

pub use client::{GuestAgentClient, GuestConnector, GuestDuplex, InProcessGuestConnector};
pub use server::serve_connection;
