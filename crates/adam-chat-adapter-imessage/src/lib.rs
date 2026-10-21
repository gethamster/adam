//! Native Photon/Spectrum adapter, based on the integrity-verified Photon 3.2.0,
//! Spectrum 10.0.0 and advanced-imessage 1.0.0 provider contracts.

pub mod adapter;
pub mod client;
mod format;
mod provider;
mod spectrum_transport;
mod spectrum_wire;
pub mod verify;

pub use adapter::*;
pub use client::*;
pub use verify::*;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
#[cfg(test)]
mod transport_tests;
#[cfg(test)]
mod wire_tests;
