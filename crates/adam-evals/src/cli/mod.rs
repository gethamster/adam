//! The `adam eval` command's behaviour (`evals/cli/*`).
//!
//! `adam-cli` owns the clap surface and calls [`eval::run`]; everything the command does lives
//! here.

pub mod eval;
pub mod eval_client;
pub mod filter;

pub use eval::{RunOptions, RunOutcome, run};
pub use eval_client::{create_eval_client, resolve_eval_client_options};
pub use filter::filter_evals_by_tags;
#[cfg(test)]
mod eval_eve_ports;
