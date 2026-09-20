//! Dataset loaders for eval files (`evals/loaders/*`).

pub mod json;
pub mod yaml;

pub use json::load_json;
pub use yaml::load_yaml;
