//! Branch-scoped Run feedback and preview records. The caller supplies authenticated
//! project grants; no request body is trusted to name its own actor.

pub mod auth;
pub mod browser_auth;
pub mod horde;
pub mod http;
pub mod local_auth;
pub mod reconcile;
pub mod service_auth;
pub mod setup_only;
pub mod store;

pub use auth::{Action, Authorizer, Principal};
pub use horde::{HordeClient, HordeError};
pub use http::{RunApi, router};
pub use store::{
    AcceptanceInput, AcceptanceProof, AcceptanceRecord, CreateRun, EventPage, Feedback,
    FeedbackInput, HeadUpdate, Preview, PreviewFailure, PreviewInput, ReleaseClosure, Run,
    RunError, RunEvent, RunScope, RunStore, ValidationInput, sign_acceptance_payload,
};

pub mod browser_delivery;
pub mod observations;

mod promotion;
