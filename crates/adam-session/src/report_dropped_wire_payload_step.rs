//! Reporting an undecodable wire payload (`execution/report-dropped-wire-payload-step.ts`).
//!
//! A payload that cannot be decoded is dropped, never retried: retrying an unparseable value can
//! only fail again. The drop is reported so the deployment mismatch that produced it is visible.

/// Records one dropped payload.
pub fn report_dropped_wire_payload(family: &str, detail: &str) {
    tracing::error!(family, detail, "dropped an undecodable wire payload");
}
