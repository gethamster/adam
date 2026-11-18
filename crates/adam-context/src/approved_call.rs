//! Private call-owned approval binding; never deserialized from authored or protocol data.
use adam_definitions::approved_call::ApprovedCall;
use adam_definitions::context::CancelToken;
use adam_protocol::SessionAuthContext;
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};

/// The winning verified responder and capabilities for one original tool call.
pub struct ApprovedCallBinding {
    pub call_id: String,
    pub responder: SessionAuthContext,
    phase: AtomicU8,
    abort: Mutex<Option<CancelToken>>,
    capabilities: Mutex<BTreeMap<String, Arc<ApprovedCall>>>,
}
impl ApprovedCallBinding {
    pub fn new(call_id: String, responder: SessionAuthContext) -> Self {
        Self {
            call_id,
            responder,
            phase: AtomicU8::new(0),
            abort: Mutex::new(None),
            capabilities: Mutex::new(BTreeMap::new()),
        }
    }
    /// Begins the single executor lifetime. The owner guard closes it even on cancellation.
    pub fn start(self: &Arc<Self>, abort: CancelToken) -> ApprovedCallOwner {
        let mut token = self.abort.lock().expect("approval abort lock poisoned");
        if self.phase.load(Ordering::Acquire) == 0 {
            *token = Some(abort);
            self.phase.store(1, Ordering::Release);
        }
        drop(token);
        ApprovedCallOwner(self.clone())
    }
    /// Bootstrap and policy preparation have not begun the actual executor.
    pub fn is_pending(&self) -> bool {
        self.phase.load(Ordering::Acquire) == 0
    }
    pub fn is_active(&self) -> bool {
        self.phase.load(Ordering::Acquire) == 1
            && !self
                .abort
                .lock()
                .expect("approval abort lock poisoned")
                .as_ref()
                .is_some_and(CancelToken::is_cancelled)
    }
    /// Memoizes provider/authKey bookkeeping by connection within this exact call, never tokens.
    pub fn capability(
        &self,
        scope: &str,
        create: impl FnOnce() -> ApprovedCall,
    ) -> Arc<ApprovedCall> {
        let mut values = self
            .capabilities
            .lock()
            .expect("approval capability lock poisoned");
        values
            .entry(scope.into())
            .or_insert_with(|| Arc::new(create()))
            .clone()
    }
}
/// Owns the binding's actual executor lifetime; detached transports keep no authority afterward.
pub struct ApprovedCallOwner(Arc<ApprovedCallBinding>);
impl Drop for ApprovedCallOwner {
    fn drop(&mut self) {
        self.0.phase.store(2, Ordering::Release);
    }
}
crate::context_key!(transient pub static APPROVED_CALL_BINDING_KEY: Arc<ApprovedCallBinding> = "eve.internal.approvedCallBinding");

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cancelled_or_finished_call_cannot_reactivate_its_credential_lifetime() {
        let responder=serde_json::from_value(serde_json::json!({"attributes":{},"authenticator":"verified","principalId":"bob","principalType":"user"})).unwrap();
        let binding = Arc::new(ApprovedCallBinding::new("call".into(), responder));
        assert!(!binding.is_active());
        let abort = CancelToken::new();
        let owner = binding.start(abort.clone());
        assert!(binding.is_active());
        abort.cancel();
        assert!(!binding.is_active());
        drop(owner);
        let _new_owner = binding.start(CancelToken::new());
        assert!(!binding.is_active());
    }
}
