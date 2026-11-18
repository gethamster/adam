use super::*;
use adam_definitions::{BoxFuture, channel::ChannelEventCompletion};
use std::sync::atomic::AtomicUsize;

static TEST_GATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Native {
    owner: String,
    begins: AtomicUsize,
    lease: Arc<Lease>,
}
struct Lease {
    owner: String,
    id: String,
    acknowledgements: AtomicUsize,
    fail: AtomicBool,
}
impl ChannelCompletionLease for Lease {
    fn owner_id(&self) -> &str {
        &self.owner
    }
    fn id(&self) -> &str {
        &self.id
    }
    fn acknowledge(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            self.acknowledgements.fetch_add(1, Ordering::SeqCst);
            if self.fail.swap(false, Ordering::SeqCst) {
                Err("synthetic uncertain ACK".into())
            } else {
                Ok(())
            }
        })
    }
}
impl ChannelEventCompletion for Native {
    fn owner_id(&self) -> &str {
        &self.owner
    }
    fn begin(&self) -> BoxFuture<'_, Result<Arc<dyn ChannelCompletionLease>, BoxError>> {
        Box::pin(async {
            self.begins.fetch_add(1, Ordering::SeqCst);
            Ok(self.lease.clone() as Arc<dyn ChannelCompletionLease>)
        })
    }
}
fn native() -> Arc<Native> {
    let owner = uuid::Uuid::new_v4().to_string();
    Arc::new(Native {
        owner: owner.clone(),
        begins: AtomicUsize::new(0),
        lease: Arc::new(Lease {
            owner,
            id: uuid::Uuid::new_v4().to_string(),
            acknowledgements: AtomicUsize::new(0),
            fail: AtomicBool::new(false),
        }),
    })
}

#[tokio::test]
async fn bounded_native_reservations_refuse_before_begin_or_resource_effects() {
    let _gate = TEST_GATE.lock().await;
    let mut held = Vec::new();
    let mut owners = Vec::new();
    for _ in 0..32 {
        let owner = native();
        held.push(CheckoutOperation::reserve(owner.clone(), "session").unwrap());
        owners.push(owner);
    }
    let extra = native();
    assert!(CheckoutOperation::reserve(extra.clone(), "session").is_err());
    assert_eq!(extra.begins.load(Ordering::SeqCst), 0);
    assert!(
        owners
            .iter()
            .all(|owner| owner.begins.load(Ordering::SeqCst) == 0)
    );
    drop(held);
    assert!(CheckoutOperation::reserve(extra, "session").is_ok());
}

#[tokio::test]
async fn actor_handoff_and_positive_ack_are_required_before_releasing_native_reservation() {
    let _gate = TEST_GATE.lock().await;
    let owner = native();
    let reservation = CheckoutOperation::reserve(owner.clone(), "session").unwrap();
    let operation = CheckoutOperation::register(owner.begin().await.unwrap(), reservation).unwrap();
    assert!(operation.clone().close().await.is_err());
    assert_eq!(owner.lease.acknowledgements.load(Ordering::SeqCst), 0);
    assert!(CheckoutOperation::reserve(owner.clone(), "session").is_err());
    operation.hand_to_recovery();
    owner.lease.fail.store(true, Ordering::SeqCst);
    assert!(operation.clone().close().await.is_err());
    assert!(OPERATIONS.lock().contains_key(owner.lease.id()));
    operation.clone().close().await.unwrap();
    assert!(!OPERATIONS.lock().contains_key(owner.lease.id()));
    assert_eq!(owner.lease.acknowledgements.load(Ordering::SeqCst), 2);
    drop(operation);
    assert!(CheckoutOperation::reserve(owner, "session").is_ok());
}

#[tokio::test]
async fn unknown_opening_outcome_keeps_native_pending_and_never_acknowledges() {
    let _gate = TEST_GATE.lock().await;
    let owner = native();
    let reservation = CheckoutOperation::reserve(owner.clone(), "session").unwrap();
    let operation = CheckoutOperation::register(owner.begin().await.unwrap(), reservation).unwrap();
    *operation.handle.lock() = HandleState::Opening;
    operation.hand_to_recovery();
    assert!(operation.clone().close().await.is_err());
    assert_eq!(owner.lease.acknowledgements.load(Ordering::SeqCst), 0);
    assert!(CheckoutOperation::reserve(owner.clone(), "session").is_err());
    // Unit fixture has no resource; retire its synthetic unknown entry explicitly.
    OPERATIONS.lock().remove(owner.lease.id());
    drop(operation);
}
