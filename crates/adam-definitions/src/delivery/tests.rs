use super::*;
use adam_protocol::{DeliveryOutcome, OutputPresence, RequestStatus};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixed {
    receipt: DeliveryReceipt,
    data: OutputPresence<JsonValue>,
    reads: Arc<AtomicUsize>,
}
impl DeliveryBackend for Fixed {
    fn receipt(&self) -> &DeliveryReceipt {
        &self.receipt
    }
    fn acknowledgement(&self) -> Option<&AcceptedDeliveryReceipt> {
        None
    }
    fn stream(
        &self,
        _: DeliveryReadOptions,
    ) -> BoxStream<'static, Result<SessionStreamFact, BoxError>> {
        Box::pin(futures::stream::empty())
    }
    fn result(
        &self,
        _: DeliveryReadOptions,
    ) -> BoxFuture<'_, Result<DeliveryResult<JsonValue>, BoxError>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Ok(DeliveryResult {
                session_id: self.receipt.session_id.clone(),
                delivery_id: self.receipt.delivery_id.clone(),
                outcome: DeliveryOutcome::Handled,
                status: RequestStatus::Completed,
                session_ended: false,
                reply: Some("reply".into()),
                data: self.data.clone(),
                interactions: Vec::new(),
                error: None,
            })
        })
    }
}
fn fixed(data: OutputPresence<JsonValue>) -> (Delivery, Arc<AtomicUsize>) {
    let reads = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(Fixed {
        receipt: DeliveryReceipt {
            session_id: "session-1".into(),
            delivery_id: "delivery-1".into(),
        },
        data,
        reads: reads.clone(),
    });
    (Delivery::from_backend(backend).unwrap(), reads)
}
#[test]
fn preserves_absent_null_false_zero_and_empty_published_data() {
    for data in [
        OutputPresence::Absent,
        OutputPresence::Value(JsonValue::Null),
        OutputPresence::Value(json!(false)),
        OutputPresence::Value(json!(0)),
        OutputPresence::Value(json!("")),
    ] {
        let (delivery, reads) = fixed(data.clone());
        let result = futures::executor::block_on(
            delivery.result::<JsonValue>(DeliveryReadOptions::default()),
        )
        .unwrap();
        assert_eq!(result.data, data);
        assert_eq!(result.session_id, delivery.receipt().session_id);
        assert_eq!(result.delivery_id, delivery.receipt().delivery_id);
        assert_eq!(result.outcome, DeliveryOutcome::Handled);
        assert_eq!(result.status, RequestStatus::Completed);
        assert!(!result.session_ended);
        assert_eq!(result.reply.as_deref(), Some("reply"));
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }
}
#[test]
fn typed_reads_are_independent_and_decode_failure_is_not_absence() {
    let (delivery, reads) = fixed(OutputPresence::Value(json!(false)));
    assert!(
        futures::executor::block_on(delivery.result::<u64>(DeliveryReadOptions::default()))
            .is_err()
    );
    let result =
        futures::executor::block_on(delivery.result::<bool>(DeliveryReadOptions::default()))
            .unwrap();
    assert_eq!(result.data, OutputPresence::Value(false));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    let (delivery, _) = fixed(OutputPresence::Value(JsonValue::Null));
    let result = futures::executor::block_on(
        delivery.result::<Option<String>>(DeliveryReadOptions::default()),
    )
    .unwrap();
    assert_eq!(result.data, OutputPresence::Value(None));
}
#[test]
fn refuses_invalid_receipt_before_any_observation() {
    let reads = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(Fixed {
        receipt: DeliveryReceipt {
            session_id: String::new(),
            delivery_id: "delivery".into(),
        },
        data: OutputPresence::Absent,
        reads: reads.clone(),
    });
    assert!(Delivery::from_backend(backend).is_err());
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}
