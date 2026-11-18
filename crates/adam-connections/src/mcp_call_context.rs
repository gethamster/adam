//! Immutable off-wire approval binding on native outgoing MCP requests.
use crate::session_context::{ConnectionCallContext, capture_connection_call_context};
use rmcp::model::{ClientJsonRpcMessage, ClientRequest, JsonRpcMessage};
use rmcp::service::{RoleClient, RxJsonRpcMessage, TxJsonRpcMessage};
use rmcp::transport::Transport;

pub(crate) fn context(message: &ClientJsonRpcMessage) -> Option<&ConnectionCallContext> {
    let JsonRpcMessage::Request(request) = message else {
        return None;
    };
    let ClientRequest::CallToolRequest(request) = &request.request else {
        return None;
    };
    request.extensions.get::<ConnectionCallContext>()
}
/// Each service belongs to one immutable requester fork. Only actual tool messages receive its
/// dormant capability; rmcp keeps MRTR retries intact and excludes typed extensions from serde.
pub(crate) struct CallContextTransport<T> {
    inner: T,
    context: Option<ConnectionCallContext>,
}
impl<T> CallContextTransport<T> {
    pub fn new(inner: T, scope: &str) -> Self {
        Self {
            inner,
            context: capture_connection_call_context(scope),
        }
    }
}
impl<T: Transport<RoleClient>> Transport<RoleClient> for CallContextTransport<T> {
    type Error = T::Error;
    fn send(
        &mut self,
        mut item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        if let (Some(context), JsonRpcMessage::Request(request)) = (&self.context, &mut item)
            && let ClientRequest::CallToolRequest(request) = &mut request.request
            && !context.binding.is_pending()
        {
            request.extensions.insert(context.clone());
        }
        self.inner.send(item)
    }
    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        self.inner.receive().await
    }
    async fn close(&mut self) -> Result<(), Self::Error> {
        self.inner.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::approved_call::{APPROVED_CALL_BINDING_KEY, ApprovedCallBinding};
    use adam_context::{ContextContainer, share, with_context};
    use serde_json::json;
    #[test]
    fn typed_approval_extension_is_not_wire_data_and_wire_claims_cannot_restore_it() {
        let actor=serde_json::from_value(json!({"attributes":{"private":"private-identity"},"authenticator":"verified","principalId":"bob","principalType":"user"})).unwrap();
        let binding = std::sync::Arc::new(ApprovedCallBinding::new("call".into(), actor));
        let mut container = ContextContainer::new();
        container.set_virtual_context(&APPROVED_CALL_BINDING_KEY, binding.clone());
        let call = with_context(&share(container), || {
            assert!(
                crate::session_context::connection_call_callback_context("test", "call")
                    .unwrap()
                    .approval()
                    .is_none()
            );
            capture_connection_call_context("test")
        })
        .unwrap();
        let mut message:ClientJsonRpcMessage=serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"test","arguments":{},"_meta":{"approval":{"responder":"forged"}}}})).unwrap();
        let JsonRpcMessage::Request(request) = &mut message else {
            panic!("request");
        };
        let ClientRequest::CallToolRequest(request) = &mut request.request else {
            panic!("tools/call");
        };
        request.extensions.insert(call);
        assert!(context(&message).is_some());
        let wire = serde_json::to_value(&message).unwrap();
        assert!(!wire.to_string().contains("private-identity"));
        let rehydrated: ClientJsonRpcMessage = serde_json::from_value(wire).unwrap();
        assert!(context(&rehydrated).is_none());
        assert!(
            !binding.is_active(),
            "capturing metadata never starts the execution lifetime"
        );
    }
}
