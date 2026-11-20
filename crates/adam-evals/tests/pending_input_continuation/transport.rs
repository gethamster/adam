//! Scripted HTTP responses with real client parsing and observable byte-stream gates.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use adam_client::transport::{
    HttpTransport, Method, ScriptedResponse, TransportError, TransportRequest, TransportResponse,
};
use futures::StreamExt;
use tokio::sync::Notify;

#[derive(Default)]
pub struct Gate {
    pub reached: Notify,
    pub release: Notify,
}

pub struct Reply {
    pub method: Method,
    pub history: bool,
    pub response: TransportResponse,
}

impl Reply {
    pub fn immediate(method: Method, history: bool, response: ScriptedResponse) -> Self {
        Self {
            method,
            history,
            response: TransportResponse {
                status: response.status,
                headers: response.headers,
                body: Box::pin(futures::stream::iter(response.chunks)),
            },
        }
    }
}

pub fn gated_response(
    prefix: ScriptedResponse,
    after_first: ScriptedResponse,
    epilogue: ScriptedResponse,
    first: Arc<Gate>,
    second: Arc<Gate>,
) -> Reply {
    let first_body = futures::stream::once(async move {
        first.reached.notify_one();
        first.release.notified().await;
        after_first.chunks
    })
    .flat_map(futures::stream::iter);
    let second_body = futures::stream::once(async move {
        second.reached.notify_one();
        second.release.notified().await;
        epilogue.chunks
    })
    .flat_map(futures::stream::iter);
    Reply {
        method: Method::Get,
        history: false,
        response: TransportResponse {
            status: prefix.status,
            headers: prefix.headers,
            body: Box::pin(
                futures::stream::iter(prefix.chunks)
                    .chain(first_body)
                    .chain(second_body),
            ),
        },
    }
}

pub struct Target {
    replies: Mutex<VecDeque<Reply>>,
    requests: Mutex<Vec<TransportRequest>>,
}

impl Target {
    pub fn new(replies: Vec<Reply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
        })
    }

    pub fn requests(&self) -> Vec<TransportRequest> {
        self.requests.lock().unwrap().clone()
    }

    pub fn assert_finished(&self) {
        assert!(
            self.replies.lock().unwrap().is_empty(),
            "all actual client requests consumed their HTTP responses"
        );
    }
}

#[async_trait::async_trait]
impl HttpTransport for Target {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("an expected actual HTTP request");
        assert_eq!(request.method, reply.method);
        if request.method == Method::Get {
            assert_eq!(
                request.url.contains("includeTailIndex=1"),
                reply.history,
                "{}",
                request.url
            );
        }
        self.requests.lock().unwrap().push(request);
        Ok(reply.response)
    }
}
