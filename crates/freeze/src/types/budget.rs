use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task,
    time::Duration,
};

use alloy::{
    rpc::json_rpc::{RequestPacket, Response, ResponsePacket, ResponsePayload},
    transports::{
        TransportError, TransportErrorKind, TransportFut, TransportResult,
        http::reqwest::{self, header::RETRY_AFTER},
    },
};
use tower::{Layer, Service};

tokio::task_local! {
    static BUDGET: Arc<ResponseBudget>;
}

/// The response bytes one collection may receive from the node.
///
/// A collection holds everything it has received until the whole partition is in, so its memory
/// grows with the responses of every block in it. Run a collection inside [`ResponseBudget::scope`]
/// and it fails with [`CollectError::TooLarge`](crate::CollectError::TooLarge) once the node has
/// sent it more than the limit, rather than growing until the process runs out of memory.
///
/// Over HTTP a response is charged as its body arrives, all of it at once when the node says how
/// long it is, so every request still downloading stops as soon as the budget runs out. Over
/// WebSocket and IPC a response is charged once it has arrived whole, so each request in flight
/// can hold one whole response beyond the budget. A collection holds about twice what it has
/// received while it turns responses into rows.
///
/// The budget covers [`collect`](crate::collect), [`collect_partition`](crate::collect_partition)
/// and [`freeze`](crate::freeze), including the tasks they spawn.
#[derive(Debug)]
pub struct ResponseBudget {
    limit: u64,
    received: AtomicU64,
}

impl ResponseBudget {
    /// A budget of `limit` bytes
    pub fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self { limit, received: AtomicU64::new(0) })
    }

    /// The response bytes the collection has received so far
    pub fn received(&self) -> u64 {
        self.received.load(Ordering::Relaxed)
    }

    /// Runs `collection` with this budget applied to every request it makes, including the
    /// requests of the tasks a partition spawns for its blocks.
    pub async fn scope<F: Future>(self: Arc<Self>, collection: F) -> F::Output {
        BUDGET.scope(self, collection).await
    }

    pub(crate) fn current() -> Option<Arc<Self>> {
        BUDGET.try_with(Arc::clone).ok()
    }

    fn charge(&self, bytes: u64) -> Result<(), ResponseBudgetExceeded> {
        let received = self.received.fetch_add(bytes, Ordering::Relaxed).saturating_add(bytes);
        if received > self.limit {
            return Err(ResponseBudgetExceeded { limit: self.limit, received });
        }
        Ok(())
    }
}

/// Runs `task` inside `budget`, when there is one.
pub(crate) async fn within<F: Future>(budget: Option<Arc<ResponseBudget>>, task: F) -> F::Output {
    match budget {
        Some(budget) => budget.scope(task).await,
        None => task.await,
    }
}

/// The node sent a collection more than its [`ResponseBudget`].
#[derive(Debug, thiserror::Error)]
#[error("the node sent this collection {received} response bytes, more than its limit of {limit}")]
pub(crate) struct ResponseBudgetExceeded {
    limit: u64,
    received: u64,
}

/// A response body longer than [`SourceOptions::max_response_bytes`](crate::SourceOptions).
#[derive(Debug, thiserror::Error)]
#[error("the response body exceeds {max} bytes")]
pub(crate) struct ResponseTooLarge {
    max: usize,
}

/// A JSON-RPC transport over HTTP that charges each response to the [`ResponseBudget`] of the
/// collection that asked for it while the body arrives, and refuses a body longer than
/// `max_response_bytes`.
#[derive(Clone, Debug)]
pub(crate) struct BudgetedHttp {
    client: reqwest::Client,
    url: reqwest::Url,
    max_response_bytes: Option<usize>,
}

impl BudgetedHttp {
    pub(crate) fn new(url: reqwest::Url, max_response_bytes: Option<usize>) -> Self {
        Self { client: reqwest::Client::new(), url, max_response_bytes }
    }

    async fn send(self, request: RequestPacket) -> TransportResult<ResponsePacket> {
        let mut response = self
            .client
            .post(self.url.clone())
            .json(&request)
            .headers(request.headers())
            .send()
            .await
            .map_err(TransportErrorKind::custom)?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse().ok())
            .map(Duration::from_secs);
        let body = self.read(&mut response).await?;

        if !status.is_success() {
            if let Ok(packet) = serde_json::from_slice::<ResponsePacket>(&body) &&
                packet.is_error()
            {
                return Ok(packet);
            }
            return Err(TransportErrorKind::http_error_with_retry_after(
                status.as_u16(),
                String::from_utf8_lossy(&body).into_owned(),
                retry_after,
            ));
        }
        serde_json::from_slice(&body).map_err(|e| {
            let text = &body[..body.len().min(MAX_ERROR_BODY)];
            TransportError::deser_err(e, String::from_utf8_lossy(text))
        })
    }

    async fn read(&self, response: &mut reqwest::Response) -> TransportResult<Vec<u8>> {
        let budget = ResponseBudget::current();
        let length = response.content_length();
        if let (Some(max), Some(length)) = (self.max_response_bytes, length) &&
            length > max as u64
        {
            return Err(TransportErrorKind::custom(ResponseTooLarge { max }));
        }
        if let (Some(budget), Some(length)) = (&budget, length) {
            budget.charge(length).map_err(TransportErrorKind::custom)?;
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(TransportErrorKind::custom)? {
            if let Some(max) = self.max_response_bytes &&
                body.len() + chunk.len() > max
            {
                return Err(TransportErrorKind::custom(ResponseTooLarge { max }));
            }
            if let (Some(budget), None) = (&budget, length) {
                budget.charge(chunk.len() as u64).map_err(TransportErrorKind::custom)?;
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

/// The longest part of a body that did not parse quoted in the error.
const MAX_ERROR_BODY: usize = 4096;

impl Service<RequestPacket> for BudgetedHttp {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut task::Context<'_>) -> task::Poll<Result<(), Self::Error>> {
        task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: RequestPacket) -> Self::Future {
        Box::pin(self.clone().send(request))
    }
}

/// Charges every response to the [`ResponseBudget`] of the collection that asked for it, once it
/// has arrived. [`BudgetedHttp`] charges its own responses as they arrive, so this is for the
/// WebSocket and IPC transports.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ResponseBudgetLayer;

impl<S> Layer<S> for ResponseBudgetLayer {
    type Service = ResponseBudgetService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ResponseBudgetService { inner }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ResponseBudgetService<S> {
    inner: S,
}

impl<S> Service<RequestPacket> for ResponseBudgetService<S>
where
    S: Service<RequestPacket, Response = ResponsePacket, Error = TransportError> + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, cx: &mut task::Context<'_>) -> task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: RequestPacket) -> Self::Future {
        let response = self.inner.call(request);
        Box::pin(async move {
            let response = response.await?;
            if let Some(budget) = ResponseBudget::current() {
                budget.charge(packet_bytes(&response)).map_err(TransportErrorKind::custom)?;
            }
            Ok(response)
        })
    }
}

fn packet_bytes(packet: &ResponsePacket) -> u64 {
    match packet {
        ResponsePacket::Single(response) => response_bytes(response),
        ResponsePacket::Batch(responses) => responses.iter().map(response_bytes).sum(),
    }
}

fn response_bytes(response: &Response) -> u64 {
    let bytes = match &response.payload {
        ResponsePayload::Success(result) => result.get().len(),
        ResponsePayload::Failure(error) => {
            error.message.len() + error.data.as_ref().map_or(0, |data| data.get().len())
        }
    };
    bytes as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_budget_holds_exactly_its_limit() {
        let budget = ResponseBudget::new(10);

        assert!(budget.charge(4).is_ok());
        assert!(budget.charge(6).is_ok());
        assert!(budget.charge(1).is_err());
        assert_eq!(budget.received(), 11);
    }

    #[tokio::test]
    async fn a_budget_passed_on_with_within_reaches_a_spawned_task() {
        let budget = ResponseBudget::new(10);

        let seen = Arc::clone(&budget)
            .scope(async {
                let inherited = ResponseBudget::current();
                tokio::spawn(within(inherited, async { ResponseBudget::current() })).await.unwrap()
            })
            .await;

        assert!(seen.is_some_and(|seen| Arc::ptr_eq(&seen, &budget)));
        assert!(ResponseBudget::current().is_none());
    }
}
