use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task,
};

use alloy::{
    rpc::json_rpc::{RequestPacket, Response, ResponsePacket, ResponsePayload},
    transports::{TransportError, TransportErrorKind, TransportFut},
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
/// The count covers the requests a collection makes over HTTP, WebSocket or IPC. A single response
/// is counted once it has arrived, so cap the size of one response with
/// [`SourceOptions::max_response_bytes`](crate::SourceOptions::max_response_bytes) as well.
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

    /// The most response bytes the collection may receive
    pub fn limit(&self) -> u64 {
        self.limit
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
pub struct ResponseBudgetExceeded {
    limit: u64,
    received: u64,
}

/// Charges every response to the [`ResponseBudget`] of the collection that asked for it.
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
    async fn the_budget_reaches_the_tasks_a_collection_spawns() {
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
