use crate::*;
use futures::Future;
use polars::prelude::*;
use std::collections::HashMap;
use tokio::{sync::mpsc, task};

/// collect single partition
pub async fn collect_partition(
    datatype: MetaDatatype,
    partition: Partition,
    query: Arc<Query>,
    source: Arc<Source>,
) -> Result<HashMap<Datatype, DataFrame>, CollectError> {
    match query.time_dimension {
        TimeDimension::Blocks => collect_by_block(datatype, partition, source, query).await,
        TimeDimension::Transactions => {
            collect_by_transaction(datatype, partition, source, query).await
        }
    }
}

/// fetch data for a given partition
pub async fn fetch_partition<F, Fut, T>(
    f_request: F,
    partition: Partition,
    source: Arc<Source>,
    inner_request_size: Option<u64>,
    query: Arc<Query>,
    sender: mpsc::Sender<Result<T, CollectError>>,
) -> Result<PartitionTasks, CollectError>
where
    F: Copy + Send + Fn(Params, Arc<Source>, Arc<Query>) -> Fut + std::marker::Sync + 'static,
    Fut: Future<Output = Result<T, CollectError>> + Send + 'static,
    T: Send + 'static,
{
    let mut handles = Vec::new();
    for rpc_params in partition.param_sets(inner_request_size)?.into_iter() {
        let sender = sender.clone();
        let source = source.clone();
        let query = query.clone();
        let handle = task::spawn(async move {
            let result = f_request(rpc_params, source.clone(), query.clone()).await;
            match sender.send(result).await {
                Ok(_) => Ok(()),
                Err(_) => Err(CollectError::CollectError("tokio mpsc send failure".to_string())),
            }
        });
        handles.push(handle);
    }

    Ok(PartitionTasks(handles))
}

/// The tasks fetching one partition.
///
/// Dropping them aborts the requests they are still making, so a collection that is cancelled or
/// timed out leaves no work running behind it.
pub struct PartitionTasks(Vec<task::JoinHandle<Result<(), CollectError>>>);

impl Drop for PartitionTasks {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

pub(crate) async fn join_partition_handles(mut tasks: PartitionTasks) -> Result<(), CollectError> {
    let handles = std::mem::take(&mut tasks.0);
    let results: Vec<_> = futures::future::join_all(handles).await;
    for result in results {
        match result {
            Ok(Ok(())) => continue,
            Ok(Err(e)) => return Err(e),
            Err(join_err) => return Err(CollectError::TaskFailed(join_err)),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropping_a_partition_aborts_the_requests_it_is_still_making() {
        let handle = task::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            Ok(())
        });
        let aborted = handle.abort_handle();

        drop(PartitionTasks(vec![handle]));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(aborted.is_finished());
    }

    #[tokio::test]
    async fn joining_a_partition_leaves_its_requests_running() {
        let handle = task::spawn(async { Ok(()) });
        let joined = handle.abort_handle();

        join_partition_handles(PartitionTasks(vec![handle])).await.unwrap();

        assert!(joined.is_finished());
    }
}
