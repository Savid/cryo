use crate::{CollectError, Query, Source, collect_partition};
use polars::prelude::*;

/// collect single dataframe
///
/// The blocks of a partition are fetched concurrently and their rows are concatenated as the
/// requests finish, so rows of different blocks come back in no particular order. The rows of one
/// block stay together and keep their own order. To get a deterministic order, give the datatype's
/// schema sort columns, which is what the cryo CLI does with [`Datatype::default_sort`].
pub async fn collect(query: Arc<Query>, source: Arc<Source>) -> Result<DataFrame, CollectError> {
    query.is_valid()?;
    let datatype = if query.datatypes.len() != 1 {
        return Err(CollectError::CollectError(
            "collect() can only collect a single datatype".to_string(),
        ));
    } else {
        query.datatypes[0].clone()
    };
    let partition = if query.partitions.len() != 1 {
        return Err(CollectError::CollectError(
            "collect() can only collect a single datatype".to_string(),
        ));
    } else {
        query.partitions[0].clone()
    };
    let results = collect_partition(datatype, partition, query, source).await?;
    if results.len() > 1 {
        Err(CollectError::CollectError("collect() only returns single dataframes".to_string()))
    } else {
        match results.into_iter().next() {
            Some((_datatype, df)) => Ok(df),
            None => Err(CollectError::CollectError("no dataframe result returned".to_string())),
        }
    }
}
