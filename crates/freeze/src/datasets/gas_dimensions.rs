use crate::*;
use alloy::{
    primitives::{TxHash, U256},
    rpc::types::trace::geth::{CallConfig, CallFrame},
};
use polars::prelude::*;

/// columns for gas dimensions
#[cryo_to_df::to_df(Datatype::GasDimensions)]
#[derive(Default)]
pub struct GasDimensions {
    n_rows: u64,
    block_number: Vec<Option<u32>>,
    transaction_index: Vec<u32>,
    transaction_hash: Vec<Option<Vec<u8>>>,
    gas_used: Vec<Option<u64>>,
    execution_gas_used: Vec<Option<u64>>,
    state_gas_used: Vec<Option<u64>>,
    gas_refund: Vec<Option<u64>>,
    state_gas_refund: Vec<Option<u64>>,
    chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for GasDimensions {
    fn default_sort() -> Option<Vec<&'static str>> {
        Some(vec!["block_number", "transaction_index"])
    }
}

/// the top-level call frame of each transaction traced, with the index of the first of them
pub(crate) type GasDimensionsResponse = (Option<u32>, Vec<Option<Vec<u8>>>, Vec<CallFrame>, u32);

#[async_trait::async_trait]
impl CollectByBlock for GasDimensions {
    type Response = GasDimensionsResponse;

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let schema = query.schemas.get_schema(&Datatype::GasDimensions)?;
        // a row's index is its trace's position, which only the block's transactions can check
        let include_transaction =
            schema.has_column("transaction_hash") | schema.has_column("transaction_index");
        let block_number = request.block_number()? as u32;
        let (block, transactions, frames) = source
            .geth_debug_trace_block_calls(
                block_number,
                include_transaction,
                CallConfig::default().only_top_call(),
            )
            .await?;
        Ok((block, transactions, frames, 0))
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_gas_dimensions(response, columns, &query.schemas)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for GasDimensions {
    type Response = GasDimensionsResponse;

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let schema = query.schemas.get_schema(&Datatype::GasDimensions)?;
        let include_block_number = schema.has_column("block_number");
        let transaction_hash = request.transaction_hash()?;
        let (block, transactions, frames) = source
            .geth_debug_trace_transaction_calls(
                transaction_hash.clone(),
                include_block_number,
                CallConfig::default().only_top_call(),
            )
            .await?;

        // a trace of one transaction says nothing about its position in the block, so the
        // position comes from the transaction itself rather than from counting traces
        let transaction_index = if schema.has_column("transaction_index") {
            source
                .get_transaction_by_hash(TxHash::from_slice(&transaction_hash))
                .await?
                .and_then(|transaction| transaction.transaction_index)
                .and_then(|index| u32::try_from(index).ok())
                .ok_or_else(|| {
                    CollectError::CollectError(
                        "could not determine the index of the transaction".to_string(),
                    )
                })?
        } else {
            0
        };
        Ok((block, transactions, frames, transaction_index))
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_gas_dimensions(response, columns, &query.schemas)
    }
}

/// How much of each transaction's gas was execution gas and how much was state gas.
///
/// [EIP-8037](https://eips.ethereum.org/EIPS/eip-8037) meters execution and state separately and
/// makes a block's `gas_used` the larger of the two sums, while a receipt charges one figure that
/// is neither sum, so the two stop being the same kind of number. No receipt or block field carries
/// the split; the top-level frame of the call tracer does, which is what this dataset reads, one
/// row per transaction.
///
/// `gas_used` is the receipt's figure. `execution_gas_used` is what the transaction contributed to
/// the block's execution dimension, before the refund and including the calldata floor, so it is
/// not a share of `gas_used`. The fields a node leaves out are null: every field before the fork,
/// and `state_gas_refund` from a tracer that does not report one, which geth and ethrex do not.
pub(crate) fn process_gas_dimensions(
    response: GasDimensionsResponse,
    columns: &mut GasDimensions,
    schemas: &Schemas,
) -> R<()> {
    let (block_number, transactions, frames, first_transaction_index) = response;
    let schema =
        schemas.get(&Datatype::GasDimensions).ok_or(err("schema for gas_dimensions missing"))?;
    if transactions.len() != frames.len() {
        return Err(err("the block's transactions and its traces disagree in number"));
    }
    for (index, (transaction, frame)) in transactions.into_iter().zip(frames).enumerate() {
        columns.n_rows += 1;
        store!(schema, columns, block_number, block_number);
        store!(schema, columns, transaction_index, first_transaction_index + index as u32);
        store!(schema, columns, transaction_hash, transaction);
        store!(schema, columns, gas_used, gas(Some(frame.gas_used)));
        store!(schema, columns, execution_gas_used, gas(frame.execution_gas_used));
        store!(schema, columns, state_gas_used, gas(frame.state_gas_used));
        store!(schema, columns, gas_refund, gas(frame.gas_refund));
        store!(schema, columns, state_gas_refund, gas(frame.state_gas_refund));
    }
    Ok(())
}

/// a gas figure the tracer reports, which no block gas limit lets exceed a u64
fn gas(value: Option<U256>) -> Option<u64> {
    value.and_then(|value| u64::try_from(value).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnEncoding, Datatype, U256Type};

    fn collect(frames: &str) -> GasDimensions {
        let frames: Vec<CallFrame> = serde_json::from_str(frames).unwrap();
        let schema = Datatype::GasDimensions
            .table_schema(
                &[U256Type::String],
                &ColumnEncoding::Hex,
                &Some(vec!["all".to_string()]),
                &None,
                &None,
                None,
                None,
            )
            .unwrap();
        let mut columns = GasDimensions::default();
        let transactions = vec![None; frames.len()];
        process_gas_dimensions((Some(12_288_464), transactions, frames, 0), &mut columns, &{
            let mut schemas = Schemas::new();
            schemas.insert(Datatype::GasDimensions, schema);
            schemas
        })
        .unwrap();
        columns
    }

    #[test]
    fn both_spellings_of_the_execution_dimension_reach_the_same_column() {
        let columns = collect(
            r#"[
                {
                    "from": "0x4200000000000000000000000000000000000015",
                    "gas": "0x100000",
                    "gasUsed": "0xec400",
                    "regularGasUsed": "0xdf80",
                    "stateGasUsed": "0xe3db4",
                    "gasRefund": "0x0",
                    "input": "0x",
                    "type": "CALL"
                },
                {
                    "from": "0x4200000000000000000000000000000000000015",
                    "gas": "0x100000",
                    "gasUsed": "0x5208",
                    "executionGasUsed": "0x5208",
                    "stateGasUsed": "0x0",
                    "gasRefund": "0x0",
                    "stateGasRefund": "0x0",
                    "input": "0x",
                    "type": "CALL"
                }
            ]"#,
        );

        assert_eq!(columns.n_rows, 2);
        assert_eq!(columns.transaction_index, vec![0, 1]);
        assert_eq!(columns.gas_used, vec![Some(967_680), Some(21_000)]);
        assert_eq!(columns.execution_gas_used, vec![Some(57_216), Some(21_000)]);
        assert_eq!(columns.state_gas_used, vec![Some(933_300), Some(0)]);
        assert_eq!(columns.state_gas_refund, vec![None, Some(0)]);
    }

    #[test]
    fn a_transaction_from_before_the_fork_has_no_dimensions() {
        let columns = collect(
            r#"[
                {
                    "from": "0x4200000000000000000000000000000000000015",
                    "gas": "0x100000",
                    "gasUsed": "0x5208",
                    "input": "0x",
                    "type": "CALL"
                }
            ]"#,
        );

        assert_eq!(columns.n_rows, 1);
        assert_eq!(columns.gas_used, vec![Some(21_000)]);
        assert_eq!(columns.execution_gas_used, vec![None]);
        assert_eq!(columns.state_gas_used, vec![None]);
        assert_eq!(columns.gas_refund, vec![None]);
    }
}
