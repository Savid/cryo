use crate::*;
use alloy::{
    primitives::U256,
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
    gas_used: Vec<U256>,
    execution_gas_used: Vec<Option<U256>>,
    state_gas_used: Vec<Option<U256>>,
    gas_refund: Vec<Option<U256>>,
    state_gas_refund: Vec<Option<U256>>,
    chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for GasDimensions {
    fn default_sort() -> Option<Vec<&'static str>> {
        Some(vec!["block_number", "transaction_index"])
    }
}

#[async_trait::async_trait]
impl CollectByBlock for GasDimensions {
    type Response = (Option<u32>, Vec<Option<Vec<u8>>>, Vec<CallFrame>);

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let schema = query.schemas.get_schema(&Datatype::GasDimensions)?;
        let include_transaction = schema.has_column("transaction_hash");
        let block_number = request.block_number()? as u32;
        source
            .geth_debug_trace_block_calls(
                block_number,
                include_transaction,
                CallConfig::default().only_top_call(),
            )
            .await
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_gas_dimensions(response, columns, &query.schemas)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for GasDimensions {
    type Response = (Option<u32>, Vec<Option<Vec<u8>>>, Vec<CallFrame>);

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let schema = query.schemas.get_schema(&Datatype::GasDimensions)?;
        let include_block_number = schema.has_column("block_number");
        source
            .geth_debug_trace_transaction_calls(
                request.transaction_hash()?,
                include_block_number,
                CallConfig::default().only_top_call(),
            )
            .await
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_gas_dimensions(response, columns, &query.schemas)
    }
}

/// How much of each transaction's gas was execution gas and how much was state gas.
///
/// [EIP-8037](https://eips.ethereum.org/EIPS/eip-8037) meters execution and state separately and
/// makes a block's `gas_used` the larger of the two sums, while a receipt keeps charging their
/// total, so the two stop being the same kind of number. No receipt or block field carries the
/// split; the top-level frame of the call tracer does, which is what this dataset reads, one row
/// per transaction.
///
/// `gas_used` is the receipt's figure. `execution_gas_used` is what the transaction contributed to
/// the block's execution dimension, before the refund and including the calldata floor, so it is
/// not a share of `gas_used`. The fields a node leaves out, which is every node on a chain before
/// the fork, are null.
pub(crate) fn process_gas_dimensions(
    response: (Option<u32>, Vec<Option<Vec<u8>>>, Vec<CallFrame>),
    columns: &mut GasDimensions,
    schemas: &Schemas,
) -> R<()> {
    let (block_number, transactions, frames) = response;
    let schema =
        schemas.get(&Datatype::GasDimensions).ok_or(err("schema for gas_dimensions missing"))?;
    for (index, (transaction, frame)) in transactions.into_iter().zip(frames).enumerate() {
        columns.n_rows += 1;
        store!(schema, columns, block_number, block_number);
        store!(schema, columns, transaction_index, index as u32);
        store!(schema, columns, transaction_hash, transaction);
        store!(schema, columns, gas_used, frame.gas_used);
        store!(schema, columns, execution_gas_used, frame.execution_gas_used);
        store!(schema, columns, state_gas_used, frame.state_gas_used);
        store!(schema, columns, gas_refund, frame.gas_refund);
        store!(schema, columns, state_gas_refund, frame.state_gas_refund);
    }
    Ok(())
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
        process_gas_dimensions((Some(12_288_464), transactions, frames), &mut columns, &{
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
        assert_eq!(columns.gas_used, vec![U256::from(967_680), U256::from(21_000)]);
        assert_eq!(
            columns.execution_gas_used,
            vec![Some(U256::from(57_216)), Some(U256::from(21_000))]
        );
        assert_eq!(columns.state_gas_used, vec![Some(U256::from(933_300)), Some(U256::ZERO)]);
        assert_eq!(columns.state_gas_refund, vec![None, Some(U256::ZERO)]);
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
        assert_eq!(columns.gas_used, vec![U256::from(21_000)]);
        assert_eq!(columns.execution_gas_used, vec![None]);
        assert_eq!(columns.state_gas_used, vec![None]);
        assert_eq!(columns.gas_refund, vec![None]);
    }
}
