use crate::*;
use alloy::{network::AnyRpcBlock, primitives::U256, rpc::types::BlockTransactionsKind};
use polars::prelude::*;

/// columns for transactions
#[cryo_to_df::to_df(Datatype::Blocks)]
#[derive(Default)]
pub struct Blocks {
    n_rows: u64,
    block_hash: Vec<Option<Vec<u8>>>,
    parent_hash: Vec<Vec<u8>>,
    uncles_hash: Vec<Vec<u8>>,
    author: Vec<Option<Vec<u8>>>,
    state_root: Vec<Vec<u8>>,
    transactions_root: Vec<Vec<u8>>,
    receipts_root: Vec<Vec<u8>>,
    block_number: Vec<Option<u32>>,
    gas_used: Vec<u64>,
    gas_limit: Vec<u64>,
    extra_data: Vec<Vec<u8>>,
    logs_bloom: Vec<Option<Vec<u8>>>,
    timestamp: Vec<u32>,
    difficulty: Vec<u64>,
    total_difficulty: Vec<Option<U256>>,
    size: Vec<Option<u64>>,
    mix_hash: Vec<Option<Vec<u8>>>,
    nonce: Vec<Option<Vec<u8>>>,
    base_fee_per_gas: Vec<Option<u64>>,
    withdrawals_root: Vec<Option<Vec<u8>>>,
    blob_gas_used: Vec<Option<u64>>,
    excess_blob_gas: Vec<Option<u64>>,
    parent_beacon_block_root: Vec<Option<Vec<u8>>>,
    requests_hash: Vec<Option<Vec<u8>>>,
    block_access_list_hash: Vec<Option<Vec<u8>>>,
    slot_number: Vec<Option<u64>>,
    chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for Blocks {
    fn default_columns() -> Option<Vec<&'static str>> {
        Some(vec![
            "block_number",
            "block_hash",
            "timestamp",
            "author",
            "gas_used",
            "extra_data",
            "base_fee_per_gas",
            "chain_id",
        ])
    }
}

#[async_trait::async_trait]
impl CollectByBlock for Blocks {
    type Response = AnyRpcBlock;

    async fn extract(request: Params, source: Arc<Source>, _: Arc<Query>) -> R<Self::Response> {
        let block = source
            .get_block(request.block_number()?, BlockTransactionsKind::Hashes)
            .await?
            .ok_or(CollectError::CollectError("block not found".to_string()))?;
        Ok(block)
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        let schema = query.schemas.get_schema(&Datatype::Blocks)?;
        process_block(response, columns, schema)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for Blocks {
    type Response = AnyRpcBlock;

    async fn extract(request: Params, source: Arc<Source>, _: Arc<Query>) -> R<Self::Response> {
        let transaction = source
            .get_transaction_by_hash(request.ethers_transaction_hash()?)
            .await?
            .ok_or(CollectError::CollectError("transaction not found".to_string()))?;
        let block = source
            .get_block_by_hash(
                transaction.block_hash.ok_or(err("no block block_hash found"))?,
                BlockTransactionsKind::Hashes,
            )
            .await?
            .ok_or(CollectError::CollectError("block not found".to_string()))?;
        Ok(block)
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        let schema = query.schemas.get_schema(&Datatype::Blocks)?;
        process_block(response, columns, schema)
    }
}

/// process block into columns
pub(crate) fn process_block(block: AnyRpcBlock, columns: &mut Blocks, schema: &Table) -> R<()> {
    columns.n_rows += 1;

    store!(schema, columns, block_hash, Some(block.header.hash.to_vec()));
    store!(schema, columns, parent_hash, block.header.parent_hash.0.to_vec());
    store!(schema, columns, uncles_hash, block.uncles.iter().flat_map(|s| s.to_vec()).collect());
    store!(schema, columns, author, Some(block.header.beneficiary.to_vec()));
    store!(schema, columns, state_root, block.header.state_root.0.to_vec());
    store!(schema, columns, transactions_root, block.header.transactions_root.0.to_vec());
    store!(schema, columns, receipts_root, block.header.receipts_root.0.to_vec());
    store!(schema, columns, block_number, Some(block.header.number as u32));
    store!(schema, columns, gas_used, block.header.gas_used);
    store!(schema, columns, gas_limit, block.header.gas_limit);
    store!(schema, columns, extra_data, block.header.extra_data.to_vec());
    store!(schema, columns, logs_bloom, Some(block.header.logs_bloom.to_vec()));
    store!(schema, columns, timestamp, block.header.timestamp as u32);
    store!(schema, columns, difficulty, block.header.difficulty.wrapping_to::<u64>());
    store!(schema, columns, total_difficulty, block.header.total_difficulty);
    store!(schema, columns, base_fee_per_gas, block.header.base_fee_per_gas);
    store!(schema, columns, size, block.header.size.map(|v| v.wrapping_to::<u64>()));
    store!(schema, columns, mix_hash, block.header.mix_hash.map(|x| x.to_vec()));
    store!(schema, columns, nonce, block.header.nonce.map(|x| x.0.to_vec()));
    store!(schema, columns, withdrawals_root, block.header.withdrawals_root.map(|x| x.0.to_vec()));
    store!(schema, columns, blob_gas_used, block.header.blob_gas_used);
    store!(schema, columns, excess_blob_gas, block.header.excess_blob_gas);
    store!(
        schema,
        columns,
        parent_beacon_block_root,
        block.header.parent_beacon_block_root.map(|x| x.to_vec())
    );
    store!(schema, columns, requests_hash, block.header.requests_hash.map(|x| x.to_vec()));
    store!(
        schema,
        columns,
        block_access_list_hash,
        block.header.block_access_list_hash.map(|x| x.to_vec())
    );
    store!(schema, columns, slot_number, block.header.slot_number);
    Ok(())
}
