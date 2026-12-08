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
    ommers_hash: Vec<Vec<u8>>,
    author: Vec<Option<Vec<u8>>>,
    state_root: Vec<Vec<u8>>,
    transactions_root: Vec<Vec<u8>>,
    receipts_root: Vec<Vec<u8>>,
    block_number: Vec<Option<u32>>,
    gas_used: Vec<u64>,
    gas_limit: Vec<u64>,
    extra_data: Vec<Vec<u8>>,
    logs_bloom: Vec<Option<Vec<u8>>>,
    timestamp: Vec<Option<u32>>,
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
    store!(
        schema,
        columns,
        uncles_hash,
        block.uncles.iter().flat_map(|uncle| uncle.to_vec()).collect::<Vec<u8>>()
    );
    store!(schema, columns, ommers_hash, block.header.ommers_hash.to_vec());
    store!(schema, columns, author, Some(block.header.beneficiary.to_vec()));
    store!(schema, columns, state_root, block.header.state_root.0.to_vec());
    store!(schema, columns, transactions_root, block.header.transactions_root.0.to_vec());
    store!(schema, columns, receipts_root, block.header.receipts_root.0.to_vec());
    store!(schema, columns, block_number, Some(block.header.number as u32));
    store!(schema, columns, gas_used, block.header.gas_used);
    store!(schema, columns, gas_limit, block.header.gas_limit);
    store!(schema, columns, extra_data, block.header.extra_data.to_vec());
    store!(schema, columns, logs_bloom, Some(block.header.logs_bloom.to_vec()));
    store!(schema, columns, timestamp, u32::try_from(block.header.timestamp).ok());
    // a difficulty above u64::MAX, which no chain this runs against has reached, saturates rather
    // than wrapping to a small number that reads as a real difficulty
    store!(schema, columns, difficulty, block.header.difficulty.saturating_to::<u64>());
    store!(schema, columns, total_difficulty, block.header.total_difficulty);
    store!(schema, columns, base_fee_per_gas, block.header.base_fee_per_gas);
    store!(schema, columns, size, block.header.size.and_then(|v| u64::try_from(v).ok()));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnEncoding, Datatype, U256Type};

    const BLOCK: &str = r#"{
        "hash": "0xb8488c9272c547c45e63ea76cc2d1c927c8f888e2721f790b14db996b6cc6aca",
        "parentHash": "0x0000000000000000000000000000000000000000000000000000000000000001",
        "sha3Uncles": "0x0000000000000000000000000000000000000000000000000000000000000002",
        "miner": "0x4200000000000000000000000000000000000015",
        "stateRoot": "0x0000000000000000000000000000000000000000000000000000000000000003",
        "transactionsRoot": "0x0000000000000000000000000000000000000000000000000000000000000004",
        "receiptsRoot": "0x0000000000000000000000000000000000000000000000000000000000000005",
        "logsBloom": "0xBLOOM",
        "difficulty": "0x0",
        "number": "0xbb7c01",
        "gasLimit": "0x1c9c380",
        "gasUsed": "0xb44c",
        "timestamp": "0x688a5ce3",
        "extraData": "0x1234",
        "transactions": [],
        "uncles": []
    }"#;

    fn block(fields: &[(&str, serde_json::Value)]) -> AnyRpcBlock {
        let mut json: serde_json::Value =
            serde_json::from_str(&BLOCK.replace("BLOOM", &"0".repeat(512))).unwrap();
        let object = json.as_object_mut().unwrap();
        for (name, value) in fields {
            object.insert((*name).to_string(), value.clone());
        }
        serde_json::from_value(json).unwrap()
    }

    fn collect(block: AnyRpcBlock) -> Blocks {
        let schema = Datatype::Blocks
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
        let mut columns = Blocks::default();
        process_block(block, &mut columns, &schema).unwrap();
        columns
    }

    #[test]
    fn a_glamsterdam_block_carries_its_access_list_hash_and_slot() {
        let columns = collect(block(&[
            ("baseFeePerGas", "0x1".into()),
            ("blobGasUsed", "0xe0000".into()),
            ("excessBlobGas", "0x7a5c0c".into()),
            (
                "blockAccessListHash",
                "0x2bfb9f5ed7a728e1d88418caec9ea1d1e7a3fb2575d0a5d1bc1c20fb7bd723a8".into(),
            ),
            ("slotNumber", "0xb32693".into()),
        ]));

        assert_eq!(columns.block_number, vec![Some(12_286_977)]);
        assert_eq!(columns.base_fee_per_gas, vec![Some(1)]);
        assert_eq!(columns.blob_gas_used, vec![Some(917_504)]);
        assert_eq!(columns.excess_blob_gas, vec![Some(8_018_956)]);
        assert_eq!(columns.slot_number, vec![Some(11_740_819)]);
        assert_eq!(
            columns.block_access_list_hash[0].as_deref().map(alloy::hex::encode),
            Some("2bfb9f5ed7a728e1d88418caec9ea1d1e7a3fb2575d0a5d1bc1c20fb7bd723a8".to_string())
        );
    }

    // a difficulty above u64::MAX used to wrap to a small number that read as a real one
    #[test]
    fn a_difficulty_above_u64_saturates() {
        let columns = collect(block(&[("difficulty", "0x1ffffffffffffffffff".into())]));

        assert_eq!(columns.difficulty, vec![u64::MAX]);
    }

    #[test]
    fn a_block_from_before_a_fork_leaves_its_later_fields_null() {
        let columns = collect(block(&[]));

        assert_eq!(columns.base_fee_per_gas, vec![None]);
        assert_eq!(columns.blob_gas_used, vec![None]);
        assert_eq!(columns.difficulty, vec![0]);
        assert_eq!(columns.excess_blob_gas, vec![None]);
        assert_eq!(columns.parent_beacon_block_root, vec![None]);
        assert_eq!(columns.requests_hash, vec![None]);
        assert_eq!(columns.block_access_list_hash, vec![None]);
        assert_eq!(columns.slot_number, vec![None]);
        assert_eq!(columns.extra_data, vec![vec![0x12, 0x34]]);
        // a block with no uncles has no uncle hashes, but its header still commits to the list
        assert_eq!(columns.uncles_hash[0], Vec::<u8>::new());
        assert_eq!(
            columns.ommers_hash[0].as_slice(),
            &[
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x02
            ]
        );
    }
}
