use crate::*;
use alloy::{network::AnyRpcBlock, rpc::types::BlockTransactionsKind};
use polars::prelude::*;

/// columns for withdrawals
#[cryo_to_df::to_df(Datatype::Withdrawals)]
#[derive(Default)]
pub struct Withdrawals {
    n_rows: u64,
    block_number: Vec<Option<u32>>,
    withdrawal_index: Vec<u64>,
    validator_index: Vec<u64>,
    address: Vec<Vec<u8>>,
    amount: Vec<u64>,
    chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for Withdrawals {
    fn default_sort() -> Option<Vec<&'static str>> {
        Some(vec!["block_number", "withdrawal_index"])
    }
}

#[async_trait::async_trait]
impl CollectByBlock for Withdrawals {
    type Response = AnyRpcBlock;

    async fn extract(request: Params, source: Arc<Source>, _: Arc<Query>) -> R<Self::Response> {
        source
            .get_block(request.block_number()?, BlockTransactionsKind::Hashes)
            .await?
            .ok_or(CollectError::CollectError("block not found".to_string()))
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        let schema = query.schemas.get_schema(&Datatype::Withdrawals)?;
        process_withdrawals(&response, columns, schema);
        Ok(())
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for Withdrawals {
    type Response = ();
}

/// The validator withdrawals a block paid out.
///
/// `amount` is what the block reports, which is not in wei like every other value column: on
/// Ethereum it is Gwei of ETH, credited to the address outside transaction execution, so it
/// appears in no trace and in no state diff. Other chains pay out something else; on Gnosis it is
/// a claim on mGNO, and the address's balance does not change.
///
/// A block from before [EIP-4895](https://eips.ethereum.org/EIPS/eip-4895) carries no
/// withdrawals at all, and has no rows rather than empty ones.
pub(crate) fn process_withdrawals(block: &AnyRpcBlock, columns: &mut Withdrawals, schema: &Table) {
    let Some(withdrawals) = block.withdrawals.as_ref() else { return };
    let block_number = block.header.number as u32;
    for withdrawal in withdrawals.iter() {
        columns.n_rows += 1;
        store!(schema, columns, block_number, Some(block_number));
        store!(schema, columns, withdrawal_index, withdrawal.index);
        store!(schema, columns, validator_index, withdrawal.validator_index);
        store!(schema, columns, address, withdrawal.address.to_vec());
        store!(schema, columns, amount, withdrawal.amount);
    }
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

    fn collect(block: &AnyRpcBlock) -> Withdrawals {
        let schema = Datatype::Withdrawals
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
        let mut columns = Withdrawals::default();
        process_withdrawals(block, &mut columns, &schema);
        columns
    }

    #[test]
    fn a_post_shanghai_block_reports_every_withdrawal_in_gwei() {
        let columns = collect(&block(&[(
            "withdrawals",
            serde_json::json!([
                {
                    "index": "0x1",
                    "validatorIndex": "0x2",
                    "address": "0x4200000000000000000000000000000000000015",
                    "amount": "0x3b9aca00"
                },
                {
                    "index": "0x2",
                    "validatorIndex": "0x3",
                    "address": "0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001",
                    "amount": "0x0"
                }
            ]),
        )]));

        assert_eq!(columns.n_rows, 2);
        assert_eq!(columns.block_number, vec![Some(12_286_977), Some(12_286_977)]);
        assert_eq!(columns.withdrawal_index, vec![1, 2]);
        assert_eq!(columns.validator_index, vec![2, 3]);
        assert_eq!(columns.amount, vec![1_000_000_000, 0]);
        assert_eq!(
            columns.address[0..1].iter().map(alloy::hex::encode).collect::<Vec<_>>(),
            vec!["4200000000000000000000000000000000000015".to_string()]
        );
    }

    #[test]
    fn a_pre_shanghai_block_has_no_withdrawals() {
        let columns = collect(&block(&[]));

        assert_eq!(columns.n_rows, 0);
        assert!(columns.withdrawal_index.is_empty());
    }
}
