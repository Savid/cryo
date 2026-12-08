use crate::*;
use alloy::{
    consensus::Eip658Value,
    network::{AnyRpcBlock, AnyTransactionReceipt},
    rpc::types::BlockTransactionsKind,
};
use polars::prelude::*;

/// columns for receipts
#[cryo_to_df::to_df(Datatype::Receipts)]
#[derive(Default)]
pub struct Receipts {
    n_rows: u64,
    block_number: Vec<Option<u32>>,
    transaction_index: Vec<Option<u64>>,
    transaction_hash: Vec<Vec<u8>>,
    contract_address: Vec<Option<Vec<u8>>>,
    cumulative_gas_used: Vec<u64>,
    gas_used: Vec<u64>,
    effective_gas_price: Vec<Option<u64>>,
    blob_gas_used: Vec<Option<u64>>,
    blob_gas_price: Vec<Option<u64>>,
    logs_bloom: Vec<Vec<u8>>,
    status: Vec<Option<bool>>,
    transaction_type: Vec<u32>,
    chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for Receipts {}

#[async_trait::async_trait]
impl CollectByBlock for Receipts {
    type Response = Vec<AnyTransactionReceipt>;

    async fn extract(request: Params, source: Arc<Source>, _: Arc<Query>) -> R<Self::Response> {
        let block_number = request.block_number()?;
        match source.get_block_receipts(block_number).await {
            // a node that does not have the block answers with no receipts, which is also the
            // honest answer for a block with no transactions, so the block decides which it was
            Ok(Some(receipts)) if receipts.is_empty() => {
                let block = source
                    .get_block(block_number, BlockTransactionsKind::Hashes)
                    .await?
                    .ok_or(CollectError::CollectError("block not found".to_string()))?;
                if block.transactions.is_empty() {
                    Ok(receipts)
                } else {
                    Err(CollectError::CollectError(format!(
                        "the node returned no receipts for the {} transactions of block \
                         {block_number}",
                        block.transactions.len()
                    )))
                }
            }
            Ok(Some(receipts)) => Ok(receipts),
            // a node that does not know the block answers with null, which says nothing about
            // whether the block has receipts
            Ok(None) => Err(CollectError::CollectError(format!(
                "eth_getBlockReceipts does not know block {block_number}"
            ))),
            // a node without eth_getBlockReceipts is asked for each receipt in turn, which costs
            // one request per transaction; any other failure is that failure, not a reason to
            // make hundreds of requests
            Err(e) if Source::is_unimplemented(&e) => {
                let block: AnyRpcBlock = source
                    .get_block(block_number, BlockTransactionsKind::Full)
                    .await?
                    .ok_or(CollectError::CollectError("block not found".to_string()))?;
                source.get_tx_receipts(block.into_inner().transactions).await
            }
            Err(e) => Err(e),
        }
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        let schema = query.schemas.get_schema(&Datatype::Receipts)?;
        for receipt in response.iter() {
            process_receipt(receipt, columns, schema);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for Receipts {
    type Response = ();
}

/// process receipt into columns
pub(crate) fn process_receipt(
    receipt: &AnyTransactionReceipt,
    columns: &mut Receipts,
    schema: &Table,
) {
    let envelope = &receipt.inner.inner;
    columns.n_rows += 1;
    store!(schema, columns, block_number, receipt.block_number.map(|number| number as u32));
    store!(schema, columns, transaction_index, receipt.transaction_index);
    store!(schema, columns, transaction_hash, receipt.transaction_hash.to_vec());
    store!(
        schema,
        columns,
        contract_address,
        receipt.contract_address.map(|address| address.to_vec())
    );
    store!(schema, columns, cumulative_gas_used, envelope.cumulative_gas_used());
    store!(schema, columns, gas_used, receipt.gas_used);
    store!(schema, columns, effective_gas_price, u64::try_from(receipt.effective_gas_price).ok());
    store!(schema, columns, blob_gas_used, receipt.blob_gas_used);
    store!(
        schema,
        columns,
        blob_gas_price,
        receipt.blob_gas_price.and_then(|price| u64::try_from(price).ok())
    );
    store!(schema, columns, logs_bloom, envelope.bloom().to_vec());
    store!(schema, columns, status, status(envelope.inner.receipt.status));
    store!(schema, columns, transaction_type, envelope.r#type as u32);
}

/// A receipt from before [EIP-658](https://eips.ethereum.org/EIPS/eip-658) carries the post
/// execution state root instead of a status, so it has no status to report.
pub(crate) fn status(status: Eip658Value) -> Option<bool> {
    match status {
        Eip658Value::Eip658(status) => Some(status),
        Eip658Value::PostState(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnEncoding, Datatype, U256Type};

    fn schema() -> Table {
        Datatype::Receipts
            .table_schema(
                &[U256Type::String],
                &ColumnEncoding::Hex,
                &Some(vec!["all".to_string()]),
                &None,
                &None,
                None,
                None,
            )
            .unwrap()
    }

    fn receipt(fields: &[(&str, serde_json::Value)]) -> AnyTransactionReceipt {
        let json = format!(
            r#"{{
                "type": "0x3",
                "status": "0x1",
                "cumulativeGasUsed": "0xb44c",
                "logs": [],
                "logsBloom": "0x{}",
                "transactionHash": "0x5452dd04188e3d0c0d97c39cd3e139319e0fddfb0687cdccc0deb26a163db3dc",
                "transactionIndex": "0x2",
                "blockHash": "0xb8488c9272c547c45e63ea76cc2d1c927c8f888e2721f790b14db996b6cc6aca",
                "blockNumber": "0x2000000",
                "gasUsed": "0xb44c",
                "effectiveGasPrice": "0x3b9aca00",
                "from": "0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001",
                "to": "0x4200000000000000000000000000000000000015",
                "contractAddress": null
            }}"#,
            "0".repeat(512)
        );
        let mut json: serde_json::Value = serde_json::from_str(&json).unwrap();
        let object = json.as_object_mut().unwrap();
        for (name, value) in fields {
            object.insert((*name).to_string(), value.clone());
        }
        serde_json::from_value(json).unwrap()
    }

    fn collect(receipt: &AnyTransactionReceipt) -> Receipts {
        let mut columns = Receipts::default();
        process_receipt(receipt, &mut columns, &schema());
        columns
    }

    #[test]
    fn a_blob_receipt_keeps_its_blob_fields() {
        let columns =
            collect(&receipt(&[("blobGasUsed", "0x20000".into()), ("blobGasPrice", "0x1".into())]));

        assert_eq!(columns.block_number, vec![Some(33_554_432)]);
        assert_eq!(columns.transaction_index, vec![Some(2)]);
        assert_eq!(columns.cumulative_gas_used, vec![46_156]);
        assert_eq!(columns.gas_used, vec![46_156]);
        assert_eq!(columns.effective_gas_price, vec![Some(1_000_000_000)]);
        assert_eq!(columns.blob_gas_used, vec![Some(131_072)]);
        assert_eq!(columns.blob_gas_price, vec![Some(1)]);
        assert_eq!(columns.status, vec![Some(true)]);
        assert_eq!(columns.transaction_type, vec![3]);
        assert_eq!(columns.contract_address, vec![None]);
        assert_eq!(columns.logs_bloom[0].len(), 256);
    }

    #[test]
    fn a_receipt_from_before_a_fork_leaves_its_later_fields_null() {
        let columns = collect(&receipt(&[("type", "0x0".into())]));

        assert_eq!(columns.blob_gas_used, vec![None]);
        assert_eq!(columns.blob_gas_price, vec![None]);
        assert_eq!(columns.transaction_type, vec![0]);
    }

    #[test]
    fn a_receipt_from_before_eip_658_has_no_status() {
        let columns = collect(&receipt(&[
            ("type", "0x0".into()),
            ("root", "0x29faef0e0bb2c0c0b1ccc8b9d9f9a4e4bdd9ce3b1cb5e0b2d8e5dd38da4b54f6".into()),
            ("status", serde_json::Value::Null),
        ]));

        assert_eq!(columns.status, vec![None]);
    }

    #[test]
    fn a_contract_deployment_reports_the_address_it_created() {
        let columns = collect(&receipt(&[(
            "contractAddress",
            "0x4200000000000000000000000000000000000015".into(),
        )]));

        assert_eq!(
            columns.contract_address[0].as_deref().map(alloy::hex::encode),
            Some("4200000000000000000000000000000000000015".to_string())
        );
    }
}
