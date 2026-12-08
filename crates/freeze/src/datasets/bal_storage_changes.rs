use crate::*;
use alloy::primitives::B256;
use polars::prelude::*;

/// columns for bal storage changes
#[cryo_to_df::to_df(Datatype::BalStorageChanges)]
#[derive(Default)]
pub struct BalStorageChanges {
    pub(crate) n_rows: u64,
    pub(crate) block_number: Vec<Option<u32>>,
    pub(crate) block_access_index: Vec<u64>,
    pub(crate) transaction_index: Vec<Option<u32>>,
    pub(crate) transaction_hash: Vec<Option<Vec<u8>>>,
    pub(crate) address: Vec<Vec<u8>>,
    pub(crate) slot: Vec<Vec<u8>>,
    pub(crate) new_value: Vec<Vec<u8>>,
    pub(crate) chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for BalStorageChanges {}

#[async_trait::async_trait]
impl CollectByBlock for BalStorageChanges {
    type Response = BlockAccessListResponse;

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let schema = query.schemas.get_schema(&Datatype::BalStorageChanges)?;
        let include_transactions =
            schema.has_column("transaction_index") | schema.has_column("transaction_hash");
        source
            .get_block_access_list_of_block(request.block_number()? as u32, include_transactions)
            .await
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_bal_storage_changes(&response, columns, &query.schemas)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for BalStorageChanges {
    type Response = ();
}

pub(crate) fn process_bal_storage_changes(
    response: &BlockAccessListResponse,
    columns: &mut BalStorageChanges,
    schemas: &Schemas,
) -> R<()> {
    let schema = schemas.get(&Datatype::BalStorageChanges).ok_or(err("schema not provided"))?;
    let (block_number, transactions, block_access_list) = response;
    for account in block_access_list.iter() {
        for slot_changes in account.storage_changes.iter() {
            for change in slot_changes.changes.iter() {
                columns.n_rows += 1;
                store!(schema, columns, block_number, *block_number);
                store!(schema, columns, block_access_index, change.block_access_index.get());
                store!(
                    schema,
                    columns,
                    transaction_index,
                    bal_transaction_index(change.block_access_index, transactions)
                );
                store!(
                    schema,
                    columns,
                    transaction_hash,
                    bal_transaction_hash(change.block_access_index, transactions)
                );
                store!(schema, columns, address, account.address.to_vec());
                store!(schema, columns, slot, B256::from(slot_changes.slot).to_vec());
                store!(schema, columns, new_value, B256::from(change.new_value).to_vec());
            }
        }
    }
    Ok(())
}
