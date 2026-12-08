use crate::*;
use alloy::primitives::B256;
use polars::prelude::*;

/// columns for bal storage reads
#[cryo_to_df::to_df(Datatype::BalStorageReads)]
#[derive(Default)]
pub struct BalStorageReads {
    pub(crate) n_rows: u64,
    pub(crate) block_number: Vec<Option<u32>>,
    pub(crate) address: Vec<Vec<u8>>,
    pub(crate) slot: Vec<Vec<u8>>,
    pub(crate) chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for BalStorageReads {}

#[async_trait::async_trait]
impl CollectByBlock for BalStorageReads {
    type Response = BlockAccessListResponse;

    async fn extract(request: Params, source: Arc<Source>, _: Arc<Query>) -> R<Self::Response> {
        source.get_block_access_list_of_block(request.block_number()? as u32, false).await
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_bal_storage_reads(&response, columns, &query.schemas)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for BalStorageReads {
    type Response = ();
}

/// The storage slots a block read, or wrote back to the value they held, and never changed, from
/// its EIP-7928 block access list.
///
/// A slot a transaction changed is in `bal_storage_changes` instead; the two lists are disjoint.
pub(crate) fn process_bal_storage_reads(
    response: &BlockAccessListResponse,
    columns: &mut BalStorageReads,
    schemas: &Schemas,
) -> R<()> {
    let schema = schemas.get(&Datatype::BalStorageReads).ok_or(err("schema not provided"))?;
    let (block_number, _, block_access_list) = response;
    for account in block_access_list.iter() {
        for slot in account.storage_reads.iter() {
            columns.n_rows += 1;
            store!(schema, columns, block_number, *block_number);
            store!(schema, columns, address, account.address.to_vec());
            store!(schema, columns, slot, B256::from(*slot).to_vec());
        }
    }
    Ok(())
}
