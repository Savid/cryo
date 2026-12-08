use crate::*;
use polars::prelude::*;

/// columns for bal accounts
#[cryo_to_df::to_df(Datatype::BalAccounts)]
#[derive(Default)]
pub struct BalAccounts {
    pub(crate) n_rows: u64,
    pub(crate) block_number: Vec<Option<u32>>,
    pub(crate) address: Vec<Vec<u8>>,
    pub(crate) n_storage_changes: Vec<u32>,
    pub(crate) n_storage_reads: Vec<u32>,
    pub(crate) n_balance_changes: Vec<u32>,
    pub(crate) n_nonce_changes: Vec<u32>,
    pub(crate) n_code_changes: Vec<u32>,
    pub(crate) chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for BalAccounts {}

#[async_trait::async_trait]
impl CollectByBlock for BalAccounts {
    type Response = BlockAccessListResponse;

    async fn extract(request: Params, source: Arc<Source>, _: Arc<Query>) -> R<Self::Response> {
        source.get_block_access_list_of_block(request.block_number()? as u32, false).await
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_bal_accounts(&response, columns, &query.schemas)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for BalAccounts {
    type Response = ();
}

/// Every account a block touched, including the ones it only read.
///
/// EIP-7928 lists an account that a block touched without changing or reading any of its state,
/// which the per-change datasets have no row for.
/// One row per account a block accessed, with how many changes of each kind it made.
///
/// EIP-7928 keeps a slot's reads and its changes in separate lists, so `n_storage_reads` counts
/// only the slots the account read, or wrote back to the value they held, and never changed. An
/// account a block touched without changing
/// anything, such as a precompile or the target of a balance read, has a row with every count
/// zero, and no row in any of the per-change datasets.
pub(crate) fn process_bal_accounts(
    response: &BlockAccessListResponse,
    columns: &mut BalAccounts,
    schemas: &Schemas,
) -> R<()> {
    let schema = schemas.get(&Datatype::BalAccounts).ok_or(err("schema not provided"))?;
    let (block_number, _, block_access_list) = response;
    for account in block_access_list.iter() {
        let n_storage_changes: usize =
            account.storage_changes.iter().map(|slot| slot.changes.len()).sum();
        columns.n_rows += 1;
        store!(schema, columns, block_number, *block_number);
        store!(schema, columns, address, account.address.to_vec());
        store!(schema, columns, n_storage_changes, n_storage_changes as u32);
        store!(schema, columns, n_storage_reads, account.storage_reads.len() as u32);
        store!(schema, columns, n_balance_changes, account.balance_changes.len() as u32);
        store!(schema, columns, n_nonce_changes, account.nonce_changes.len() as u32);
        store!(schema, columns, n_code_changes, account.code_changes.len() as u32);
    }
    Ok(())
}
