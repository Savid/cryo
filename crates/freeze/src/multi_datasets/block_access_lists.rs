use crate::*;
use polars::prelude::*;
use std::collections::HashMap;

/// EIP-7928 block access list datasets, collected with one `eth_getBlockAccessList` call per block
#[derive(Default)]
pub struct BlockAccessLists(
    bal_accounts::BalAccounts,
    bal_balance_changes::BalBalanceChanges,
    bal_code_changes::BalCodeChanges,
    bal_nonce_changes::BalNonceChanges,
    bal_storage_changes::BalStorageChanges,
    bal_storage_reads::BalStorageReads,
);

impl ToDataFrames for BlockAccessLists {
    fn create_dfs(
        self,
        schemas: &HashMap<Datatype, Table>,
        chain_id: u64,
    ) -> R<HashMap<Datatype, DataFrame>> {
        let BlockAccessLists(accounts, balances, codes, nonces, storages, storage_reads) = self;
        let mut output = HashMap::new();
        if schemas.contains_key(&Datatype::BalAccounts) {
            output.extend(accounts.create_dfs(schemas, chain_id)?);
        }
        if schemas.contains_key(&Datatype::BalBalanceChanges) {
            output.extend(balances.create_dfs(schemas, chain_id)?);
        }
        if schemas.contains_key(&Datatype::BalCodeChanges) {
            output.extend(codes.create_dfs(schemas, chain_id)?);
        }
        if schemas.contains_key(&Datatype::BalNonceChanges) {
            output.extend(nonces.create_dfs(schemas, chain_id)?);
        }
        if schemas.contains_key(&Datatype::BalStorageChanges) {
            output.extend(storages.create_dfs(schemas, chain_id)?);
        }
        if schemas.contains_key(&Datatype::BalStorageReads) {
            output.extend(storage_reads.create_dfs(schemas, chain_id)?);
        }
        Ok(output)
    }
}

#[async_trait::async_trait]
impl CollectByBlock for BlockAccessLists {
    type Response = BlockAccessListResponse;

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let include_transactions = query.schemas.values().any(|schema| {
            schema.has_column("transaction_index") | schema.has_column("transaction_hash")
        });
        source
            .get_block_access_list_of_block(request.block_number()? as u32, include_transactions)
            .await
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_block_access_lists(&response, columns, &query.schemas)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for BlockAccessLists {
    type Response = ();
}

fn process_block_access_lists(
    response: &BlockAccessListResponse,
    columns: &mut BlockAccessLists,
    schemas: &Schemas,
) -> R<()> {
    let BlockAccessLists(accounts, balances, codes, nonces, storages, storage_reads) = columns;
    if schemas.contains_key(&Datatype::BalAccounts) {
        bal_accounts::process_bal_accounts(response, accounts, schemas)?;
    }
    if schemas.contains_key(&Datatype::BalBalanceChanges) {
        bal_balance_changes::process_bal_balance_changes(response, balances, schemas)?;
    }
    if schemas.contains_key(&Datatype::BalCodeChanges) {
        bal_code_changes::process_bal_code_changes(response, codes, schemas)?;
    }
    if schemas.contains_key(&Datatype::BalNonceChanges) {
        bal_nonce_changes::process_bal_nonce_changes(response, nonces, schemas)?;
    }
    if schemas.contains_key(&Datatype::BalStorageChanges) {
        bal_storage_changes::process_bal_storage_changes(response, storages, schemas)?;
    }
    if schemas.contains_key(&Datatype::BalStorageReads) {
        bal_storage_reads::process_bal_storage_reads(response, storage_reads, schemas)?;
    }
    Ok(())
}
