use crate::*;
use alloy::{
    eips::eip7928::{BlockAccessIndex, BlockAccessList, BlockAccessPhase},
    primitives::B256,
};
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

/// the block access list of a block, with the block's transaction hashes when they were fetched
pub(crate) type BlockAccessListResponse = (Option<u32>, Option<Vec<B256>>, BlockAccessList);

/// position of the transaction a block access index names, absent for the system changes
///
/// EIP-7928 reserves block access index `0` for pre-execution system changes and index
/// `n_transactions + 1` for post-execution system changes, so these indices name no transaction.
/// Without the block's transactions, a transaction index cannot be told apart from the
/// post-execution index.
pub(crate) fn bal_transaction(
    block_access_index: BlockAccessIndex,
    transactions: &Option<Vec<B256>>,
) -> Option<usize> {
    let transactions = transactions.as_ref()?;
    match block_access_index.phase(transactions.len())? {
        BlockAccessPhase::Transaction(transaction_index) => Some(transaction_index),
        BlockAccessPhase::PreExecution | BlockAccessPhase::PostExecution => None,
    }
}

/// transaction index of a block access index, set only for indices of transaction executions
pub(crate) fn bal_transaction_index(
    block_access_index: BlockAccessIndex,
    transactions: &Option<Vec<B256>>,
) -> Option<u32> {
    bal_transaction(block_access_index, transactions).and_then(|index| u32::try_from(index).ok())
}

/// hash of the transaction a block access index names, absent for the system changes
pub(crate) fn bal_transaction_hash(
    block_access_index: BlockAccessIndex,
    transactions: &Option<Vec<B256>>,
) -> Option<Vec<u8>> {
    let index = bal_transaction(block_access_index, transactions)?;
    transactions.as_ref()?.get(index).map(|hash| hash.to_vec())
}

#[async_trait::async_trait]
impl CollectByBlock for BlockAccessLists {
    type Response = BlockAccessListResponse;

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let include_transactions =
            MultiDatatype::BlockAccessLists.datatypes().iter().any(|datatype| {
                query.schemas.get(datatype).is_some_and(|schema| {
                    schema.has_column("transaction_index") | schema.has_column("transaction_hash")
                })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn transactions() -> Option<Vec<B256>> {
        Some(vec![B256::with_last_byte(1), B256::with_last_byte(2)])
    }

    #[test]
    fn only_the_indices_of_transactions_name_a_transaction() {
        let indices: Vec<_> = (0..4).map(BlockAccessIndex::new).collect();

        let found: Vec<_> =
            indices.iter().map(|index| bal_transaction_index(*index, &transactions())).collect();

        // index 0 is the pre-execution system changes and index 3 the post-execution ones
        assert_eq!(found, vec![None, Some(0), Some(1), None]);
    }

    #[test]
    fn a_transaction_index_names_the_hash_at_that_position() {
        let found: Vec<_> = (0..4)
            .map(|index| bal_transaction_hash(BlockAccessIndex::new(index), &transactions()))
            .collect();

        assert_eq!(
            found,
            vec![
                None,
                Some(B256::with_last_byte(1).to_vec()),
                Some(B256::with_last_byte(2).to_vec()),
                None
            ]
        );
    }

    #[test]
    fn without_the_block_no_index_names_a_transaction() {
        let found = bal_transaction_index(BlockAccessIndex::new(1), &None);

        assert_eq!(found, None);
    }
}
