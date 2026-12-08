use crate::*;
use polars::prelude::*;

/// columns for bal code changes
#[cryo_to_df::to_df(Datatype::BalCodeChanges)]
#[derive(Default)]
pub struct BalCodeChanges {
    pub(crate) n_rows: u64,
    pub(crate) block_number: Vec<Option<u32>>,
    pub(crate) block_access_index: Vec<u64>,
    pub(crate) transaction_index: Vec<Option<u32>>,
    pub(crate) transaction_hash: Vec<Option<Vec<u8>>>,
    pub(crate) address: Vec<Vec<u8>>,
    pub(crate) new_code: Vec<Vec<u8>>,
    pub(crate) chain_id: Vec<u64>,
}

#[async_trait::async_trait]
impl Dataset for BalCodeChanges {}

#[async_trait::async_trait]
impl CollectByBlock for BalCodeChanges {
    type Response = BlockAccessListResponse;

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let schema = query.schemas.get_schema(&Datatype::BalCodeChanges)?;
        let include_transactions =
            schema.has_column("transaction_index") | schema.has_column("transaction_hash");
        source
            .get_block_access_list_of_block(request.block_number()? as u32, include_transactions)
            .await
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        process_bal_code_changes(&response, columns, &query.schemas)
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for BalCodeChanges {
    type Response = ();
}

pub(crate) fn process_bal_code_changes(
    response: &BlockAccessListResponse,
    columns: &mut BalCodeChanges,
    schemas: &Schemas,
) -> R<()> {
    let schema = schemas.get(&Datatype::BalCodeChanges).ok_or(err("schema not provided"))?;
    let (block_number, transactions, block_access_list) = response;
    for account in block_access_list.iter() {
        for change in account.code_changes.iter() {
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
            store!(schema, columns, new_code, change.new_code().to_vec());
        }
    }
    Ok(())
}
