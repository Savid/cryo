use crate::*;
use alloy::{
    consensus::{Transaction as ConsensusTransaction, TxEip8141, TxEnvelope, Typed2718},
    eips::{eip2718::Encodable2718, eip2930::AccessListItem, eip7702::SignedAuthorization},
    network::{
        AnyRpcBlock, AnyRpcTransaction, AnyTransactionReceipt, AnyTxEnvelope, TransactionResponse,
    },
    primitives::{Address, B256, Bytes, TxKind, U128, U256},
    rpc::types::{BlockTransactions, BlockTransactionsKind},
    serde::OtherFields,
};
use polars::prelude::*;

/// columns for transactions
#[cryo_to_df::to_df(Datatype::Transactions)]
#[derive(Default)]
pub struct Transactions {
    n_rows: u64,
    block_number: Vec<Option<u32>>,
    transaction_index: Vec<Option<u64>>,
    transaction_hash: Vec<Vec<u8>>,
    nonce: Vec<u64>,
    from_address: Vec<Vec<u8>>,
    to_address: Vec<Option<Vec<u8>>>,
    value: Vec<U256>,
    input: Vec<Vec<u8>>,
    gas_limit: Vec<Option<u64>>,
    gas_used: Vec<Option<u64>>,
    gas_price: Vec<Option<u64>>,
    transaction_type: Vec<u32>,
    max_priority_fee_per_gas: Vec<Option<u64>>,
    max_fee_per_gas: Vec<Option<u64>>,
    max_fee_per_blob_gas: Vec<Option<u64>>,
    blob_versioned_hashes: Vec<Option<Vec<u8>>>,
    n_access_list_addresses: Vec<Option<u32>>,
    access_list_addresses: Vec<Option<Vec<u8>>>,
    access_list_storage_key_counts: Vec<Option<Vec<u8>>>,
    access_list_storage_keys: Vec<Option<Vec<u8>>>,
    n_authorizations: Vec<Option<u32>>,
    authorization_chain_ids: Vec<Option<Vec<u8>>>,
    authorization_addresses: Vec<Option<Vec<u8>>>,
    authorization_nonces: Vec<Option<Vec<u8>>>,
    authorization_authorities: Vec<Option<Vec<u8>>>,
    success: Vec<Option<bool>>,
    n_input_bytes: Vec<u32>,
    n_input_zero_bytes: Vec<u32>,
    n_input_nonzero_bytes: Vec<u32>,
    n_rlp_bytes: Vec<Option<u32>>,
    block_hash: Vec<Vec<u8>>,
    chain_id: Vec<u64>,
    timestamp: Vec<Option<u32>>,
    r: Vec<Option<Vec<u8>>>,
    s: Vec<Option<Vec<u8>>>,
    v: Vec<Option<bool>>,
}

#[async_trait::async_trait]
impl Dataset for Transactions {
    fn aliases() -> Vec<&'static str> {
        vec!["txs"]
    }

    fn default_columns() -> Option<Vec<&'static str>> {
        Some(vec![
            "block_number",
            "transaction_index",
            "transaction_hash",
            "nonce",
            "from_address",
            "to_address",
            "value",
            "input",
            "gas_limit",
            "gas_used",
            "gas_price",
            "transaction_type",
            "max_priority_fee_per_gas",
            "max_fee_per_gas",
            "success",
            "n_input_bytes",
            "n_input_zero_bytes",
            "n_input_nonzero_bytes",
            "chain_id",
        ])
    }

    fn optional_parameters() -> Vec<Dim> {
        vec![Dim::FromAddress, Dim::ToAddress]
    }
}

/// tuple representing transaction and optional receipt
pub type TransactionAndReceipt = (AnyRpcTransaction, Option<AnyTransactionReceipt>);

#[async_trait::async_trait]
impl CollectByBlock for Transactions {
    type Response = (AnyRpcBlock, Vec<TransactionAndReceipt>, bool);

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let block = source
            .get_block(request.block_number()?, BlockTransactionsKind::Full)
            .await?
            .ok_or(CollectError::CollectError("block not found".to_string()))?;
        let schema = query.schemas.get_schema(&Datatype::Transactions)?;

        // 1. collect transactions and filter them if optional parameters are supplied
        // filter by from_address
        let from_filter: Box<dyn Fn(&AnyRpcTransaction) -> bool + Send> =
            if let Some(from_address) = &request.from_address {
                Box::new(move |tx| tx.from() == Address::from_slice(from_address))
            } else {
                Box::new(|_| true)
            };
        // filter by to_address
        let to_filter: Box<dyn Fn(&AnyRpcTransaction) -> bool + Send> =
            if let Some(to_address) = &request.to_address {
                Box::new(move |tx| match tx.kind() {
                    TxKind::Create => false,
                    TxKind::Call(address) => address == Address::from_slice(to_address),
                })
            } else {
                Box::new(|_| true)
            };
        let transactions: Vec<AnyRpcTransaction> = block
            .transactions
            .clone()
            .as_transactions()
            .ok_or_else(|| err("block has no full transactions"))?
            .iter()
            .filter(|&x| from_filter(x))
            .filter(|&x| to_filter(x))
            .cloned()
            .collect();

        // 2. collect receipts if necessary
        // if transactions are filtered fetch by set of transaction hashes, else fetch all receipts
        // in block
        let receipts: Vec<Option<_>> =
            if schema.has_column("gas_used") | schema.has_column("success") {
                // receipts required
                let receipts = if request.from_address.is_some() || request.to_address.is_some() {
                    source.get_tx_receipts(BlockTransactions::Full(transactions.clone())).await?
                } else {
                    source.get_tx_receipts_in_block(&block).await?
                };
                receipts.into_iter().map(Some).collect()
            } else {
                vec![None; block.transactions.len()]
            };

        if receipts.len() != transactions.len() {
            return Err(CollectError::CollectError(format!(
                "the node returned {} receipts for the {} transactions of block {}",
                receipts.len(),
                transactions.len(),
                block.header.number
            )));
        }

        let transactions_with_receips = transactions.into_iter().zip(receipts).collect();
        Ok((block, transactions_with_receips, query.exclude_failed))
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        let schema = query.schemas.get_schema(&Datatype::Transactions)?;
        let (block, transactions_with_receipts, exclude_failed) = response;
        for (tx, receipt) in transactions_with_receipts.into_iter() {
            let gas_price = get_gas_price(&block, &tx, receipt.as_ref());
            process_transaction(
                tx,
                receipt,
                columns,
                schema,
                exclude_failed,
                u32::try_from(block.header.timestamp).ok(),
                gas_price,
            )?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for Transactions {
    type Response = (TransactionAndReceipt, AnyRpcBlock, bool, Option<u32>);

    async fn extract(request: Params, source: Arc<Source>, query: Arc<Query>) -> R<Self::Response> {
        let tx_hash = request.ethers_transaction_hash()?;
        let schema = query.schemas.get_schema(&Datatype::Transactions)?;
        let transaction = source
            .get_transaction_by_hash(tx_hash)
            .await?
            .ok_or(CollectError::CollectError("transaction not found".to_string()))?;
        let receipt = if schema.has_column("gas_used") {
            source.get_transaction_receipt(tx_hash).await?
        } else {
            None
        };

        let block_number = transaction
            .block_number
            .ok_or(CollectError::CollectError("no block number for tx".to_string()))?;

        let block = source
            .get_block(block_number, BlockTransactionsKind::Hashes)
            .await?
            .ok_or(CollectError::CollectError("block not found".to_string()))?;

        let timestamp = u32::try_from(block.header.timestamp).ok();

        Ok(((transaction, receipt), block, query.exclude_failed, timestamp))
    }

    fn transform(response: Self::Response, columns: &mut Self, query: &Arc<Query>) -> R<()> {
        let schema = query.schemas.get_schema(&Datatype::Transactions)?;
        let ((transaction, receipt), block, exclude_failed, timestamp) = response;
        let gas_price = get_gas_price(&block, &transaction, receipt.as_ref());
        process_transaction(
            transaction,
            receipt,
            columns,
            schema,
            exclude_failed,
            timestamp,
            gas_price,
        )?;
        Ok(())
    }
}

pub(crate) fn process_transaction(
    tx: AnyRpcTransaction,
    receipt: Option<AnyTransactionReceipt>,
    columns: &mut Transactions,
    schema: &Table,
    exclude_failed: bool,
    timestamp: Option<u32>,
    gas_price: Option<u64>,
) -> R<()> {
    let success = if exclude_failed | schema.has_column("success") {
        let success = tx_success(&receipt)?;
        if exclude_failed & (success == Some(false)) {
            return Ok(());
        }
        success
    } else {
        None
    };

    if let Some(receipt) = receipt.as_ref() &&
        receipt.transaction_hash != tx.tx_hash()
    {
        return Err(err("a receipt does not belong to the transaction it was paired with"));
    }

    let view = TransactionView::of(&tx);
    let input = view.input();

    columns.n_rows += 1;
    store!(schema, columns, block_number, tx.block_number.map(|x| x as u32));
    store!(schema, columns, transaction_index, tx.transaction_index);
    store!(schema, columns, transaction_hash, tx.tx_hash().to_vec());
    store!(schema, columns, from_address, tx.from().to_vec());
    store!(schema, columns, to_address, view.to_address());
    store!(schema, columns, nonce, view.nonce());
    store!(schema, columns, value, view.value());
    store!(schema, columns, gas_limit, view.gas_limit());
    store!(schema, columns, success, success);
    if schema.has_column("n_input_bytes") |
        schema.has_column("n_input_zero_bytes") |
        schema.has_column("n_input_nonzero_bytes")
    {
        let n_input_bytes = input.len() as u32;
        let n_input_zero_bytes = input.iter().filter(|&&x| x == 0).count() as u32;
        store!(schema, columns, n_input_bytes, n_input_bytes);
        store!(schema, columns, n_input_zero_bytes, n_input_zero_bytes);
        store!(schema, columns, n_input_nonzero_bytes, n_input_bytes - n_input_zero_bytes);
    }
    store!(schema, columns, input, input);
    // in alloy eip2718_encoded_length is rlp_encoded_length
    store!(schema, columns, n_rlp_bytes, view.encoded_length());
    store!(schema, columns, gas_used, receipt.as_ref().map(|r| r.gas_used()));
    store!(schema, columns, gas_price, gas_price);
    store!(schema, columns, transaction_type, tx.ty() as u32);
    store!(schema, columns, max_fee_per_gas, view.max_fee_per_gas());
    store!(schema, columns, max_priority_fee_per_gas, view.max_priority_fee_per_gas());
    store!(schema, columns, max_fee_per_blob_gas, view.max_fee_per_blob_gas());
    store!(schema, columns, blob_versioned_hashes, view.blob_versioned_hashes());
    let access_list = view.access_list();
    store!(
        schema,
        columns,
        n_access_list_addresses,
        access_list.as_ref().map(|items| items.len() as u32)
    );
    store!(
        schema,
        columns,
        access_list_addresses,
        access_list
            .as_ref()
            .map(|items| items.iter().flat_map(|item| item.address.to_vec()).collect())
    );
    store!(
        schema,
        columns,
        access_list_storage_key_counts,
        access_list.as_ref().map(|items| items
            .iter()
            .flat_map(|item| (item.storage_keys.len() as u32).to_be_bytes())
            .collect())
    );
    store!(
        schema,
        columns,
        access_list_storage_keys,
        access_list.as_ref().map(|items| items
            .iter()
            .flat_map(|item| item.storage_keys.iter().flat_map(|key| key.to_vec()))
            .collect())
    );

    let authorizations = view.authorizations();
    store!(
        schema,
        columns,
        n_authorizations,
        authorizations.as_ref().map(|authorizations| authorizations.len() as u32)
    );
    store!(schema, columns, authorization_chain_ids, concatenated(&authorizations, chain_id));
    store!(schema, columns, authorization_addresses, concatenated(&authorizations, address));
    store!(schema, columns, authorization_nonces, concatenated(&authorizations, nonce));
    store!(schema, columns, authorization_authorities, concatenated(&authorizations, authority));
    store!(schema, columns, timestamp, timestamp);
    store!(schema, columns, block_hash, tx.block_hash.unwrap_or_default().to_vec());

    let signature = view.signature();
    store!(schema, columns, v, signature.map(|signature| signature.v()));
    store!(schema, columns, r, signature.map(|signature| signature.r().to_vec_u8()));
    store!(schema, columns, s, signature.map(|signature| signature.s().to_vec_u8()));

    Ok(())
}

/// How a transaction's columns are read.
///
/// A type the Ethereum envelope knows is read from its envelope. An EIP-8141 frame transaction
/// executes a list of frames under one gas reservation and one fee budget, so it has no single
/// recipient, value, input or ECDSA signature, and its gas limit and per-gas cap are the ones
/// `alloy_consensus::TxEip8141` derives. A transaction of any other unknown type is read from the
/// JSON fields the node sent, and a field it did not send stays null rather than becoming zero.
enum TransactionView<'a> {
    Ethereum(&'a TxEnvelope),
    Frame(Box<TxEip8141>),
    Unknown(&'a OtherFields),
}

impl<'a> TransactionView<'a> {
    fn of(tx: &'a AnyRpcTransaction) -> Self {
        match tx.inner.inner.inner() {
            AnyTxEnvelope::Ethereum(envelope) => Self::Ethereum(envelope),
            AnyTxEnvelope::Unknown(envelope) => {
                let fields = envelope.inner.fields();
                if envelope.ty() == TxEip8141::tx_type() &&
                    let Ok(mut value) = serde_json::to_value(fields)
                {
                    nest_frame_limits(&mut value);
                    if let Ok(frame) = serde_json::from_value::<TxEip8141>(value) {
                        return Self::Frame(Box::new(frame))
                    }
                }
                Self::Unknown(fields)
            }
        }
    }

    fn signature(&self) -> Option<&alloy::primitives::Signature> {
        match self {
            Self::Ethereum(envelope) => Some((*envelope).signature()),
            Self::Frame(_) | Self::Unknown(_) => None,
        }
    }

    fn input(&self) -> Vec<u8> {
        match self {
            Self::Ethereum(envelope) => (*envelope).input().to_vec(),
            Self::Frame(_) => Vec::new(),
            Self::Unknown(fields) => bytes(fields, "input").unwrap_or_default(),
        }
    }

    fn to_address(&self) -> Option<Vec<u8>> {
        let kind = match self {
            Self::Ethereum(envelope) => (*envelope).kind(),
            // a frame transaction calls one target per frame, so it has no single recipient
            Self::Frame(_) => return None,
            Self::Unknown(fields) => {
                return bytes(fields, "to").filter(|address| !address.is_empty())
            }
        };
        match kind {
            TxKind::Create => None,
            TxKind::Call(address) => Some(address.to_vec()),
        }
    }

    fn nonce(&self) -> u64 {
        match self {
            Self::Ethereum(envelope) => (*envelope).nonce(),
            Self::Frame(frame) => frame.nonce,
            Self::Unknown(fields) => quantity(fields, "nonce").unwrap_or_default(),
        }
    }

    fn value(&self) -> U256 {
        match self {
            Self::Ethereum(envelope) => (*envelope).value(),
            Self::Frame(_) => U256::ZERO,
            Self::Unknown(fields) => {
                fields.get_deserialized::<U256>("value").and_then(Result::ok).unwrap_or(U256::ZERO)
            }
        }
    }

    fn gas_limit(&self) -> Option<u64> {
        match self {
            Self::Ethereum(envelope) => Some((*envelope).gas_limit()),
            Self::Frame(frame) => Some(frame.gas_limit()),
            Self::Unknown(fields) => quantity(fields, "gas"),
        }
    }

    fn max_fee_per_gas(&self) -> Option<u64> {
        match self {
            // a legacy or access list transaction signs a gas price, not a fee cap
            Self::Ethereum(envelope) if matches!((*envelope).ty(), 0 | 1) => None,
            Self::Ethereum(envelope) => u64::try_from((*envelope).max_fee_per_gas()).ok(),
            Self::Frame(frame) => u64::try_from(frame.max_fee_per_gas()).ok(),
            Self::Unknown(fields) => quantity(fields, "maxFeePerGas"),
        }
    }

    fn max_priority_fee_per_gas(&self) -> Option<u64> {
        match self {
            Self::Ethereum(envelope) => {
                (*envelope).max_priority_fee_per_gas().and_then(|value| u64::try_from(value).ok())
            }
            Self::Frame(frame) => {
                frame.max_priority_fee_per_gas().and_then(|value| u64::try_from(value).ok())
            }
            Self::Unknown(fields) => quantity(fields, "maxPriorityFeePerGas"),
        }
    }

    fn max_fee_per_blob_gas(&self) -> Option<u64> {
        match self {
            Self::Ethereum(envelope) => {
                (*envelope).max_fee_per_blob_gas().and_then(|value| u64::try_from(value).ok())
            }
            // an EIP-8141 transaction funds its blobs out of one fee budget, signing no blob cap
            Self::Frame(_) => None,
            Self::Unknown(fields) => quantity(fields, "maxFeePerBlobGas"),
        }
    }

    fn blob_versioned_hashes(&self) -> Option<Vec<u8>> {
        let hashes = match self {
            Self::Ethereum(envelope) => (*envelope).blob_versioned_hashes()?.to_vec(),
            Self::Frame(frame) => frame.blob_versioned_hashes.clone(),
            Self::Unknown(fields) => {
                fields.get_deserialized::<Vec<B256>>("blobVersionedHashes").and_then(Result::ok)?
            }
        };
        if hashes.is_empty() {
            return None
        }
        Some(hashes.iter().flat_map(|hash| hash.to_vec()).collect())
    }

    /// The EIP-2930 access list a transaction signed, absent for a type that signs none.
    ///
    /// The addresses and the storage keys are each concatenated at their own fixed width, and the
    /// key counts say how many keys belong to each address, so the keys split per address.
    fn access_list(&self) -> Option<Vec<AccessListItem>> {
        match self {
            Self::Ethereum(envelope) => (*envelope).access_list().map(|list| list.0.clone()),
            Self::Frame(_) => None,
            Self::Unknown(fields) => {
                fields.get_deserialized::<Vec<AccessListItem>>("accessList").and_then(Result::ok)
            }
        }
    }

    fn authorizations(&self) -> Option<Vec<SignedAuthorization>> {
        match self {
            Self::Ethereum(envelope) => (*envelope).authorization_list().map(<[_]>::to_vec),
            Self::Frame(_) => None,
            Self::Unknown(fields) => fields
                .get_deserialized::<Vec<SignedAuthorization>>("authorizationList")
                .and_then(Result::ok),
        }
    }

    fn encoded_length(&self) -> Option<u32> {
        match self {
            Self::Ethereum(envelope) => Some((*envelope).eip2718_encoded_length() as u32),
            Self::Frame(frame) => Some(frame.encode_2718_len() as u32),
            Self::Unknown(_) => None,
        }
    }
}

/// Moves a frame's gas limits under the `limits` object `alloy_eips::eip8141::Frame` expects.
///
/// Execution clients name them next to the frame instead, as `executionGas` and `stateGas` or as
/// `gasLimit` and `stateGasLimit`.
fn nest_frame_limits(transaction: &mut serde_json::Value) {
    let Some(frames) = transaction.get_mut("frames").and_then(serde_json::Value::as_array_mut)
    else {
        return
    };
    for frame in frames {
        let Some(frame) = frame.as_object_mut() else { continue };
        if frame.contains_key("limits") {
            continue
        }
        let execution = ["executionGas", "gasLimit"].iter().find_map(|name| frame.remove(*name));
        let state = ["stateGas", "stateGasLimit"].iter().find_map(|name| frame.remove(*name));
        if let (Some(execution), Some(state)) = (execution, state) {
            frame.insert(
                "limits".to_string(),
                serde_json::json!({ "execution": execution, "state": state }),
            );
        }
    }
}

/// An EIP-7702 authorisation list, one field of every entry concatenated.
///
/// Each entry contributes the same number of bytes, so the column splits back into entries by
/// width, and `n_authorizations` says how many to expect.
fn concatenated(
    authorizations: &Option<Vec<SignedAuthorization>>,
    field: fn(&SignedAuthorization) -> Vec<u8>,
) -> Option<Vec<u8>> {
    let authorizations = authorizations.as_ref()?;
    Some(authorizations.iter().flat_map(field).collect())
}

fn chain_id(authorization: &SignedAuthorization) -> Vec<u8> {
    authorization.chain_id.to_be_bytes::<32>().to_vec()
}

fn address(authorization: &SignedAuthorization) -> Vec<u8> {
    authorization.address.to_vec()
}

fn nonce(authorization: &SignedAuthorization) -> Vec<u8> {
    authorization.nonce.to_be_bytes().to_vec()
}

/// The account an authorisation delegates, recovered from its signature.
///
/// An entry whose signature does not recover, which the protocol ignores rather than rejecting the
/// transaction for, contributes the zero address so that the column still splits by width.
///
/// These columns hold what a transaction signed, not what took effect: an authorisation with a
/// stale nonce or another chain's id recovers an authority and is still never applied. The code a
/// delegation actually wrote is in `code_diffs`.
fn authority(authorization: &SignedAuthorization) -> Vec<u8> {
    authorization.recover_authority().unwrap_or_default().to_vec()
}

fn quantity(fields: &OtherFields, name: &str) -> Option<u64> {
    fields
        .get_deserialized::<U128>(name)
        .and_then(Result::ok)
        .and_then(|value| u64::try_from(value.to::<u128>()).ok())
}

fn bytes(fields: &OtherFields, name: &str) -> Option<Vec<u8>> {
    fields.get_deserialized::<Bytes>(name).and_then(Result::ok).map(|value| value.to_vec())
}

/// The gas price of a transaction.
///
/// A type the Ethereum envelope knows prices as the protocol does: a legacy or access list
/// transaction pays the gas price it signed, and a dynamic fee transaction pays the base fee plus
/// the lower of its priority cap and what is left under its fee cap. A transaction of any other
/// type is priced by its receipt, which is what the node charged it, because its fee fields are
/// not the ones the Ethereum envelope signs, and by the gas price it declares when no receipt was
/// fetched.
pub(crate) fn get_gas_price(
    block: &AnyRpcBlock,
    tx: &AnyRpcTransaction,
    receipt: Option<&AnyTransactionReceipt>,
) -> Option<u64> {
    let AnyTxEnvelope::Ethereum(envelope) = tx.inner.inner.inner() else {
        return receipt.and_then(|receipt| u64::try_from(receipt.effective_gas_price).ok()).or_else(
            || {
                ConsensusTransaction::gas_price(tx)
                    .and_then(|gas_price| u64::try_from(gas_price).ok())
            },
        )
    };
    match envelope.ty() {
        0 | 1 => envelope.gas_price().and_then(|gas_price| u64::try_from(gas_price).ok()),
        _ => {
            let base_fee_per_gas = block.header.base_fee_per_gas?;
            let priority_fee = std::cmp::min(
                u64::try_from(envelope.max_priority_fee_per_gas()?).ok()?,
                u64::try_from(envelope.max_fee_per_gas()).ok()?.saturating_sub(base_fee_per_gas),
            );
            Some(base_fee_per_gas + priority_fee)
        }
    }
}

/// whether a transaction succeeded, absent on a receipt that predates
/// [EIP-658](https://eips.ethereum.org/EIPS/eip-658) and carries a state root instead of a status
fn tx_success(receipt: &Option<AnyTransactionReceipt>) -> R<Option<bool>> {
    match receipt {
        Some(receipt) => Ok(status(receipt.inner.inner.inner.receipt.status)),
        None => Err(err("could not determine status of transaction")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnEncoding, Datatype, U256Type};

    const DEPOSIT: &str = r#"{
        "type": "0x7e",
        "sourceHash": "0x2a81c2f75a49879d32c6315accb2b386c264c792c51f7ba01817cd86f0e31a7a",
        "from": "0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001",
        "to": "0x4200000000000000000000000000000000000015",
        "mint": "0x0",
        "value": "0x0",
        "gas": "0xf4240",
        "input": "0x0989",
        "hash": "0x5452dd04188e3d0c0d97c39cd3e139319e0fddfb0687cdccc0deb26a163db3dc",
        "blockHash": "0xb8488c9272c547c45e63ea76cc2d1c927c8f888e2721f790b14db996b6cc6aca",
        "blockNumber": "0x2000000",
        "transactionIndex": "0x0",
        "nonce": "0x2000002"
    }"#;

    const DYNAMIC_FEE: &str = r#"{
        "type": "0x2",
        "chainId": "0x1",
        "from": "0x14a730f64980003df6f82f70c6083cf31e25b5e7",
        "to": "0xf1daa8021ebb6e4bd8baee3da1ef4e8a61ae93d4",
        "value": "0x2a",
        "gas": "0x5208",
        "input": "0x00188308",
        "nonce": "0x1",
        "maxFeePerGas": "0x3b9aca00",
        "maxPriorityFeePerGas": "0x3b9ac9ff",
        "accessList": [],
        "r": "0x1",
        "s": "0x2",
        "yParity": "0x1",
        "hash": "0xfb121a2fc6a6a44879e3e8d9ef6ad51295036d996b838c8ccc5f5f5df649ebc5",
        "blockHash": "0xb8488c9272c547c45e63ea76cc2d1c927c8f888e2721f790b14db996b6cc6aca",
        "blockNumber": "0x2000000",
        "transactionIndex": "0x1"
    }"#;

    const BLOB: &str = r#"{
        "type": "0x3",
        "chainId": "0x1",
        "from": "0x14a730f64980003df6f82f70c6083cf31e25b5e7",
        "to": "0xf1daa8021ebb6e4bd8baee3da1ef4e8a61ae93d4",
        "value": "0x0",
        "gas": "0x5208",
        "input": "0x",
        "nonce": "0x1",
        "maxFeePerGas": "0x3b9aca00",
        "maxPriorityFeePerGas": "0x1",
        "maxFeePerBlobGas": "0x2540be400",
        "blobVersionedHashes": [
            "0x0100000000000000000000000000000000000000000000000000000000000001",
            "0x0100000000000000000000000000000000000000000000000000000000000002"
        ],
        "accessList": [],
        "r": "0x1",
        "s": "0x2",
        "yParity": "0x1",
        "hash": "0xfb121a2fc6a6a44879e3e8d9ef6ad51295036d996b838c8ccc5f5f5df649ebc5",
        "blockHash": "0xb8488c9272c547c45e63ea76cc2d1c927c8f888e2721f790b14db996b6cc6aca",
        "blockNumber": "0x2000000",
        "transactionIndex": "0x1"
    }"#;

    const SET_CODE: &str = r#"{
        "type": "0x4",
        "chainId": "0x1",
        "from": "0x14a730f64980003df6f82f70c6083cf31e25b5e7",
        "to": "0xf1daa8021ebb6e4bd8baee3da1ef4e8a61ae93d4",
        "value": "0x0",
        "gas": "0x5208",
        "input": "0x",
        "nonce": "0x1",
        "maxFeePerGas": "0x3b9aca00",
        "maxPriorityFeePerGas": "0x1",
        "accessList": [],
        "authorizationList": [
            {
                "chainId": "0x1",
                "address": "0x4200000000000000000000000000000000000015",
                "nonce": "0x7",
                "yParity": "0x1",
                "r": "0x3",
                "s": "0x4"
            }
        ],
        "r": "0x1",
        "s": "0x2",
        "yParity": "0x1",
        "hash": "0xfb121a2fc6a6a44879e3e8d9ef6ad51295036d996b838c8ccc5f5f5df649ebc5",
        "blockHash": "0xb8488c9272c547c45e63ea76cc2d1c927c8f888e2721f790b14db996b6cc6aca",
        "blockNumber": "0x2000000",
        "transactionIndex": "0x1"
    }"#;

    fn receipt(effective_gas_price: &str) -> AnyTransactionReceipt {
        let json = format!(
            r#"{{
                "type": "0x2",
                "status": "0x1",
                "cumulativeGasUsed": "0xb44c",
                "logs": [],
                "logsBloom": "0x{}",
                "transactionHash": "0x5452dd04188e3d0c0d97c39cd3e139319e0fddfb0687cdccc0deb26a163db3dc",
                "transactionIndex": "0x0",
                "blockHash": "0xb8488c9272c547c45e63ea76cc2d1c927c8f888e2721f790b14db996b6cc6aca",
                "blockNumber": "0x2000000",
                "gasUsed": "0xb44c",
                "effectiveGasPrice": "{effective_gas_price}",
                "from": "0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001",
                "to": "0x4200000000000000000000000000000000000015",
                "contractAddress": null
            }}"#,
            "0".repeat(512)
        );
        serde_json::from_str(&json).unwrap()
    }

    fn schema() -> Table {
        Datatype::Transactions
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
        "number": "0x2000000",
        "gasLimit": "0x1c9c380",
        "gasUsed": "0xb44c",
        "timestamp": "0x688a5ce3",
        "extraData": "0x",
        "mixHash": "0x0000000000000000000000000000000000000000000000000000000000000006",
        "nonce": "0x0000000000000000",
        "baseFeePerGas": "0x1",
        "blobGasUsed": "0xe0000",
        "excessBlobGas": "0x7a5c0c",
        "blockAccessListHash": "0x0000000000000000000000000000000000000000000000000000000000000007",
        "slotNumber": "0xb32693",
        "transactions": [],
        "uncles": []
    }"#;

    fn block() -> AnyRpcBlock {
        serde_json::from_str(&BLOCK.replace("BLOOM", &"0".repeat(512))).unwrap()
    }

    fn collect(tx: &str, receipt: Option<AnyTransactionReceipt>) -> Transactions {
        let tx: AnyRpcTransaction = serde_json::from_str(tx).unwrap();
        let receipt = receipt.map(|mut receipt| {
            receipt.transaction_hash = tx.tx_hash();
            receipt
        });
        let schema = schema();
        let gas_price = get_gas_price(&block(), &tx, receipt.as_ref());
        let mut columns = Transactions::default();
        process_transaction(tx, receipt, &mut columns, &schema, false, Some(0), gas_price).unwrap();
        columns
    }

    // an OP deposit is a type the Ethereum envelope does not know and carries no fee fields
    #[test]
    fn a_transaction_of_an_unknown_type_leaves_the_fields_it_lacks_null() {
        let columns = collect(DEPOSIT, Some(receipt("0x0")));

        assert_eq!(columns.gas_limit, vec![Some(1_000_000)]);
        assert_eq!(columns.max_fee_per_gas, vec![None]);
        assert_eq!(columns.max_priority_fee_per_gas, vec![None]);
        assert_eq!(columns.gas_price, vec![Some(0)]);
        assert_eq!(columns.transaction_type, vec![0x7e]);
        assert_eq!(columns.nonce, vec![0x200_0002]);
        assert_eq!(columns.n_rlp_bytes, vec![None]);
        assert_eq!(columns.r, vec![None]);
        assert_eq!(columns.s, vec![None]);
        assert_eq!(columns.v, vec![None]);
        assert_eq!(
            columns.to_address,
            vec![Some(hex_to_vec("4200000000000000000000000000000000000015"))]
        );
    }

    #[test]
    fn an_unknown_type_without_a_receipt_falls_back_to_the_gas_price_it_declares() {
        let deposit: serde_json::Value = serde_json::from_str(DEPOSIT).unwrap();
        let mut deposit = deposit;
        deposit.as_object_mut().unwrap().insert("gasPrice".into(), "0x7".into());
        let schema = schema();
        let tx: AnyRpcTransaction = serde_json::from_value(deposit).unwrap();
        let gas_price = get_gas_price(&block(), &tx, None);

        assert_eq!(gas_price, Some(7));
        assert!(!schema.columns().is_empty());
    }

    #[test]
    fn a_dynamic_fee_transaction_keeps_its_signed_fields() {
        let columns = collect(DYNAMIC_FEE, Some(receipt("0x0")));

        assert_eq!(columns.gas_limit, vec![Some(21_000)]);
        assert_eq!(columns.max_fee_per_gas, vec![Some(1_000_000_000)]);
        assert_eq!(columns.max_priority_fee_per_gas, vec![Some(999_999_999)]);
        assert_eq!(columns.value, vec![U256::from(42)]);
        assert_eq!(columns.n_input_bytes, vec![4]);
        assert!(columns.n_rlp_bytes[0].is_some());
        assert_eq!(columns.v, vec![Some(true)]);
        // the base fee plus the lower of the priority cap and what is left under the fee cap
        assert_eq!(columns.gas_price, vec![Some(1_000_000_000)]);
        assert_eq!(columns.max_fee_per_blob_gas, vec![None]);
        assert_eq!(columns.blob_versioned_hashes, vec![None]);
        assert_eq!(columns.n_authorizations, vec![None]);
        // a dynamic fee transaction signs an access list, empty here; a legacy one signs none
        assert_eq!(columns.n_access_list_addresses, vec![Some(0)]);
        assert_eq!(columns.authorization_chain_ids, vec![None]);
        assert_eq!(columns.authorization_authorities, vec![None]);
    }

    #[test]
    fn a_blob_transaction_keeps_its_blob_cap_and_every_versioned_hash() {
        let columns = collect(BLOB, Some(receipt("0x3b9aca00")));

        assert_eq!(columns.max_fee_per_blob_gas, vec![Some(10_000_000_000)]);
        assert_eq!(
            columns.blob_versioned_hashes[0].as_deref().map(alloy::hex::encode),
            Some(
                "0100000000000000000000000000000000000000000000000000000000000001\
                 0100000000000000000000000000000000000000000000000000000000000002"
                    .to_string()
            )
        );
        assert_eq!(columns.n_authorizations, vec![None]);
    }

    #[test]
    fn a_set_code_transaction_keeps_the_authorizations_it_signed() {
        let columns = collect(SET_CODE, Some(receipt("0x3b9aca00")));

        assert_eq!(columns.n_authorizations, vec![Some(1)]);
        assert_eq!(
            columns.authorization_chain_ids[0].as_deref().map(alloy::hex::encode),
            Some("0000000000000000000000000000000000000000000000000000000000000001".to_string())
        );
        assert_eq!(
            columns.authorization_addresses[0].as_deref().map(alloy::hex::encode),
            Some("4200000000000000000000000000000000000015".to_string())
        );
        assert_eq!(
            columns.authorization_nonces[0].as_deref().map(alloy::hex::encode),
            Some("0000000000000007".to_string())
        );
        // the fixture's signature does not recover, so its authority is the zero address
        assert_eq!(columns.authorization_authorities[0].as_deref().map(<[u8]>::len), Some(20));
        assert_eq!(columns.max_fee_per_blob_gas, vec![None]);
        assert_eq!(columns.blob_versioned_hashes, vec![None]);
    }

    #[test]
    fn a_transaction_of_an_unknown_type_reads_its_blob_fields_from_json() {
        let deposit: serde_json::Value = serde_json::from_str(DEPOSIT).unwrap();
        let mut deposit = deposit;
        let object = deposit.as_object_mut().unwrap();
        object.insert("maxFeePerBlobGas".into(), "0x2540be400".into());
        object.insert(
            "blobVersionedHashes".into(),
            serde_json::json!([
                "0x0100000000000000000000000000000000000000000000000000000000000003"
            ]),
        );

        let columns = collect(&deposit.to_string(), Some(receipt("0x0")));

        assert_eq!(columns.max_fee_per_blob_gas, vec![Some(10_000_000_000)]);
        assert_eq!(
            columns.blob_versioned_hashes[0].as_deref().map(alloy::hex::encode),
            Some("0100000000000000000000000000000000000000000000000000000000000003".to_string())
        );
        assert_eq!(columns.n_authorizations, vec![None]);
    }

    // a frame transaction calls one target per frame, so it has no single recipient
    #[test]
    fn a_frame_transaction_has_no_recipient_and_a_derived_gas_limit() {
        use alloy::{
            consensus::TxEip8141,
            eips::eip8141::{Frame, FrameLimits},
            primitives::address,
        };

        let frame = Frame {
            limits: FrameLimits { execution: 50_000, state: 1_000 },
            value: U256::from(123),
            ..Default::default()
        };
        let tx = TxEip8141 {
            chain_id: 1,
            nonce: 7,
            sender: address!("14a730f64980003df6f82f70c6083cf31e25b5e7"),
            frames: vec![frame],
            ..Default::default()
        };
        let mut json = serde_json::to_value(&tx).unwrap();
        let object = json.as_object_mut().unwrap();
        object.insert("type".into(), "0x6".into());
        object.insert("from".into(), "0x14a730f64980003df6f82f70c6083cf31e25b5e7".into());
        object.insert(
            "hash".into(),
            "0x5452dd04188e3d0c0d97c39cd3e139319e0fddfb0687cdccc0deb26a163db3dc".into(),
        );
        object.insert("blockNumber".into(), "0x2000000".into());
        object.insert("transactionIndex".into(), "0x0".into());

        let columns = collect(&json.to_string(), Some(receipt("0x3b9aca00")));

        assert_eq!(columns.to_address, vec![None]);
        assert_eq!(columns.gas_limit, vec![Some(tx.gas_limit())]);
        assert_eq!(columns.value, vec![U256::ZERO]);
        assert_eq!(columns.n_input_bytes, vec![0]);
        assert_eq!(columns.gas_price, vec![Some(1_000_000_000)]);
        assert_eq!(columns.r, vec![None]);
        assert_eq!(columns.nonce, vec![7]);
    }

    // execution clients name a frame's gas limits next to the frame instead of under `limits`
    #[test]
    fn a_frame_transaction_with_flat_gas_limits_still_decodes() {
        use alloy::{
            consensus::TxEip8141,
            eips::eip8141::{Frame, FrameLimits},
            primitives::address,
        };

        let sender = address!("14a730f64980003df6f82f70c6083cf31e25b5e7");
        let nested = TxEip8141 {
            chain_id: 1,
            nonce: 7,
            sender,
            frames: vec![Frame {
                limits: FrameLimits { execution: 50_000, state: 1_000 },
                ..Default::default()
            }],
            ..Default::default()
        };

        let mut json = serde_json::to_value(&nested).unwrap();
        let frame = json["frames"][0].as_object_mut().unwrap();
        frame.remove("limits");
        frame.insert("executionGas".into(), "0xc350".into());
        frame.insert("stateGas".into(), "0x3e8".into());
        let object = json.as_object_mut().unwrap();
        object.insert("type".into(), "0x6".into());
        object.insert("from".into(), "0x14a730f64980003df6f82f70c6083cf31e25b5e7".into());
        object.insert(
            "hash".into(),
            "0x5452dd04188e3d0c0d97c39cd3e139319e0fddfb0687cdccc0deb26a163db3dc".into(),
        );
        object.insert("blockNumber".into(), "0x2000000".into());
        object.insert("transactionIndex".into(), "0x0".into());

        let columns = collect(&json.to_string(), Some(receipt("0x3b9aca00")));

        assert_eq!(columns.gas_limit, vec![Some(nested.gas_limit())]);
        assert_eq!(columns.to_address, vec![None]);
    }

    fn hex_to_vec(hex: &str) -> Vec<u8> {
        (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect()
    }
}
