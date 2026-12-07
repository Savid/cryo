use crate::*;
use alloy::{
    consensus::{Transaction as ConsensusTransaction, TxEip8141, TxEnvelope, Typed2718},
    eips::eip2718::Encodable2718,
    network::{
        AnyRpcBlock, AnyRpcTransaction, AnyTransactionReceipt, AnyTxEnvelope, ReceiptResponse,
        TransactionResponse,
    },
    primitives::{Address, Bytes, TxKind, U128, U256},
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
    success: Vec<bool>,
    n_input_bytes: Vec<u32>,
    n_input_zero_bytes: Vec<u32>,
    n_input_nonzero_bytes: Vec<u32>,
    n_rlp_bytes: Vec<Option<u32>>,
    block_hash: Vec<Vec<u8>>,
    chain_id: Vec<u64>,
    timestamp: Vec<u32>,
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
                block.header.timestamp as u32,
                gas_price,
            )?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl CollectByTransaction for Transactions {
    type Response = (TransactionAndReceipt, AnyRpcBlock, bool, u32);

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

        let timestamp = block.header.timestamp as u32;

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
    timestamp: u32,
    gas_price: Option<u64>,
) -> R<()> {
    let success = if exclude_failed | schema.has_column("success") {
        let success = tx_success(&tx, &receipt)?;
        if exclude_failed & !success {
            return Ok(());
        }
        success
    } else {
        false
    };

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
                    let Ok(value) = serde_json::to_value(fields) &&
                    let Ok(frame) = serde_json::from_value::<TxEip8141>(value)
                {
                    return Self::Frame(Box::new(frame))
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
            Self::Ethereum(envelope) => Some((*envelope).max_fee_per_gas() as u64),
            Self::Frame(frame) => Some(frame.max_fee_per_gas() as u64),
            Self::Unknown(fields) => quantity(fields, "maxFeePerGas"),
        }
    }

    fn max_priority_fee_per_gas(&self) -> Option<u64> {
        match self {
            Self::Ethereum(envelope) => {
                (*envelope).max_priority_fee_per_gas().map(|value| value as u64)
            }
            Self::Frame(frame) => frame.max_priority_fee_per_gas().map(|value| value as u64),
            Self::Unknown(fields) => quantity(fields, "maxPriorityFeePerGas"),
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
/// not the ones the Ethereum envelope signs.
pub(crate) fn get_gas_price(
    block: &AnyRpcBlock,
    tx: &AnyRpcTransaction,
    receipt: Option<&AnyTransactionReceipt>,
) -> Option<u64> {
    let AnyTxEnvelope::Ethereum(envelope) = tx.inner.inner.inner() else {
        return receipt.map(|receipt| receipt.effective_gas_price as u64)
    };
    match envelope.ty() {
        0 | 1 => envelope.gas_price().map(|gas_price| gas_price as u64),
        _ => {
            let base_fee_per_gas = block.header.base_fee_per_gas?;
            let priority_fee = std::cmp::min(
                envelope.max_priority_fee_per_gas()? as u64,
                (envelope.max_fee_per_gas() as u64).saturating_sub(base_fee_per_gas),
            );
            Some(base_fee_per_gas + priority_fee)
        }
    }
}

fn tx_success(tx: &AnyRpcTransaction, receipt: &Option<AnyTransactionReceipt>) -> R<bool> {
    if let Some(r) = receipt {
        Ok(r.status())
    } else if let (Some(1), Some(true)) = (tx.chain_id(), tx.block_number.map(|x| x < 4370000)) {
        Err(err("could not determine status of transaction"))
    } else {
        Err(err("could not determine status of transaction"))
    }
}
