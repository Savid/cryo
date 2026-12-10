use std::sync::Arc;

use alloy::{
    eips::{BlockNumberOrTag, eip7928::BlockAccessList},
    network::{
        AnyNetwork, AnyRpcBlock, AnyRpcTransaction, AnyTransactionReceipt, TransactionResponse,
    },
    primitives::{Address, B256, BlockNumber, Bytes, TxHash, U256},
    providers::{
        Provider, RootProvider,
        ext::{DebugApi, TraceApi},
    },
    rpc::{
        client::ClientBuilder,
        types::{
            BlockTransactions, BlockTransactionsKind, Filter, Log, TransactionInput,
            TransactionRequest,
            trace::{
                common::TraceResult,
                geth::{
                    AccountState, CallConfig, CallFrame, DefaultFrame, DiffMode,
                    GethDebugBuiltInTracerType, GethDebugTracerType, GethDebugTracingOptions,
                    GethTrace, PreStateConfig, PreStateFrame,
                },
                parity::{
                    LocalizedTransactionTrace, TraceResults, TraceResultsWithTransactionHash,
                    TraceType,
                },
            },
        },
    },
    serde::WithOtherFields,
    transports::{RpcError, TransportErrorKind, layers::RetryBackoffLayer, utils::guess_local_url},
};
use governor::{
    clock::DefaultClock,
    middleware::NoOpMiddleware,
    state::{InMemoryState, direct::NotKeyed},
};
use tokio::sync::{AcquireError, Semaphore, SemaphorePermit};

use crate::{
    CollectError,
    budget::{BudgetedHttp, ResponseBudgetExceeded, ResponseBudgetLayer, ResponseTooLarge},
};

/// RateLimiter based on governor crate
pub type RateLimiter = governor::RateLimiter<NotKeyed, InMemoryState, DefaultClock, NoOpMiddleware>;

/// Options for fetching data from node
#[derive(Clone, Debug)]
pub struct Source {
    /// provider
    pub provider: RootProvider<AnyNetwork>,
    /// chain_id of network
    pub chain_id: u64,
    /// number of blocks per log request
    pub inner_request_size: u64,
    /// Maximum chunks collected concurrently
    pub max_concurrent_chunks: Option<u64>,
    /// Rpc Url
    pub rpc_url: String,
    /// semaphore for controlling concurrency
    pub semaphore: Arc<Option<Semaphore>>,
    /// rate limiter for controlling request rate
    pub rate_limiter: Arc<Option<RateLimiter>>,
    /// Labels (these are non-functional)
    pub labels: SourceLabels,
}

impl Source {
    /// Returns all receipts for a block.
    /// Tries to use `eth_getBlockReceipts` first, and falls back to `eth_getTransactionReceipt`
    pub async fn get_tx_receipts_in_block(
        &self,
        block: &AnyRpcBlock,
    ) -> Result<Vec<AnyTransactionReceipt>> {
        let block_number = block.header.number;
        match self.get_block_receipts(block_number).await {
            Ok(Some(receipts)) => Ok(receipts),
            // a node without the method is asked for each receipt in turn, which costs one
            // request per transaction; any other failure is that failure
            Ok(None) => self.get_tx_receipts(block.transactions.clone()).await,
            Err(e) if Self::is_unimplemented(&e) => {
                self.get_tx_receipts(block.transactions.clone()).await
            }
            Err(e) => Err(e),
        }
    }

    /// Returns all receipts for vector of transactions using `eth_getTransactionReceipt`
    ///
    /// The requests are made concurrently by one task, so dropping this future drops them with
    /// it rather than leaving them in flight.
    pub async fn get_tx_receipts(
        &self,
        transactions: BlockTransactions<AnyRpcTransaction>,
    ) -> Result<Vec<AnyTransactionReceipt>> {
        let transactions = transactions.as_transactions().ok_or_else(|| {
            CollectError::CollectError("block has no full transactions".to_string())
        })?;
        let receipts = transactions.iter().map(|tx| {
            let tx_hash = tx.tx_hash();
            async move {
                self.get_transaction_receipt(tx_hash).await?.ok_or_else(|| {
                    CollectError::CollectError("could not find tx receipt".to_string())
                })
            }
        });

        futures::future::try_join_all(receipts).await
    }
}

const DEFAULT_INNER_REQUEST_SIZE: u64 = 100;
const DEFAULT_MAX_RETRIES: u32 = 5;
const DEFAULT_INITIAL_BACKOFF: u64 = 500;
const DEFAULT_COMPUTE_UNITS_PER_SECOND: u64 = 50;
const DEFAULT_MAX_CONCURRENT_CHUNKS: u64 = 4;
const DEFAULT_MAX_CONCURRENT_REQUESTS: u64 = 100;

/// How a [`Source`] connects to an RPC endpoint and how hard it may drive it
#[derive(Clone, Debug)]
pub struct SourceOptions {
    /// RPC url, as `http(s)://`, `ws(s)://` or a path ending in `.ipc`
    pub rpc_url: String,
    /// Retries of a failed request
    pub max_retries: u32,
    /// Initial backoff between retries, in milliseconds
    pub initial_backoff: u64,
    /// Compute units per second the retry layer budgets for
    pub compute_units_per_second: u64,
    /// Requests per second, unlimited when `None`
    pub requests_per_second: Option<u32>,
    /// Requests in flight, unlimited when `None`
    pub max_concurrent_requests: Option<u64>,
    /// Chunks collected concurrently, unlimited when `None`
    pub max_concurrent_chunks: Option<u64>,
    /// Blocks per log request
    pub inner_request_size: u64,
    /// The largest response body read, unlimited when `None`. A larger one fails its request with
    /// [`CollectError::TooLarge`] as soon as it is known to be larger, before the rest of it is
    /// read. Only HTTP endpoints take a limit: [`Source::connect`] refuses one for a WebSocket or
    /// IPC endpoint rather than ignore it.
    pub max_response_bytes: Option<usize>,
}

impl SourceOptions {
    /// Options for an RPC url, with the defaults for everything else
    pub fn new(rpc_url: impl Into<String>) -> Self {
        Self { rpc_url: rpc_url.into(), ..Default::default() }
    }
}

impl Default for SourceOptions {
    fn default() -> Self {
        Self {
            rpc_url: String::new(),
            max_retries: DEFAULT_MAX_RETRIES,
            initial_backoff: DEFAULT_INITIAL_BACKOFF,
            compute_units_per_second: DEFAULT_COMPUTE_UNITS_PER_SECOND,
            requests_per_second: None,
            max_concurrent_requests: Some(DEFAULT_MAX_CONCURRENT_REQUESTS),
            max_concurrent_chunks: Some(DEFAULT_MAX_CONCURRENT_CHUNKS),
            inner_request_size: DEFAULT_INNER_REQUEST_SIZE,
            max_response_bytes: None,
        }
    }
}

/// builder
impl Source {
    /// Connect a source to an RPC endpoint, with its rate limit and concurrency applied to every
    /// request the source makes
    pub async fn connect(options: SourceOptions) -> Result<Source> {
        let rpc_url = normalize_rpc_url(&options.rpc_url)?;
        let retry = RetryBackoffLayer::new(
            options.max_retries,
            options.initial_backoff,
            options.compute_units_per_second,
        );
        let builder = ClientBuilder::default().layer(retry);
        let client = if rpc_url.starts_with("http://") || rpc_url.starts_with("https://") {
            let url = rpc_url
                .parse()
                .map_err(|e| CollectError::RPCError(format!("could not connect: {e}")))?;
            let transport = BudgetedHttp::new(url, options.max_response_bytes);
            builder.transport(transport, guess_local_url(&rpc_url))
        } else if options.max_response_bytes.is_some() {
            return Err(CollectError::RPCError(
                "max_response_bytes applies to HTTP endpoints only".to_string(),
            ));
        } else {
            builder
                .layer(ResponseBudgetLayer)
                .connect(&rpc_url)
                .await
                .map_err(|e| CollectError::RPCError(format!("could not connect: {e}")))?
        };
        let provider = RootProvider::<AnyNetwork>::new(client);
        let chain_id = provider
            .get_chain_id()
            .await
            .map_err(|e| CollectError::RPCError(format!("could not get chain_id: {e}")))?;

        let rate_limiter = options.requests_per_second.and_then(|limit| {
            let quota = governor::Quota::per_second(std::num::NonZeroU32::new(limit)?)
                .allow_burst(std::num::NonZeroU32::new(1)?);
            Some(RateLimiter::direct(quota))
        });
        let semaphore = options.max_concurrent_requests.filter(|max| *max > 0).map(|max| {
            Semaphore::new(usize::try_from(max).unwrap_or(usize::MAX).min(Semaphore::MAX_PERMITS))
        });

        Ok(Source {
            provider,
            chain_id,
            inner_request_size: options.inner_request_size,
            max_concurrent_chunks: options.max_concurrent_chunks,
            rpc_url,
            semaphore: Arc::new(semaphore),
            rate_limiter: Arc::new(rate_limiter),
            labels: SourceLabels {
                max_concurrent_requests: options.max_concurrent_requests,
                max_requests_per_second: options.requests_per_second.map(u64::from),
                max_retries: Some(options.max_retries),
                initial_backoff: Some(options.initial_backoff),
            },
        })
    }

    /// initialize source
    pub async fn init(rpc_url: Option<String>) -> Result<Source> {
        let rpc_url: String = rpc_url
            .or_else(|| std::env::var("ETH_RPC_URL").ok())
            .ok_or_else(|| CollectError::CollectError("must provide an rpc url".to_string()))?;
        Source::connect(SourceOptions::new(rpc_url)).await
    }

    // /// set rate limit
    // pub fn rate_limit(mut self, _requests_per_second: u64) -> Source {
    //     todo!();
    // }
}

fn normalize_rpc_url(rpc_url: &str) -> Result<String> {
    if rpc_url.is_empty() {
        return Err(CollectError::CollectError("must provide an rpc url".to_string()));
    }
    if rpc_url.starts_with("http") || rpc_url.starts_with("ws") || rpc_url.ends_with(".ipc") {
        Ok(rpc_url.to_string())
    } else {
        Ok(format!("http://{rpc_url}"))
    }
}

// builder

// struct SourceBuilder {
//     /// Shared provider for rpc data
//     pub fetcher: Option<Arc<Fetcher<RetryClient<Http>>>>,
//     /// chain_id of network
//     pub chain_id: Option<u64>,
//     /// number of blocks per log request
//     pub inner_request_size: Option<u64>,
//     /// Maximum chunks collected concurrently
//     pub max_concurrent_chunks: Option<u64>,
//     /// Rpc Url
//     pub rpc_url: Option<String>,
//     /// Labels (these are non-functional)
//     pub labels: Option<SourceLabels>,
// }

// impl SourceBuilder {
//     fn new(mut self) -> SourceBuilder {
//     }

//     fn build(self) -> Source {
//     }
// }

/// source labels (non-functional)
#[derive(Clone, Debug, Default)]
pub struct SourceLabels {
    /// Maximum requests collected concurrently
    pub max_concurrent_requests: Option<u64>,
    /// Maximum requests per second
    pub max_requests_per_second: Option<u64>,
    /// Max retries
    pub max_retries: Option<u32>,
    /// Initial backoff
    pub initial_backoff: Option<u64>,
}

type Result<T> = ::core::result::Result<T, CollectError>;

// impl<P: JsonRpcClient> Fetcher<P> {
impl Source {
    /// Returns an array (possibly empty) of logs that match the filter
    pub async fn get_logs(&self, filter: &Filter) -> Result<Vec<Log>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_logs(filter).await)
    }

    /// Replays all transactions in a block returning the requested traces for each transaction
    pub async fn trace_replay_block_transactions(
        &self,
        block: BlockNumberOrTag,
        trace_types: Vec<TraceType>,
    ) -> Result<Vec<TraceResultsWithTransactionHash>> {
        let _permit = self.permit_request().await;
        Self::map_err(
            self.provider
                .trace_replay_block_transactions(block.into())
                .trace_types(trace_types)
                .await,
        )
    }

    /// Get state diff traces of block
    pub async fn trace_block_state_diffs(
        &self,
        block: u32,
        include_transaction_hashes: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<TraceResultsWithTransactionHash>)> {
        // get traces
        let result = self
            .trace_replay_block_transactions(
                BlockNumberOrTag::Number(block as u64),
                vec![TraceType::StateDiff],
            )
            .await?;

        // get transactions
        let txs = if include_transaction_hashes {
            let transactions = self
                .get_block(block as u64, BlockTransactionsKind::Hashes)
                .await?
                .ok_or(CollectError::CollectError("could not find block".to_string()))?
                .into_inner()
                .transactions;
            match transactions {
                BlockTransactions::Hashes(hashes) => {
                    hashes.into_iter().map(|tx| Some(tx.to_vec())).collect()
                }
                _ => {
                    return Err(CollectError::CollectError("wrong transaction format".to_string()));
                }
            }
        } else {
            vec![None; result.len()]
        };

        Ok((Some(block), txs, result))
    }

    /// Get VM traces of block
    pub async fn trace_block_vm_traces(
        &self,
        block: u32,
    ) -> Result<(Option<u32>, Option<Vec<u8>>, Vec<TraceResultsWithTransactionHash>)> {
        let result = self
            .trace_replay_block_transactions(
                BlockNumberOrTag::Number(block as u64),
                vec![TraceType::VmTrace],
            )
            .await;
        Ok((Some(block), None, result?))
    }

    /// Replays a transaction, returning the traces
    pub async fn trace_replay_transaction(
        &self,
        tx_hash: TxHash,
        trace_types: Vec<TraceType>,
    ) -> Result<TraceResults> {
        let _permit = self.permit_request().await;
        Self::map_err(
            self.provider.trace_replay_transaction(tx_hash).trace_types(trace_types).await,
        )
    }

    /// Get state diff traces of transaction
    pub async fn trace_transaction_state_diffs(
        &self,
        transaction_hash: Vec<u8>,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<TraceResults>)> {
        let result = self
            .trace_replay_transaction(
                B256::from_slice(&transaction_hash),
                vec![TraceType::StateDiff],
            )
            .await;
        Ok((None, vec![Some(transaction_hash)], vec![result?]))
    }

    /// Get VM traces of transaction
    pub async fn trace_transaction_vm_traces(
        &self,
        transaction_hash: Vec<u8>,
    ) -> Result<(Option<u32>, Option<Vec<u8>>, Vec<TraceResults>)> {
        let result = self
            .trace_replay_transaction(B256::from_slice(&transaction_hash), vec![TraceType::VmTrace])
            .await;
        Ok((None, Some(transaction_hash), vec![result?]))
    }

    /// Gets the transaction with transaction_hash
    pub async fn get_transaction_by_hash(
        &self,
        tx_hash: TxHash,
    ) -> Result<Option<AnyRpcTransaction>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_transaction_by_hash(tx_hash).await)
    }

    /// Gets the transaction receipt with transaction_hash
    pub async fn get_transaction_receipt(
        &self,
        tx_hash: TxHash,
    ) -> Result<Option<AnyTransactionReceipt>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_transaction_receipt(tx_hash).await)
    }

    /// Gets the block at `block_num` (transaction hashes only)
    pub async fn get_block(
        &self,
        block_num: u64,
        kind: BlockTransactionsKind,
    ) -> Result<Option<AnyRpcBlock>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_block(block_num.into()).kind(kind).await)
    }

    /// Gets the block with `block_hash` (transaction hashes only)
    pub async fn get_block_by_hash(
        &self,
        block_hash: B256,
        kind: BlockTransactionsKind,
    ) -> Result<Option<AnyRpcBlock>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_block(block_hash.into()).kind(kind).await)
    }

    /// Returns all receipts for a block.
    /// Note that this uses the `eth_getBlockReceipts` method which is not supported by all nodes.
    /// Consider using `FetcherExt::get_tx_receipts_in_block` which takes a block, and falls back to
    /// `eth_getTransactionReceipt` if `eth_getBlockReceipts` is not supported.
    pub async fn get_block_receipts(
        &self,
        block_num: u64,
    ) -> Result<Option<Vec<AnyTransactionReceipt>>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_block_receipts(block_num.into()).await)
    }

    /// Returns whether an error says the node does not implement the method that produced it
    pub fn is_unimplemented(error: &CollectError) -> bool {
        let CollectError::ProviderError(error) = error else { return false };
        error.as_error_resp().is_some_and(|error| error.code == -32601)
    }

    /// Returns the EIP-7928 block access list of a block using `eth_getBlockAccessList`
    ///
    /// A node that is not forked to the upgrade activating EIP-7928, and one that has pruned the
    /// block access list of the block, report that with the code execution-apis gives them, and
    /// those are the only two answers that mean the block has no list to collect.
    pub async fn get_block_access_list(&self, block_num: u64) -> Result<BlockAccessList> {
        let _permit = self.permit_request().await;
        match self.provider.get_block_access_list(block_num.into()).await {
            Ok(Some(block_access_list)) => Ok(block_access_list),
            // execution-apis gives a null result to a block the node does not know and to the
            // pending block, not to a block that has no list, so it says nothing about the block
            Ok(None) => Err(CollectError::CollectError(format!(
                "eth_getBlockAccessList does not know block {block_num}"
            ))),
            // a block that predates the upgrade and one whose list has been pruned are answered
            // with the codes execution-apis requires, see src/eth/block.yaml. A node that does
            // not implement the method at all is a different problem: it says nothing about the
            // block, so it stays a failure rather than reading as a block without a list
            Err(e)
                if e.as_error_resp().is_some_and(|error| matches!(error.code, -32001 | 4444)) =>
            {
                Err(CollectError::DataUnavailable(format!(
                    "eth_getBlockAccessList did not return the block access list of block \
                     {block_num}: {e}"
                )))
            }
            Err(e) if Self::is_too_large(&e) => Err(CollectError::TooLarge(format!(
                "eth_getBlockAccessList for block {block_num}: {e}"
            ))),
            Err(e) => Err(CollectError::CollectError(format!(
                "eth_getBlockAccessList failed for block {block_num}: {e}"
            ))),
        }
    }

    /// Returns the EIP-7928 block access list of a block, along with the hashes of the block's
    /// transactions when `include_transactions` is set
    ///
    /// A block access list indexes its changes by block access index, which names a transaction
    /// by position, so the block's transactions are what give a change its index and hash, see
    /// [`alloy::eips::eip7928::BlockAccessIndex::phase`].
    pub async fn get_block_access_list_of_block(
        &self,
        block: u32,
        include_transactions: bool,
    ) -> Result<(Option<u32>, Option<Vec<B256>>, BlockAccessList)> {
        let block_access_list = self.get_block_access_list(block as u64).await?;
        let header_block = self
            .get_block(block as u64, BlockTransactionsKind::Hashes)
            .await?
            .ok_or(CollectError::CollectError("could not find block".to_string()))?
            .into_inner();

        // the header commits to the list, so a list the node serves wrongly, or one of another
        // block after a reorg between the two requests, fails rather than becoming rows
        if let Some(expected) = header_block.header.block_access_list_hash &&
            alloy::eips::eip7928::compute_block_access_list_hash(&block_access_list) != expected
        {
            return Err(CollectError::CollectError(format!(
                "the block access list of block {block} does not hash to the header's \
                 block_access_list_hash"
            )));
        }

        let transactions = if include_transactions {
            Some(
                header_block
                    .transactions
                    .as_hashes()
                    .ok_or_else(|| {
                        CollectError::CollectError("block has no transaction hashes".to_string())
                    })?
                    .to_vec(),
            )
        } else {
            None
        };

        // a change the list repeats, or one it orders wrongly, would collapse into another row
        // wherever these rows are keyed by what identifies them
        alloy::eips::eip7928::validate_block_access_list(
            &block_access_list,
            transactions.as_ref().map_or(usize::MAX, Vec::len),
        )
        .map_err(|e| {
            CollectError::CollectError(format!(
                "the block access list of block {block} is not well formed: {e}"
            ))
        })?;

        Ok((Some(block), transactions, block_access_list))
    }

    /// Returns traces created at given block
    pub async fn trace_block(
        &self,
        block_num: BlockNumber,
    ) -> Result<Vec<LocalizedTransactionTrace>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.trace_block(block_num.into()).await)
    }

    /// Returns all traces of a given transaction
    pub async fn trace_transaction(
        &self,
        tx_hash: TxHash,
    ) -> Result<Vec<LocalizedTransactionTrace>> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.trace_transaction(tx_hash).await)
    }

    /// Deprecated
    pub async fn call(
        &self,
        transaction: TransactionRequest,
        block_number: BlockNumber,
    ) -> Result<Bytes> {
        let _permit = self.permit_request().await;
        let transaction = WithOtherFields::new(transaction);
        Self::map_err(self.provider.call(transaction).block(block_number.into()).await)
    }

    /// Returns traces for given call data
    pub async fn trace_call(
        &self,
        transaction: TransactionRequest,
        trace_type: Vec<TraceType>,
        block_number: Option<BlockNumber>,
    ) -> Result<TraceResults> {
        let _permit = self.permit_request().await;
        let transaction = WithOtherFields::new(transaction);
        if let Some(bn) = block_number {
            return Self::map_err(
                self.provider
                    .trace_call(&transaction)
                    .trace_types(trace_type)
                    .block_id(bn.into())
                    .await,
            );
        }
        Self::map_err(self.provider.trace_call(&transaction).trace_types(trace_type).await)
    }

    /// Get nonce of address
    pub async fn get_transaction_count(
        &self,
        address: Address,
        block_number: BlockNumber,
    ) -> Result<u64> {
        let _permit = self.permit_request().await;
        Self::map_err(
            self.provider.get_transaction_count(address).block_id(block_number.into()).await,
        )
    }

    /// Get code at address
    pub async fn get_balance(&self, address: Address, block_number: BlockNumber) -> Result<U256> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_balance(address).block_id(block_number.into()).await)
    }

    /// Get code at address
    pub async fn get_code(&self, address: Address, block_number: BlockNumber) -> Result<Bytes> {
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.get_code_at(address).block_id(block_number.into()).await)
    }

    /// Get stored data at given location
    pub async fn get_storage_at(
        &self,
        address: Address,
        slot: U256,
        block_number: BlockNumber,
    ) -> Result<U256> {
        let _permit = self.permit_request().await;
        Self::map_err(
            self.provider.get_storage_at(address, slot).block_id(block_number.into()).await,
        )
    }

    /// Get the block number
    pub async fn get_block_number(&self) -> Result<u64> {
        Self::map_err(self.provider.get_block_number().await)
    }

    // extra helpers below

    /// block number of transaction
    pub async fn get_transaction_block_number(&self, transaction_hash: Vec<u8>) -> Result<u32> {
        let block = self.get_transaction_by_hash(B256::from_slice(&transaction_hash)).await?;
        let block = block.ok_or(CollectError::CollectError("could not get block".to_string()))?;
        Ok(block
            .block_number
            .ok_or(CollectError::CollectError("could not get block number".to_string()))?
            as u32)
    }

    /// block number of transaction
    pub async fn get_transaction_logs(&self, transaction_hash: Vec<u8>) -> Result<Vec<Log>> {
        Ok(self
            .get_transaction_receipt(B256::from_slice(&transaction_hash))
            .await?
            .ok_or(CollectError::CollectError("transaction receipt not found".to_string()))?
            .inner
            .logs()
            .to_vec())
    }

    /// Return output data of a contract call
    pub async fn call2(
        &self,
        address: Address,
        call_data: Vec<u8>,
        block_number: BlockNumber,
    ) -> Result<Bytes> {
        let transaction = WithOtherFields::new(TransactionRequest {
            to: Some(address.into()),
            input: TransactionInput::new(call_data.into()),
            ..Default::default()
        });
        let _permit = self.permit_request().await;
        Self::map_err(self.provider.call(transaction).block(block_number.into()).await)
    }

    /// Return output data of a contract call
    pub async fn trace_call2(
        &self,
        address: Address,
        call_data: Vec<u8>,
        trace_type: Vec<TraceType>,
        block_number: Option<BlockNumber>,
    ) -> Result<TraceResults> {
        let transaction = WithOtherFields::new(TransactionRequest {
            to: Some(address.into()),
            input: TransactionInput::new(call_data.into()),
            ..Default::default()
        });
        let _permit = self.permit_request().await;
        if let Some(block_number) = block_number {
            Self::map_err(
                self.provider
                    .trace_call(&transaction)
                    .trace_types(trace_type)
                    .block_id(block_number.into())
                    .await,
            )
        } else {
            Self::map_err(self.provider.trace_call(&transaction).trace_types(trace_type).await)
        }
    }

    /// get geth debug block traces
    pub async fn geth_debug_trace_block(
        &self,
        block_number: u32,
        options: GethDebugTracingOptions,
        include_transaction_hashes: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<TraceResult<GethTrace, String>>)> {
        let traces = {
            let _permit = self.permit_request().await;
            Self::map_err(
                self.provider
                    .debug_trace_block_by_number(
                        BlockNumberOrTag::Number(block_number.into()),
                        options,
                    )
                    .await,
            )?
        };

        let txs = if include_transaction_hashes {
            match self.get_block(block_number as u64, BlockTransactionsKind::Hashes).await? {
                Some(block) => block
                    .transactions
                    .as_hashes()
                    .ok_or_else(|| {
                        CollectError::CollectError("block has no transaction hashes".to_string())
                    })?
                    .iter()
                    .map(|x| Some(x.to_vec()))
                    .collect(),
                None => {
                    return Err(CollectError::CollectError(
                        "could not get block for txs".to_string(),
                    ));
                }
            }
        } else {
            vec![None; traces.len()]
        };

        Ok((Some(block_number), txs, traces))
    }

    /// get geth debug block call traces
    pub async fn geth_debug_trace_block_javascript_traces(
        &self,
        js_tracer: String,
        block_number: u32,
        include_transaction_hashes: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<serde_json::Value>)> {
        let tracer = GethDebugTracerType::JsTracer(js_tracer);
        let options = GethDebugTracingOptions { tracer: Some(tracer), ..Default::default() };
        let (block, txs, traces) =
            self.geth_debug_trace_block(block_number, options, include_transaction_hashes).await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                TraceResult::Success { result, tx_hash } => match result {
                    GethTrace::JS(value) => calls.push(value),
                    _ => {
                        return Err(CollectError::CollectError(format!(
                            "invalid trace result in tx {:?}",
                            tx_hash
                        )));
                    }
                },
                TraceResult::Error { error, tx_hash } => {
                    return Err(CollectError::CollectError(format!(
                        "invalid trace result in tx {:?}: {}",
                        tx_hash, error
                    )));
                }
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block opcode traces
    pub async fn geth_debug_trace_block_opcodes(
        &self,
        block_number: u32,
        include_transaction_hashes: bool,
        options: GethDebugTracingOptions,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<DefaultFrame>)> {
        let (block, txs, traces) =
            self.geth_debug_trace_block(block_number, options, include_transaction_hashes).await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                TraceResult::Success { result, tx_hash } => match result {
                    GethTrace::Default(frame) => calls.push(frame),
                    _ => {
                        return Err(CollectError::CollectError(format!(
                            "invalid trace result in tx {:?}",
                            tx_hash
                        )));
                    }
                },
                TraceResult::Error { error, tx_hash } => {
                    return Err(CollectError::CollectError(format!(
                        "inalid trace result in tx {:?}: {}",
                        tx_hash, error
                    )));
                }
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block 4byte traces
    pub async fn geth_debug_trace_block_4byte_traces(
        &self,
        block_number: u32,
        include_transaction_hashes: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<BTreeMap<String, u64>>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::FourByteTracer);
        let options = GethDebugTracingOptions { tracer: Some(tracer), ..Default::default() };
        let (block, txs, traces) =
            self.geth_debug_trace_block(block_number, options, include_transaction_hashes).await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                // GethTrace::Known(GethTraceFrame::FourByteTracer(FourByteFrame(frame))) => {
                //     calls.push(frame)
                // }
                // GethTrace::Known(GethTraceFrame::NoopTracer(_)) => {}
                // _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
                TraceResult::Success { result, tx_hash } => match result {
                    GethTrace::FourByteTracer(frame) => calls.push(frame.0),
                    GethTrace::NoopTracer(_) => {}
                    _ => {
                        return Err(CollectError::CollectError(format!(
                            "invalid trace result in tx {:?}",
                            tx_hash
                        )));
                    }
                },
                TraceResult::Error { error, tx_hash } => {
                    return Err(CollectError::CollectError(format!(
                        "invalid trace result in tx {:?}: {}",
                        tx_hash, error
                    )));
                }
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block call traces
    pub async fn geth_debug_trace_block_prestate(
        &self,
        block_number: u32,
        include_transaction_hashes: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<BTreeMap<Address, AccountState>>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::PreStateTracer);
        let options = GethDebugTracingOptions { tracer: Some(tracer), ..Default::default() };
        let (block, txs, traces) =
            self.geth_debug_trace_block(block_number, options, include_transaction_hashes).await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                // GethTrace::Known(GethTraceFrame::PreStateTracer(PreStateFrame::Default(
                //     PreStateMode(frame),
                // ))) => calls.push(frame),
                // _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
                TraceResult::Success { result, tx_hash } => match result {
                    GethTrace::PreStateTracer(PreStateFrame::Default(frame)) => calls.push(frame.0),
                    _ => {
                        return Err(CollectError::CollectError(format!(
                            "invalid trace result in tx {:?}",
                            tx_hash
                        )));
                    }
                },
                TraceResult::Error { error, tx_hash } => {
                    return Err(CollectError::CollectError(format!(
                        "invalid trace result in tx {:?}: {}",
                        tx_hash, error
                    )));
                }
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block call traces
    pub async fn geth_debug_trace_block_calls(
        &self,
        block_number: u32,
        include_transaction_hashes: bool,
        config: CallConfig,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<CallFrame>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::CallTracer);
        // let config = GethDebugTracerConfig::BuiltInTracer(
        //     GethDebugBuiltInTracerConfig::CallTracer(CallConfig { ..Default::default() }),
        // );
        let options =
            GethDebugTracingOptions::default().with_tracer(tracer).with_call_config(config);
        let (block, txs, traces) =
            self.geth_debug_trace_block(block_number, options, include_transaction_hashes).await?;

        let mut calls = Vec::new();
        let mut traced = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                TraceResult::Success { result, tx_hash } => match result {
                    GethTrace::CallTracer(frame) => {
                        calls.push(frame);
                        traced.push(tx_hash.map(|hash| hash.to_vec()));
                    }
                    _ => {
                        return Err(CollectError::CollectError(format!(
                            "invalid trace result in tx {:?}",
                            tx_hash
                        )));
                    }
                },
                TraceResult::Error { error, tx_hash } => {
                    return Err(CollectError::CollectError(format!(
                        "invalid trace result in tx {:?}: {}",
                        tx_hash, error
                    )));
                }
            }
        }

        if txs.len() != calls.len() {
            return Err(CollectError::CollectError(format!(
                "the node traced {} of the {} transactions of block {block_number}",
                calls.len(),
                txs.len()
            )));
        }

        // a trace names the transaction it is of, so the traces are read by what the node called
        // them rather than lined up against a separately fetched block by position; a row's index
        // is still its position, so the traces have to be in the block's order
        let named = traced.iter().all(Option::is_some);
        if named && include_transaction_hashes && traced != txs {
            return Err(CollectError::CollectError(format!(
                "the traces of block {block_number} are not of its transactions in block order"
            )));
        }
        let txs = if named { traced } else { txs };

        Ok((block, txs, calls))
    }

    /// get geth debug block diff traces
    pub async fn geth_debug_trace_block_diffs(
        &self,
        block_number: u32,
        include_transaction_hashes: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<DiffMode>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::PreStateTracer);
        // let config = GethDebugTracerConfig::BuiltInTracer(
        //     GethDebugBuiltInTracerConfig::PreStateTracer(PreStateConfig { diff_mode: Some(true)
        // }),
        let options = GethDebugTracingOptions::default()
            .with_prestate_config(PreStateConfig {
                diff_mode: Some(true),
                disable_code: None,
                disable_storage: None,
                include_empty: None,
            })
            .with_tracer(tracer);
        let (block, txs, traces) =
            self.geth_debug_trace_block(block_number, options, include_transaction_hashes).await?;

        let mut diffs = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                TraceResult::Success { result, tx_hash } => match result {
                    GethTrace::PreStateTracer(PreStateFrame::Diff(diff)) => diffs.push(diff),
                    GethTrace::JS(serde_json::Value::Object(map)) => {
                        let diff = parse_geth_diff_object(map)?;
                        diffs.push(diff);
                    }
                    _ => {
                        println!("{:?}", result);
                        return Err(CollectError::CollectError(format!(
                            "invalid trace result in tx {:?}",
                            tx_hash
                        )));
                    }
                },
                TraceResult::Error { error, tx_hash } => {
                    return Err(CollectError::CollectError(format!(
                        "invalid trace result in tx {:?}: {}",
                        tx_hash, error
                    )));
                }
            }
        }
        Ok((block, txs, diffs))
    }

    /// get geth debug transaction traces
    pub async fn geth_debug_trace_transaction(
        &self,
        transaction_hash: Vec<u8>,
        options: GethDebugTracingOptions,
        include_block_number: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<GethTrace>)> {
        let ethers_tx = B256::from_slice(&transaction_hash);

        let trace = {
            let _permit = self.permit_request().await;
            self.provider
                .debug_trace_transaction(ethers_tx, options)
                .await
                .map_err(Self::classify)?
        };
        let traces = vec![trace];

        let block_number = if include_block_number {
            match self.get_transaction_by_hash(ethers_tx).await? {
                Some(tx) => tx.block_number.map(|x| x as u32),
                None => {
                    return Err(CollectError::CollectError(
                        "could not get block for txs".to_string(),
                    ));
                }
            }
        } else {
            None
        };

        Ok((block_number, vec![Some(transaction_hash)], traces))
    }

    /// get geth debug block javascript traces
    pub async fn geth_debug_trace_transaction_javascript_traces(
        &self,
        js_tracer: String,
        transaction_hash: Vec<u8>,
        include_block_number: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<serde_json::Value>)> {
        let tracer = GethDebugTracerType::JsTracer(js_tracer);
        let options = GethDebugTracingOptions { tracer: Some(tracer), ..Default::default() };
        let (block, txs, traces) = self
            .geth_debug_trace_transaction(transaction_hash, options, include_block_number)
            .await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                GethTrace::JS(value) => calls.push(value),
                _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block opcode traces
    pub async fn geth_debug_trace_transaction_opcodes(
        &self,
        transaction_hash: Vec<u8>,
        include_block_number: bool,
        options: GethDebugTracingOptions,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<DefaultFrame>)> {
        let (block, txs, traces) = self
            .geth_debug_trace_transaction(transaction_hash, options, include_block_number)
            .await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                GethTrace::Default(frame) => calls.push(frame),
                _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block 4byte traces
    pub async fn geth_debug_trace_transaction_4byte_traces(
        &self,
        transaction_hash: Vec<u8>,
        include_block_number: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<BTreeMap<String, u64>>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::FourByteTracer);
        let options = GethDebugTracingOptions { tracer: Some(tracer), ..Default::default() };
        let (block, txs, traces) = self
            .geth_debug_trace_transaction(transaction_hash, options, include_block_number)
            .await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                GethTrace::FourByteTracer(frame) => calls.push(frame.0),
                _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block call traces
    pub async fn geth_debug_trace_transaction_prestate(
        &self,
        transaction_hash: Vec<u8>,
        include_block_number: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<BTreeMap<Address, AccountState>>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::PreStateTracer);
        let options = GethDebugTracingOptions { tracer: Some(tracer), ..Default::default() };
        let (block, txs, traces) = self
            .geth_debug_trace_transaction(transaction_hash, options, include_block_number)
            .await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                GethTrace::PreStateTracer(PreStateFrame::Default(frame)) => calls.push(frame.0),
                _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block call traces
    pub async fn geth_debug_trace_transaction_calls(
        &self,
        transaction_hash: Vec<u8>,
        include_block_number: bool,
        config: CallConfig,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<CallFrame>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::CallTracer);
        // let config = GethDebugTracerConfig::BuiltInTracer(
        //     GethDebugBuiltInTracerConfig::CallTracer(CallConfig { ..Default::default() }),
        // );
        let options =
            GethDebugTracingOptions::default().with_tracer(tracer).with_call_config(config);
        let (block, txs, traces) = self
            .geth_debug_trace_transaction(transaction_hash, options, include_block_number)
            .await?;

        let mut calls = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                // GethTrace::Known(GethTraceFrame::CallTracer(call_frame)) =>
                // calls.push(call_frame),
                GethTrace::CallTracer(frame) => calls.push(frame),
                _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
            }
        }
        Ok((block, txs, calls))
    }

    /// get geth debug block diff traces
    pub async fn geth_debug_trace_transaction_diffs(
        &self,
        transaction_hash: Vec<u8>,
        include_transaction_hashes: bool,
    ) -> Result<(Option<u32>, Vec<Option<Vec<u8>>>, Vec<DiffMode>)> {
        let tracer = GethDebugTracerType::BuiltInTracer(GethDebugBuiltInTracerType::PreStateTracer);
        // let config = GethDebugTracerConfig::BuiltInTracer(
        //     GethDebugBuiltInTracerConfig::PreStateTracer(PreStateConfig { diff_mode: Some(true)
        // }), );
        let options = GethDebugTracingOptions::default().with_tracer(tracer).with_prestate_config(
            PreStateConfig {
                diff_mode: Some(true),
                disable_code: None,
                disable_storage: None,
                include_empty: None,
            },
        );
        let (block, txs, traces) = self
            .geth_debug_trace_transaction(transaction_hash, options, include_transaction_hashes)
            .await?;

        let mut diffs = Vec::new();
        for trace in traces.into_iter() {
            match trace {
                // GethTrace::Known(GethTraceFrame::PreStateTracer(PreStateFrame::Diff(diff))) => {
                //     diffs.push(diff)
                // }
                GethTrace::PreStateTracer(PreStateFrame::Diff(diff)) => diffs.push(diff),
                _ => return Err(CollectError::CollectError("invalid trace result".to_string())),
            }
        }
        Ok((block, txs, diffs))
    }

    async fn permit_request(
        &self,
    ) -> Option<::core::result::Result<SemaphorePermit<'_>, AcquireError>> {
        let permit = match &*self.semaphore {
            Some(semaphore) => Some(semaphore.acquire().await),
            _ => None,
        };
        if let Some(limiter) = &*self.rate_limiter {
            limiter.until_ready().await;
        }
        permit
    }

    fn map_err<T>(res: ::core::result::Result<T, RpcError<TransportErrorKind>>) -> Result<T> {
        res.map_err(Self::classify)
    }

    fn classify(error: RpcError<TransportErrorKind>) -> CollectError {
        // 4444 is the code execution-apis reserves for history a node has pruned, on every
        // method that reads a past block, see src/eth/block.yaml
        if error.as_error_resp().is_some_and(|response| response.code == 4444) {
            CollectError::DataUnavailable(format!("the node has pruned this history: {error}"))
        } else if Self::is_too_large(&error) {
            CollectError::TooLarge(error.to_string())
        } else {
            CollectError::ProviderError(error)
        }
    }

    /// Whether the answer to a request is larger than the node or this source will handle. Asking
    /// again gets the same answer, so a caller can only ask for less.
    fn is_too_large(error: &RpcError<TransportErrorKind>) -> bool {
        match error {
            RpcError::Transport(TransportErrorKind::Custom(error)) => {
                error.downcast_ref::<ResponseBudgetExceeded>().is_some() ||
                    error.downcast_ref::<ResponseTooLarge>().is_some()
            }
            // jsonrpsee's code for a response over the node's --rpc.max-response-size, and the
            // message reth's tracer stops a trace with once it outgrows --rpc.max-trace-bytes
            RpcError::ErrorResp(response) => {
                response.code == -32008 ||
                    response.message.contains("trace recorded byte limit exceeded")
            }
            _ => false,
        }
    }
}

use crate::err;
use std::collections::BTreeMap;

fn parse_geth_diff_object(map: serde_json::Map<String, serde_json::Value>) -> Result<DiffMode> {
    let pre: BTreeMap<Address, AccountState> = serde_json::from_value(map["pre"].clone())
        .map_err(|_| err("cannot deserialize pre diff"))?;
    let post: BTreeMap<Address, AccountState> = serde_json::from_value(map["post"].clone())
        .map_err(|_| err("cannot deserialize pre diff"))?;

    Ok(DiffMode { pre, post })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    /// A node that answers `eth_chainId` and fails every other method with `code`
    async fn source_failing_with(code: i64) -> Source {
        source_answering(serde_json::json!({ "code": code, "message": "stub" }), false).await
    }

    /// A node that answers `eth_chainId` and every other method with a null result
    async fn source_answering_null() -> Source {
        source_answering(serde_json::Value::Null, true).await
    }

    async fn source_answering(answer: serde_json::Value, is_result: bool) -> Source {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a stub node");
        let address = listener.local_addr().expect("read the stub node address");
        std::thread::spawn(move || {
            let answer = answer;
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut buffer = [0u8; 8192];
                let Ok(read) = stream.read(&mut buffer) else { continue };
                let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
                let body = request.split("\r\n\r\n").nth(1).unwrap_or_default();
                let id = serde_json::from_str::<serde_json::Value>(body)
                    .ok()
                    .and_then(|request| request.get("id").cloned())
                    .unwrap_or_else(|| serde_json::json!(1));
                let payload = if body.contains("eth_chainId") {
                    serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": "0x1" })
                } else if is_result {
                    serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": answer })
                } else {
                    serde_json::json!({ "jsonrpc": "2.0", "id": id, "error": answer })
                }
                .to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                    payload.len()
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });

        Source::connect(SourceOptions {
            rpc_url: format!("http://{address}"),
            max_retries: 0,
            ..Default::default()
        })
        .await
        .expect("connect to the stub node")
    }

    #[tokio::test]
    async fn a_block_access_list_a_node_cannot_serve_is_unavailable_rather_than_a_failure() {
        for code in [-32001, 4444] {
            let source = source_failing_with(code).await;

            let error = source.get_block_access_list(1).await.expect_err("an error");

            assert!(
                matches!(error, CollectError::DataUnavailable(_)),
                "error {code} gave {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_block_the_node_does_not_know_is_a_failure_rather_than_unavailable() {
        let source = source_answering_null().await;

        let error = source.get_block_access_list(1).await.expect_err("an error");

        assert!(matches!(error, CollectError::CollectError(_)), "got {error:?}");
    }

    #[tokio::test]
    async fn pruned_history_is_unavailable_on_every_method_that_reads_a_block() {
        let source = source_failing_with(4444).await;

        let error = source.get_block(1, BlockTransactionsKind::Hashes).await.expect_err("an error");

        assert!(matches!(error, CollectError::DataUnavailable(_)), "got {error:?}");
    }

    #[tokio::test]
    async fn a_trace_over_the_nodes_own_limits_is_too_large() {
        let answers = [
            serde_json::json!({ "code": -32008, "message": "Response is too big" }),
            serde_json::json!({
                "code": -32603,
                "message": "internal EVM error occurred when executing transaction 0x91: fatal error: trace recorded byte limit exceeded"
            }),
        ];
        for answer in answers {
            let source = source_answering(answer.clone(), false).await;

            let trace = source.trace_block(1).await.expect_err("an error");
            let block_access_list = source.get_block_access_list(1).await.expect_err("an error");

            assert!(matches!(trace, CollectError::TooLarge(_)), "{answer} gave {trace:?}");
            assert!(
                matches!(block_access_list, CollectError::TooLarge(_)),
                "{answer} gave {block_access_list:?}"
            );
        }
        let other = source_answering(
            serde_json::json!({ "code": -32603, "message": "internal error" }),
            false,
        )
        .await;
        let error = other.trace_block(1).await.expect_err("an error");
        assert!(matches!(error, CollectError::ProviderError(_)), "got {error:?}");
    }

    #[tokio::test]
    async fn a_response_cap_on_an_endpoint_that_cannot_take_one_is_refused() {
        let options = SourceOptions {
            rpc_url: "ws://127.0.0.1:1".to_string(),
            max_response_bytes: Some(1),
            ..Default::default()
        };

        let error = Source::connect(options).await.expect_err("an error");

        assert!(matches!(error, CollectError::RPCError(_)), "got {error:?}");
    }

    #[tokio::test]
    async fn any_other_block_access_list_error_is_a_failure() {
        for code in [-32000, -32601] {
            let source = source_failing_with(code).await;

            let error = source.get_block_access_list(1).await.expect_err("an error");

            assert!(matches!(error, CollectError::CollectError(_)), "error {code} gave {error:?}");
        }
    }
}
