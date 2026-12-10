//! How much memory a collection holds when the node's answers are larger than it may take.
//!
//! The allocator counts every live byte in this test binary, so the peaks and leftovers below are
//! exact rather than read off the process's resident set.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::HashMap,
    io::{Read, Write},
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use cryo_freeze::{
    AddressChunk, BlockChunk, CallDataChunk, CollectError, ColumnEncoding, Datatype, Dim,
    MetaDatatype, Partition, Query, QueryLabels, ResponseBudget, Source, SourceOptions,
    TimeDimension, U256Type, collect,
};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
            let live = LIVE.fetch_add(new_size, Ordering::Relaxed) + new_size;
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The tests share the allocator's counts, so they take turns.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const MB: usize = 1 << 20;
const BLOCKS: u64 = 8;
const TRACES_PER_BLOCK: usize = 2_000;
const CALL_BYTES: usize = 100_000;

/// The live bytes before `run` and the most it held above that while running.
struct Measured<T> {
    output: T,
    peak: usize,
    left: usize,
}

async fn measure<T>(run: impl std::future::Future<Output = T>) -> Measured<T> {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let output = run.await;
    let peak = PEAK.load(Ordering::Relaxed).saturating_sub(before);
    // Connections the client is done with close on a background task.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let left = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    Measured { output, peak, left }
}

/// How the node says where a body ends.
#[derive(Clone, Copy)]
enum Framing {
    ContentLength,
    UntilClose,
}

/// A node whose every `trace_block` answer is the same `TRACES_PER_BLOCK` calls, each carrying
/// 2 KB of call data, and whose every `eth_call` answer is `CALL_BYTES` of output. Bodies are
/// written from one shared buffer in 1 MiB parts, so serving costs nothing here and the requests
/// of a collection are downloading at the same time.
fn node(framing: Framing) -> (String, usize) {
    let trace = serde_json::json!({
        "action": {
            "callType": "call",
            "from": format!("0x{}", "11".repeat(20)),
            "gas": "0x0",
            "input": format!("0x{}", "ab".repeat(2048)),
            "to": format!("0x{}", "22".repeat(20)),
            "value": "0x1"
        },
        "blockHash": format!("0x{}", "33".repeat(32)),
        "blockNumber": 1,
        "result": {"gasUsed": "0x0", "output": "0x"},
        "subtraces": 0,
        "traceAddress": [],
        "transactionHash": format!("0x{}", "44".repeat(32)),
        "transactionPosition": 0,
        "type": "call"
    })
    .to_string();
    let result = Arc::new(format!("[{}]", vec![trace; TRACES_PER_BLOCK].join(",")).into_bytes());
    let block_bytes = result.len();
    let call = Arc::new(format!("\"0x{}\"", "ab".repeat(CALL_BYTES)).into_bytes());

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let result = Arc::clone(&result);
            let call = Arc::clone(&call);
            std::thread::spawn(move || {
                let mut request = Vec::new();
                let mut buffer = [0u8; 4096];
                let body = loop {
                    let Ok(read) = stream.read(&mut buffer) else { return };
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&buffer[..read]);
                    let text = String::from_utf8_lossy(&request);
                    let Some((head, body)) = text.split_once("\r\n\r\n") else { continue };
                    let length = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    if body.len() >= length {
                        break body.to_string();
                    }
                };
                let request: serde_json::Value = serde_json::from_str(&body).unwrap();
                let id = request["id"].to_string();
                let prefix = format!(r#"{{"jsonrpc":"2.0","id":{id},"result":"#);
                let answer: &[u8] = match request["method"].as_str() {
                    Some("eth_chainId") => b"\"0x1\"",
                    Some("trace_block") => &result,
                    Some("eth_call") => &call,
                    _ => b"null",
                };
                let length = match framing {
                    Framing::ContentLength => {
                        format!("content-length: {}\r\n", prefix.len() + answer.len() + 1)
                    }
                    Framing::UntilClose => String::new(),
                };
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n{length}connection: close\r\n\r\n{prefix}"
                );
                let _ = stream.write_all(head.as_bytes());
                for part in answer.chunks(MB) {
                    if stream.write_all(part).is_err() {
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                let _ = stream.write_all(b"}");
            });
        }
    });
    (format!("http://{address}"), block_bytes)
}

fn traces(from: u64, to: u64) -> Arc<Query> {
    let datatype = Datatype::Traces;
    let schema = datatype
        .table_schema(&[U256Type::String], &ColumnEncoding::Hex, &None, &None, &None, None, None)
        .unwrap();
    let partition =
        Partition { block_numbers: Some(vec![BlockChunk::Range(from, to)]), ..Default::default() };
    Arc::new(Query {
        datatypes: vec![MetaDatatype::Scalar(datatype)],
        schemas: HashMap::from([(datatype, schema)]),
        time_dimension: TimeDimension::Blocks,
        partitions: vec![partition],
        partitioned_by: vec![Dim::BlockNumber],
        exclude_failed: false,
        js_tracer: None,
        labels: QueryLabels { align: false, reorg_buffer: 0 },
    })
}

fn eth_calls(from: u64, to: u64) -> Arc<Query> {
    let datatype = Datatype::EthCalls;
    let schema = datatype
        .table_schema(&[U256Type::String], &ColumnEncoding::Hex, &None, &None, &None, None, None)
        .unwrap();
    let partition = Partition {
        block_numbers: Some(vec![BlockChunk::Range(from, to)]),
        contracts: Some(vec![AddressChunk::Values(vec![vec![0x55; 20]])]),
        call_datas: Some(vec![CallDataChunk::Values(vec![vec![0x12, 0x34, 0x56, 0x78]])]),
        ..Default::default()
    };
    Arc::new(Query {
        datatypes: vec![MetaDatatype::Scalar(datatype)],
        schemas: HashMap::from([(datatype, schema)]),
        time_dimension: TimeDimension::Blocks,
        partitions: vec![partition],
        partitioned_by: vec![Dim::BlockNumber, Dim::Contract, Dim::CallData],
        exclude_failed: false,
        js_tracer: None,
        labels: QueryLabels { align: false, reorg_buffer: 0 },
    })
}

/// A source with cryo's default of 100 requests in flight and its retries, so every block of a
/// range downloads at once, as it does for a caller that keeps the defaults.
async fn source(url: String, max_response_bytes: Option<usize>) -> Arc<Source> {
    let options = SourceOptions {
        rpc_url: url,
        inner_request_size: 1,
        max_response_bytes,
        ..Default::default()
    };
    Arc::new(Source::connect(options).await.unwrap())
}

// The range is eight blocks of about 8.7 MB of traces each, downloading at once, and the budget
// holds two and a half of them. Each attempt is the same deterministic failure a deriver
// retries, so what one attempt leaves behind would pile up across retries. A node that gives each
// body's length is charged for it up front, and one that does not is charged as the body arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_collection_over_its_budget_stops_there_and_keeps_nothing_across_retries() {
    let _serial = SERIAL.lock().await;
    for framing in [Framing::ContentLength, Framing::UntilClose] {
        let (url, block_bytes) = node(framing);
        let source = source(url, None).await;
        let budget = block_bytes * 5 / 2;

        let whole = measure(collect(traces(1, BLOCKS), Arc::clone(&source))).await;
        assert_eq!(whole.output.unwrap().height(), BLOCKS as usize * TRACES_PER_BLOCK);

        let mut leftovers = Vec::new();
        for attempt in 0..5 {
            let capped = measure(
                ResponseBudget::new(budget as u64)
                    .scope(collect(traces(1, BLOCKS), Arc::clone(&source))),
            )
            .await;

            match capped.output {
                Err(CollectError::TooLarge(_)) => {}
                other => panic!(
                    "attempt {attempt} gave {:?} rather than TooLarge",
                    other.map(|df| df.height())
                ),
            }
            assert!(
                capped.peak < 2 * budget,
                "attempt {attempt} held {} MB at its peak on a budget of {} MB, against {} MB for \
                 the whole range",
                capped.peak / MB,
                budget / MB,
                whole.peak / MB
            );
            leftovers.push(capped.left);
        }

        assert!(
            leftovers.iter().all(|left| *left < 2 * MB),
            "failed attempts left {leftovers:?} bytes behind each"
        );
    }
}

// A call's output over the budget fails the collection. Read as a failed call, it would be a row
// of null output that passes for a call that reverted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_over_the_budget_fails_the_collection_rather_than_reading_as_a_revert() {
    let _serial = SERIAL.lock().await;
    let (url, _) = node(Framing::ContentLength);
    let source = source(url, None).await;

    let collected =
        ResponseBudget::new(3 * CALL_BYTES as u64).scope(collect(eth_calls(1, 10), source)).await;

    assert!(
        matches!(collected, Err(CollectError::TooLarge(_))),
        "gave {:?}",
        collected.map(|df| df.height())
    );
}

// A single answer larger than the source takes is refused from its content length before its
// body is read, and as it arrives when the node does not say how long it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_over_the_size_cap_is_too_large_and_never_read_whole() {
    let _serial = SERIAL.lock().await;
    for framing in [Framing::ContentLength, Framing::UntilClose] {
        let (url, block_bytes) = node(framing);
        let source = source(url, Some(block_bytes / 4)).await;

        let capped = measure(collect(traces(1, 1), source)).await;

        assert!(
            matches!(capped.output, Err(CollectError::TooLarge(_))),
            "gave {:?}",
            capped.output.map(|df| df.height())
        );
        assert!(
            capped.peak < block_bytes * 3 / 4,
            "held {} bytes of an answer it refused",
            capped.peak
        );
    }
}
