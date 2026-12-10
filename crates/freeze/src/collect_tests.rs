use crate::*;
use alloy::{
    eips::eip7928::AccountChanges,
    primitives::{Address, B256, U256},
};
use std::{
    collections::HashMap,
    io::{Read, Write},
    sync::Arc,
};

type Handler = Arc<dyn Fn(&str, &serde_json::Value) -> serde_json::Value + Send + Sync>;

fn read_request(stream: &mut std::net::TcpStream) -> String {
    let mut data = Vec::new();
    let mut buffer = [0u8; 65536];
    while let Ok(read) = stream.read(&mut buffer) {
        if read == 0 {
            break;
        }
        data.extend_from_slice(&buffer[..read]);
        let text = String::from_utf8_lossy(&data).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|line| {
                    let lower = line.to_ascii_lowercase();
                    lower
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if body.len() >= length {
                return body.to_string();
            }
        }
    }
    String::new()
}

/// A stub node: `handler(method, params)` returns `{"result": ..}` or `{"error": ..}`
async fn stub(handler: Handler) -> Source {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let handler = handler.clone();
            std::thread::spawn(move || {
                let body = read_request(&mut stream);
                let request: serde_json::Value = serde_json::from_str(&body).unwrap();
                let method = request["method"].as_str().unwrap().to_string();
                let mut reply = if method == "eth_chainId" {
                    serde_json::json!({ "result": "0x1" })
                } else {
                    handler(&method, &request["params"])
                };
                let object = reply.as_object_mut().unwrap();
                object.insert("jsonrpc".into(), "2.0".into());
                object.insert("id".into(), request["id"].clone());
                let payload = reply.to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                    payload.len()
                );
                let _ = stream.write_all(response.as_bytes());
            });
        }
    });
    Source::connect(SourceOptions {
        rpc_url: format!("http://{address}"),
        max_retries: 0,
        ..Default::default()
    })
    .await
    .unwrap()
}

fn block_param(params: &serde_json::Value) -> u64 {
    u64::from_str_radix(params[0].as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
}

fn query(datatype: Datatype, columns: &[&str], from: u64, to: u64) -> Arc<Query> {
    let schema = datatype
        .table_schema(
            &[U256Type::String],
            &ColumnEncoding::Hex,
            &None,
            &None,
            &Some(columns.iter().map(|c| c.to_string()).collect()),
            Some(datatype.default_sort()),
            None,
        )
        .unwrap();
    let partition = Partition {
        block_numbers: Some(vec![BlockChunk::Range(from, to)]),
        ..Partition::default()
    };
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

fn hash(byte: u8) -> String {
    format!("0x{}", alloy::hex::encode(B256::with_last_byte(byte)))
}

fn receipt_json(byte: u8, index: u64) -> serde_json::Value {
    serde_json::json!({
        "type": "0x2",
        "status": "0x1",
        "cumulativeGasUsed": "0x5208",
        "logs": [],
        "logsBloom": format!("0x{}", "0".repeat(512)),
        "transactionHash": hash(byte),
        "transactionIndex": format!("0x{index:x}"),
        "blockHash": hash(0xbb),
        "blockNumber": "0x1",
        "gasUsed": "0x5208",
        "effectiveGasPrice": "0x1",
        "from": "0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001",
        "to": "0x4200000000000000000000000000000000000015",
        "contractAddress": null
    })
}

fn block_json(number: u64, hashes: &[String]) -> serde_json::Value {
    serde_json::json!({
        "hash": hash(0xbb),
        "parentHash": hash(0xaa),
        "sha3Uncles": hash(0x02),
        "miner": "0x4200000000000000000000000000000000000015",
        "stateRoot": hash(0x03),
        "transactionsRoot": hash(0x04),
        "receiptsRoot": hash(0x05),
        "logsBloom": format!("0x{}", "0".repeat(512)),
        "difficulty": "0x0",
        "number": format!("0x{number:x}"),
        "gasLimit": "0x1c9c380",
        "gasUsed": "0xf618",
        "timestamp": "0x688a5ce3",
        "extraData": "0x",
        "mixHash": hash(0x06),
        "nonce": "0x0000000000000000",
        "baseFeePerGas": "0x1",
        "transactions": hashes,
        "uncles": []
    })
}

// A row of gas_dimensions is numbered by its position, so traces out of block order fail rather
// than number one transaction's gas by another's position.
#[tokio::test]
async fn traces_out_of_block_order_fail() {
    let block_hashes: Vec<String> = vec![hash(0xa), hash(0xb)];
    let source = stub(Arc::new(move |method, _params| match method {
        "debug_traceBlockByNumber" => {
            let frame = |gas: &str| {
                serde_json::json!({
                    "type": "CALL",
                    "from": "0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001",
                    "to": "0x4200000000000000000000000000000000000015",
                    "gas": "0x10000",
                    "gasUsed": gas,
                    "input": "0x",
                    "value": "0x0"
                })
            };
            // tx b's trace first, tx a's second
            serde_json::json!({ "result": [
                { "txHash": hash(0xb), "result": frame("0xbbbb") },
                { "txHash": hash(0xa), "result": frame("0xaaaa") }
            ]})
        }
        "eth_getBlockByNumber" => serde_json::json!({ "result": block_json(1, &block_hashes) }),
        other => panic!("unexpected {other}"),
    }))
    .await;

    let source = Arc::new(source);

    for columns in [
        &["block_number", "transaction_index", "transaction_hash", "gas_used"][..],
        &["block_number", "transaction_index", "gas_used"][..],
    ] {
        let result =
            collect(query(Datatype::GasDimensions, columns, 1, 1), Arc::clone(&source)).await;

        assert!(matches!(result, Err(CollectError::CollectError(_))), "{columns:?}: {result:?}");
    }
}

// The blocks of a range arrive in whatever order their requests finish, and the rows of one
// transaction keep the order the block gave them regardless.
#[test]
fn the_rows_of_one_transaction_keep_their_order_whichever_block_arrives_first() {
    let datatype = Datatype::BalStorageChanges;
    let schema = datatype
        .table_schema(
            &[U256Type::String],
            &ColumnEncoding::Hex,
            &None,
            &None,
            &Some(
                ["block_number", "transaction_index", "address", "slot"]
                    .iter()
                    .map(|c| c.to_string())
                    .collect(),
            ),
            Some(datatype.default_sort()),
            None,
        )
        .unwrap();
    let schemas = HashMap::from([(datatype, schema)]);
    // one block's list: accounts in address order, each touched by transactions 0..3 in turn
    let push_block = |columns: &mut BalStorageChanges, block: u32| {
        for slot in 0..40u32 {
            columns.n_rows += 1;
            columns.block_number.push(Some(block));
            columns.block_access_index.push(1);
            columns.transaction_index.push(Some(slot % 3));
            columns.transaction_hash.push(None);
            columns.address.push(Address::with_last_byte(1).to_vec());
            columns.slot.push(B256::from(U256::from(slot)).to_vec());
            columns.new_value.push(B256::ZERO.to_vec());
        }
    };
    let order_of_block_7_tx_0 = |blocks: &[u32]| {
        let mut columns = BalStorageChanges::default();
        for block in blocks {
            push_block(&mut columns, *block);
        }
        let df = columns.create_dfs(&schemas, 1).unwrap().remove(&datatype).unwrap();
        let b: Vec<Option<u32>> =
            df.column("block_number").unwrap().u32().unwrap().iter().collect();
        let t: Vec<Option<u32>> =
            df.column("transaction_index").unwrap().u32().unwrap().iter().collect();
        let s: Vec<String> = df
            .column("slot")
            .unwrap()
            .str()
            .unwrap()
            .iter()
            .map(|s| s.unwrap()[60..].to_string())
            .collect();
        (0..s.len())
            .filter(|&i| b[i] == Some(7) && t[i] == Some(0))
            .map(|i| s[i].clone())
            .collect::<Vec<_>>()
    };

    let first = order_of_block_7_tx_0(&[7, 8, 9]);
    let last = order_of_block_7_tx_0(&[9, 8, 7]);
    let listed: Vec<String> =
        (0..40u32).filter(|slot| slot % 3 == 0).map(|slot| format!("{slot:06x}")).collect();
    assert_eq!(first, listed);
    assert_eq!(last, listed);
}

fn full_tx(byte: u8, index: u64) -> serde_json::Value {
    serde_json::json!({
        "type": "0x2", "chainId": "0x1",
        "from": "0x14a730f64980003df6f82f70c6083cf31e25b5e7",
        "to": "0xf1daa8021ebb6e4bd8baee3da1ef4e8a61ae93d4",
        "value": "0x2a", "gas": "0x5208", "input": "0x", "nonce": format!("0x{index:x}"),
        "maxFeePerGas": "0x3b9aca00", "maxPriorityFeePerGas": "0x1", "accessList": [],
        "r": "0x1", "s": "0x2", "yParity": "0x1",
        "hash": hash(byte), "blockHash": hash(0xbb), "blockNumber": "0x1",
        "transactionIndex": format!("0x{index:x}")
    })
}

// With --exclude-failed, a failed receipt of another transaction is still a receipt that is not
// the transaction's own.
#[tokio::test]
async fn exclude_failed_still_checks_whose_receipt_it_is() {
    let source = stub(Arc::new(move |method, _params| match method {
        "eth_getBlockByNumber" => {
            let mut block = block_json(1, &[]);
            block["transactions"] = serde_json::json!([full_tx(0xa, 0), full_tx(0xb, 1)]);
            serde_json::json!({ "result": block })
        }
        // the node repeats tx b's receipt, which failed, in tx a's place
        "eth_getBlockReceipts" => {
            let mut failed = receipt_json(0xb, 1);
            failed["status"] = "0x0".into();
            serde_json::json!({ "result": [failed.clone(), failed] })
        }
        other => panic!("unexpected {other}"),
    }))
    .await;
    let mut query = (*query(
        Datatype::Transactions,
        &["block_number", "transaction_index", "transaction_hash", "gas_used"],
        1,
        1,
    ))
    .clone();
    query.exclude_failed = true;

    let result = collect(Arc::new(query), Arc::new(source)).await;

    assert!(matches!(result, Err(CollectError::CollectError(_))), "{result:?}");
}

fn block_with_list_hash(number: u64, list: &[AccountChanges]) -> serde_json::Value {
    let mut block = block_json(number, &[]);
    block["blockAccessListHash"] =
        format!("{}", alloy::eips::eip7928::compute_block_access_list_hash(list)).into();
    block
}

// The header commits to the block access list, so a list the node serves wrongly fails.
#[tokio::test]
async fn a_block_access_list_that_does_not_hash_to_the_header_fails() {
    let committed = vec![AccountChanges::new(Address::with_last_byte(0x42))];
    let served = vec![AccountChanges::new(Address::with_last_byte(0x43))];
    let source = Arc::new(
        stub(Arc::new(move |method, params| match (method, block_param(params)) {
            ("eth_getBlockAccessList", _) => serde_json::json!({ "result": served.clone() }),
            ("eth_getBlockByNumber", 1) => {
                serde_json::json!({ "result": block_with_list_hash(1, &committed) })
            }
            ("eth_getBlockByNumber", number) => {
                serde_json::json!({ "result": block_with_list_hash(number, &served) })
            }
            (other, _) => panic!("unexpected {other}"),
        }))
        .await,
    );

    let wrong =
        collect(query(Datatype::BalAccounts, &["block_number", "address"], 1, 1), source.clone())
            .await;
    let right =
        collect(query(Datatype::BalAccounts, &["block_number", "address"], 2, 2), source).await;

    assert!(matches!(wrong, Err(CollectError::CollectError(_))), "{wrong:?}");
    assert_eq!(right.unwrap().height(), 1);
}

// A minimal proxy (EIP-1167) deployed on mainnet in block 23000026, whose init code differs from
// the runtime code it returns, so each hash belongs to exactly one of them.
#[tokio::test]
async fn a_contract_hashes_its_init_code_and_its_code_each_into_its_own_column() {
    let init = "0x3d602d80600a3d3981f3363d3d373d3d3d363d73fe02a32cbe0cb9ad9a945576a5bb53a3c123a3a35af43d82803e903d91602b57fd5bf3";
    let code = "0x363d3d373d3d3d363d73fe02a32cbe0cb9ad9a945576a5bb53a3c123a3a35af43d82803e903d91602b57fd5bf3";
    let source = stub(Arc::new(move |method, _params| match method {
        "trace_block" => serde_json::json!({ "result": [{
            "action": {
                "from": "0x2971adfa57b20e5a416ae5a708a8655a9c74f723",
                "gas": "0x10000",
                "init": init,
                "value": "0x0",
                "creationMethod": "create"
            },
            "blockHash": hash(0xbb),
            "blockNumber": 1,
            "result": {
                "address": "0x9f1eb7bf7b105bd7baa144286c836ccb85d41417",
                "code": code,
                "gasUsed": "0x5208"
            },
            "subtraces": 0,
            "traceAddress": [],
            "transactionHash": hash(0xa),
            "transactionPosition": 0,
            "type": "create"
        }]}),
        other => panic!("unexpected {other}"),
    }))
    .await;

    let df = collect(
        query(
            Datatype::Contracts,
            &["block_number", "create_index", "init_code_hash", "code_hash"],
            1,
            1,
        ),
        Arc::new(source),
    )
    .await
    .unwrap();

    let column = |name: &str| df.column(name).unwrap().str().unwrap().get(0).unwrap().to_string();
    assert_eq!(
        column("init_code_hash"),
        "0x269179116bc54c44db2053d1b6076ac2eacd45b921cf397525f967ff87095344"
    );
    assert_eq!(
        column("code_hash"),
        "0xf51217697e54d3e7c4d961223d0ec7a0f4962b08eb43d9e27c22df8e30b6b3e1"
    );
}
