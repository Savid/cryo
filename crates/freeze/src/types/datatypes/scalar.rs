use crate::{ColumnType, datasets::*, define_datatypes, types::columns::ColumnData, *};
use polars::prelude::*;
use std::collections::HashMap;

define_datatypes!(
    AddressAppearances,
    BalAccounts,
    BalBalanceChanges,
    BalCodeChanges,
    BalNonceChanges,
    BalStorageChanges,
    BalStorageReads,
    BalanceDiffs,
    BalanceReads,
    Balances,
    Blocks,
    CodeDiffs,
    CodeReads,
    Codes,
    Contracts,
    Erc20Balances,
    Erc20Metadata,
    Erc20Supplies,
    Erc20Transfers,
    Erc20Approvals,
    Erc721Metadata,
    Erc721Transfers,
    EthCalls,
    FourByteCounts,
    GasDimensions,
    GethCalls,
    GethCodeDiffs,
    GethBalanceDiffs,
    GethStorageDiffs,
    GethNonceDiffs,
    GethOpcodes,
    JavascriptTraces,
    Logs,
    NativeTransfers,
    NonceDiffs,
    NonceReads,
    Nonces,
    Receipts,
    Slots,
    StorageDiffs,
    StorageReads,
    Traces,
    TraceCalls,
    Transactions,
    VmTraces,
    Withdrawals,
);

impl Datatype {
    fn alias_map() -> Result<HashMap<String, Datatype>, ParseError> {
        let mut map = HashMap::new();
        for datatype in Datatype::all() {
            let key = datatype.name();
            if map.contains_key(&key) {
                return Err(ParseError::ParseError("conflict in datatype names".to_string()));
            }
            map.insert(key, datatype);
            for key in datatype.aliases().into_iter() {
                if map.contains_key(key) {
                    return Err(ParseError::ParseError("conflict in datatype names".to_string()));
                }
                map.insert(key.to_owned(), datatype);
            }
        }
        Ok(map)
    }
}

impl std::str::FromStr for Datatype {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Datatype, ParseError> {
        let mut map = Datatype::alias_map()?;
        map.remove(s)
            .ok_or_else(|| ParseError::ParseError(format!("no datatype matches input: {}", s)))
    }
}
