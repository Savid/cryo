use crate::types::Datatype;

/// enum of possible sets of datatypes that cryo can collect
/// used when multiple datatypes are collected together
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
pub enum MultiDatatype {
    /// EIP-7928 bal storage changes, bal storage reads, bal balance changes, bal nonce changes,
    /// and bal code changes
    BlockAccessLists,

    /// blocks and transactions
    BlocksAndTransactions,

    /// call trace derivatives
    CallTraceDerivatives,

    /// geth debug versions of balance diffs, code diffs, nonce diffs, and storage diffs
    GethStateDiffs,

    /// balance diffs, code diffs, nonce diffs, and storage diffs
    StateDiffs,

    /// balance reads, code reads, nonce reads, and storage reads
    StateReads,
}

impl MultiDatatype {
    /// individual datatypes
    pub fn datatypes(&self) -> Vec<Datatype> {
        match &self {
            MultiDatatype::BlockAccessLists => vec![
                Datatype::BalAccounts,
                Datatype::BalBalanceChanges,
                Datatype::BalCodeChanges,
                Datatype::BalNonceChanges,
                Datatype::BalStorageChanges,
                Datatype::BalStorageReads,
            ],
            MultiDatatype::BlocksAndTransactions => vec![Datatype::Blocks, Datatype::Transactions],
            MultiDatatype::CallTraceDerivatives => {
                vec![Datatype::Contracts, Datatype::NativeTransfers, Datatype::Traces]
            }
            MultiDatatype::GethStateDiffs => vec![
                Datatype::GethBalanceDiffs,
                Datatype::GethCodeDiffs,
                Datatype::GethNonceDiffs,
                Datatype::GethStorageDiffs,
            ],
            MultiDatatype::StateDiffs => vec![
                Datatype::BalanceDiffs,
                Datatype::CodeDiffs,
                Datatype::NonceDiffs,
                Datatype::StorageDiffs,
            ],
            MultiDatatype::StateReads => vec![
                Datatype::BalanceReads,
                Datatype::CodeReads,
                Datatype::NonceReads,
                Datatype::StorageReads,
            ],
        }
    }

    /// return all variants of multi datatype
    pub fn variants() -> Vec<MultiDatatype> {
        vec![
            MultiDatatype::BlockAccessLists,
            MultiDatatype::BlocksAndTransactions,
            MultiDatatype::CallTraceDerivatives,
            MultiDatatype::GethStateDiffs,
            MultiDatatype::StateDiffs,
            MultiDatatype::StateReads,
        ]
    }

    /// name
    pub fn name(&self) -> String {
        format!("{}", heck::AsSnakeCase(format!("{:?}", self)))
    }
}
