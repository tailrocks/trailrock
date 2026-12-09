use trailrock_core::policy::PolicyError;

use super::store::{Lsn, StoreError};

/// Why the sink refused a delivery. etl does not advance its checkpoint for it, so the pipeline
/// fails (or retries) instead of dropping a change.
#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("column policy: {0}")]
    Policy(#[from] PolicyError),
    /// A table in the publication that the sink was not told about (K5, K6).
    #[error("table {schema}.{table} is in the publication but has no capture policy")]
    UnknownTable { schema: String, table: String },
    /// An update row with values left out (unchanged TOAST). The tables must be
    /// `REPLICA IDENTITY FULL` (K4).
    #[error("an update of {0} left unchanged values out of its after image")]
    PartialRow(String),
    /// A delete or update with no full before image (K4).
    #[error("a change of {0} has no full before image: the table is not REPLICA IDENTITY FULL")]
    NoBeforeImage(String),
    #[error("{table}.{column}: {problem}")]
    Column {
        table: String,
        column: String,
        problem: String,
    },
    /// No `BEGIN` of the transaction reached the sink, so its commit time is unknown.
    #[error("the commit time of the transaction at {0} is unknown: its BEGIN was not delivered")]
    UnknownCommitDate(Lsn),
    /// The sink was shut down.
    #[error("the sink is shut down")]
    Closed,
}
