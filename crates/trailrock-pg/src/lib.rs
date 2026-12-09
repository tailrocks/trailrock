#![forbid(unsafe_code)]

//! Postgres side of the Trailrock audit kit.
//!
//! [`install`] puts the capture schema (`trailrock.*`) into a product database; [`capture_sql`]
//! hands the same text to a migration tool that wants to ship it as a migration file.
//! [`audited_table!`] declares a captured table, [`register`] (or its SQL) wires the table in, and
//! [`check`] (the `trailrock-pg check` command) compares the catalog with the registry.
//! With the feature `deadpool`, `AuditedTransaction` opens a transaction that carries its
//! operation and writes semantic events to the outbox.
//! With the feature `sink`, [`sink::Sink`] is the supabase/etl destination that moves stamps,
//! outbox rows and row changes into a record store.

#[cfg(feature = "deadpool")]
mod audited_tx;
mod check;
mod install;
mod register;
#[cfg(feature = "sink")]
pub mod sink;

#[cfg(feature = "deadpool")]
pub use audited_tx::{AuditedTransaction, AuditedTxError, EventFields, Severity};
pub use check::{Finding, check};
pub use install::{
    CAPTURE_DDL, InstallError, InstallOutcome, SCHEMA_VERSION, capture_sql, install,
};
pub use register::{AuditedTable, Class, Policy, register};
