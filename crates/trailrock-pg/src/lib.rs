#![forbid(unsafe_code)]

//! Postgres side of the Trailrock audit kit.
//!
//! [`install`] puts the capture schema (`trailrock.*`) into a product database; [`capture_sql`]
//! hands the same text to a migration tool that wants to ship it as a migration file.
//! [`audited_table!`] declares a captured table, [`register`] (or its SQL) wires the table in, and
//! [`check`] (the `trailrock-pg check` command) compares the catalog with the registry.

mod check;
mod install;
mod register;

pub use check::{Finding, check};
pub use install::{
    CAPTURE_DDL, InstallError, InstallOutcome, SCHEMA_VERSION, capture_sql, install,
};
pub use register::{AuditedTable, Class, Policy, register};
