#![forbid(unsafe_code)]

//! Postgres side of the Trailrock audit kit.
//!
//! [`install`] puts the capture schema (`trailrock.*`) into a product database; [`capture_sql`]
//! hands the same text to a migration tool that wants to ship it as a migration file.

mod install;

pub use install::{
    CAPTURE_DDL, InstallError, InstallOutcome, SCHEMA_VERSION, capture_sql, install,
};
