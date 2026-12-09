use serde::Serialize;
use trailrock_core::{AuditEvent, BestEffort};
use trailrock_pg::{AuditedTransaction, EventFields};

#[derive(Serialize)]
struct Ping;

impl AuditEvent for Ping {
    const ACTION: &'static str = "widget.pinged";
    type Mode = BestEffort;
}

#[allow(dead_code)]
async fn emit(tx: &AuditedTransaction<'_>, fields: &EventFields<'_>) {
    tx.event(&Ping, fields).await.unwrap();
}

fn main() {}
