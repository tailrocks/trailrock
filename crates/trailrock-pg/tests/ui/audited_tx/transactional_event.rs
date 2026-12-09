use serde::Serialize;
use trailrock_core::{AuditEvent, Transactional};
use trailrock_pg::{AuditedTransaction, EventFields};

#[derive(Serialize)]
struct Created;

impl AuditEvent for Created {
    const ACTION: &'static str = "widget.created";
    type Mode = Transactional;
}

#[allow(dead_code)]
async fn emit(tx: &AuditedTransaction<'_>, fields: &EventFields<'_>) {
    tx.event(&Created, fields).await.unwrap();
}

fn main() {}
