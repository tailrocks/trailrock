//! The etl destination, fed synthetic etl events (plan 10, T4.4). The record store is in memory;
//! the position of the apply worker is moved by hand, so no clock decides anything.

#![cfg(feature = "sink")]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use etl::{
    data::{ArrayCell, Cell, OldTableRow, PartialTableRow, TableRow, Timestamp, UpdatedTableRow},
    destination::{Destination, DestinationWriteStatus, WriteEventsDurability},
    error::{ErrorKind, EtlResult},
    event::{BeginEvent, CommitEvent, DeleteEvent, Event, InsertEvent, TruncateEvent, UpdateEvent},
    schema::{ColumnSchema, PgLsn, ReplicatedTableSchema, TableId, TableName, TableSchema, Type},
    store::{MemoryStore as EtlMemoryStore, StateStore, WorkerType},
    test_utils::destination::{write_events, write_table_rows},
};
use trailrock_core::{
    Flag,
    policy::{Class, ColumnPolicy, TablePolicy},
};
use trailrock_pg::sink::{
    ApplyPosition, EtlCheckpoint, Lsn, ManualPosition, MemoryStore, RecordStore, RowOperation,
    Sink, SinkConfig, SourceId,
};
use uuid::Uuid;

/// The commit time of every test transaction, in microseconds since 2000-01-01.
const COMMIT_MICROS: i64 = 800_000_000_000_000;
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

fn commit_date() -> DateTime<Utc> {
    DateTime::from_timestamp_micros(COMMIT_MICROS + PG_EPOCH_MICROS).unwrap()
}

fn source_id() -> SourceId {
    SourceId("demo@1".into())
}

fn schema(oid: u32, schema: &str, table: &str, columns: &[&str]) -> ReplicatedTableSchema {
    let columns = columns
        .iter()
        .zip(1..)
        .map(|(name, ordinal)| ColumnSchema::new((*name).to_owned(), Type::TEXT, -1, ordinal, true))
        .collect();
    ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(oid),
        TableName::new(schema.to_owned(), table.to_owned()),
        columns,
    )))
}

struct Tables {
    stamps: ReplicatedTableSchema,
    widget: ReplicatedTableSchema,
    outbox: ReplicatedTableSchema,
}

fn tables() -> Tables {
    Tables {
        stamps: schema(
            1,
            "trailrock",
            "tx_context",
            &[
                "id",
                "tenant_id",
                "operation_id",
                "parent_operation_id",
                "operation_kind",
                "actor_kind",
                "actor_user_id",
                "actor_session_id",
                "actor_label",
                "service",
                "flags",
                "db_role",
                "client_addr",
                "redaction_request_id",
            ],
        ),
        widget: schema(
            2,
            "public",
            "widget",
            &["tenant_id", "id", "name", "note", "row_version"],
        ),
        outbox: schema(
            3,
            "trailrock",
            "event_outbox",
            &[
                "id",
                "tenant_id",
                "investigation_id",
                "action_type",
                "target_type",
                "target_id",
                "target_descriptor",
                "actor_user_id",
                "actor_name",
                "actor_organization",
                "actor_jurisdiction",
                "actor_role_at_action",
                "session_id",
                "tenant_admin_override",
                "reason",
                "severity",
                "payload_text",
                "occurred_date",
            ],
        ),
    }
}

fn widget_policy() -> TablePolicy {
    TablePolicy {
        class: Class::Evidence,
        key_columns: vec!["tenant_id".into(), "id".into()],
        columns: [
            ("tenant_id", ColumnPolicy::Keep),
            ("id", ColumnPolicy::Keep),
            ("name", ColumnPolicy::Keep),
            ("note", ColumnPolicy::Omit),
            ("row_version", ColumnPolicy::Keep),
        ]
        .into_iter()
        .map(|(column, policy)| (column.to_owned(), policy))
        .collect(),
    }
}

fn config() -> SinkConfig {
    SinkConfig::new("demo", source_id(), ["demo_app", "demo_system"]).table(
        "public",
        "widget",
        widget_policy(),
    )
}

struct Harness {
    sink: Sink,
    store: MemoryStore,
    position: ManualPosition,
    t: Tables,
}

impl Harness {
    fn new() -> Self {
        Self::with(config())
    }

    fn with(config: SinkConfig) -> Self {
        let store = MemoryStore::new();
        let position = ManualPosition::new();
        Self {
            sink: Sink::spawn(store.clone(), position.clone(), config),
            store,
            position,
            t: tables(),
        }
    }

    /// A second sink on the same store and position: the sink after a restart.
    async fn restart(&mut self) {
        self.sink.shutdown().await.unwrap();
        self.sink = Sink::spawn(self.store.clone(), self.position.clone(), config());
    }

    async fn deliver(&self, events: Vec<Event>) -> EtlResult<DestinationWriteStatus> {
        write_events(&self.sink, WriteEventsDurability::MayDefer, events).await
    }
}

fn lsn(value: u64) -> PgLsn {
    PgLsn::from(value)
}

fn begin(at: u64) -> Event {
    Event::Begin(BeginEvent {
        commit_lsn: lsn(at),
        tx_ordinal: 0,
        timestamp: COMMIT_MICROS,
        xid: 7,
    })
}

fn commit(at: u64) -> Event {
    Event::Commit(CommitEvent {
        commit_lsn: lsn(at),
        tx_ordinal: 99,
        flags: 0,
        end_lsn: lsn(at + 8),
        timestamp: COMMIT_MICROS,
    })
}

fn insert(table: &ReplicatedTableSchema, at: u64, ordinal: u64, cells: Vec<Cell>) -> Event {
    Event::Insert(InsertEvent {
        commit_lsn: lsn(at),
        tx_ordinal: ordinal,
        replicated_table_schema: table.clone(),
        table_row: TableRow::new(cells),
    })
}

fn text(value: &str) -> Cell {
    Cell::String(value.to_owned())
}

fn opt_uuid(value: Option<Uuid>) -> Cell {
    value.map_or(Cell::Null, Cell::Uuid)
}

#[derive(Clone)]
struct Stamp {
    id: Uuid,
    operation: Option<Uuid>,
    role: &'static str,
    addr: Option<&'static str>,
    redaction: Option<&'static str>,
}

impl Stamp {
    fn attributed() -> Self {
        Self {
            id: Uuid::now_v7(),
            operation: Some(Uuid::now_v7()),
            role: "demo_app",
            addr: Some("10.1.2.3/32"),
            redaction: None,
        }
    }

    fn unattributed() -> Self {
        Self {
            operation: None,
            ..Self::attributed()
        }
    }

    fn role(self, role: &'static str) -> Self {
        Self { role, ..self }
    }

    /// The transaction setting `ca.redaction_request_id` the stamp copied.
    fn redaction(self, request: &'static str) -> Self {
        Self {
            redaction: Some(request),
            ..self
        }
    }

    fn event(&self, t: &Tables, at: u64) -> Event {
        let (actor, flags) = match self.operation {
            Some(_) => ("job", ArrayCell::String(vec![])),
            None => (
                "system",
                ArrayCell::String(vec![Some("unattributed".into())]),
            ),
        };
        insert(
            &t.stamps,
            at,
            1,
            vec![
                Cell::Uuid(self.id),
                Cell::Uuid(TENANT),
                opt_uuid(self.operation),
                Cell::Null,
                text("job.run"),
                text(actor),
                Cell::Null,
                Cell::Null,
                Cell::Null,
                text("demo-service"),
                Cell::Array(flags),
                text(self.role),
                self.addr.map_or(Cell::Null, text),
                self.redaction.map_or(Cell::Null, text),
            ],
        )
    }
}

const TENANT: Uuid = Uuid::from_u128(0x1111);

fn widget_cells(id: u128, name: &str, note: &str, version: i32) -> Vec<Cell> {
    vec![
        Cell::Uuid(TENANT),
        Cell::Uuid(Uuid::from_u128(id)),
        text(name),
        text(note),
        Cell::I32(version),
    ]
}

fn widget_insert(t: &Tables, at: u64, ordinal: u64, id: u128) -> Event {
    insert(
        &t.widget,
        at,
        ordinal,
        widget_cells(id, "first", "secret", 1),
    )
}

fn widget_update(t: &Tables, at: u64, ordinal: u64, before: Vec<Cell>, after: Vec<Cell>) -> Event {
    Event::Update(UpdateEvent {
        commit_lsn: lsn(at),
        tx_ordinal: ordinal,
        replicated_table_schema: t.widget.clone(),
        updated_table_row: UpdatedTableRow::Full(TableRow::new(after)),
        old_table_row: Some(OldTableRow::Full(TableRow::new(before))),
    })
}

fn transaction(t: &Tables, at: u64, stamp: &Stamp, rows: Vec<Event>) -> Vec<Event> {
    let mut events = vec![begin(at), stamp.event(t, at)];
    events.extend(rows);
    events.push(commit(at));
    events
}

#[tokio::test]
async fn duplicate_delivery_is_idempotent() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let events = || transaction(&h.t, 100, &stamp, vec![widget_insert(&h.t, 100, 2, 1)]);

    h.deliver(events()).await.unwrap();
    let first = (h.store.stamps(), h.store.row_changes());
    h.deliver(events()).await.unwrap();

    assert_eq!(first.0.len(), 1);
    assert_eq!(first.1.len(), 1);
    assert_eq!((h.store.stamps(), h.store.row_changes()), first);
    assert_eq!(h.store.conflicts(), 0);
    assert!(h.store.parked().is_empty());
}

#[tokio::test]
async fn stamp_joins_every_row_of_its_transaction() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let before = widget_cells(1, "first", "secret", 1);
    let after = widget_cells(1, "second", "secret", 2);
    h.deliver(transaction(
        &h.t,
        100,
        &stamp,
        vec![
            widget_insert(&h.t, 100, 2, 1),
            widget_insert(&h.t, 100, 3, 2),
            widget_update(&h.t, 100, 4, before, after),
        ],
    ))
    .await
    .unwrap();

    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert_eq!(row.operation_id, stamp.operation);
        assert_eq!(row.commit_lsn, Lsn(100));
        assert_eq!(row.commit_date, commit_date());
        assert!(row.flags.is_empty());
    }
    let stored = &h.store.stamps()[0];
    assert_eq!(stored.operation_id, stamp.operation.unwrap());
    assert_eq!(stored.source_id, source_id());
    assert_eq!(stored.occurred_date, commit_date());
}

#[tokio::test]
async fn split_delivery_joins_by_commit_lsn() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    h.deliver(vec![begin(100), stamp.event(&h.t, 100)])
        .await
        .unwrap();
    assert!(h.store.row_changes().is_empty());

    h.deliver(vec![widget_insert(&h.t, 100, 2, 1), commit(100)])
        .await
        .unwrap();
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].operation_id, stamp.operation);
    assert_eq!(rows[0].commit_date, commit_date());
}

#[tokio::test]
async fn row_with_no_stamp_is_parked_and_not_flagged_while_apply_is_behind() {
    let h = Harness::new();
    h.position.set(Lsn(50));
    // The delivery of a sync worker is acknowledged although the stamp is missing: the apply
    // loop that delivers the stamp must never wait for it (R19).
    let status = h
        .deliver(vec![
            begin(100),
            widget_insert(&h.t, 100, 2, 1),
            commit(100),
        ])
        .await
        .unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);

    assert!(h.store.row_changes().is_empty());
    let parked = h.store.parked();
    assert_eq!(parked.len(), 1);
    assert!(parked[0].flags.is_empty());
    assert_eq!(
        h.sink
            .stats()
            .stamp_missing
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn sync_delivery_is_acknowledged_while_its_stamp_is_missing() {
    let h = Harness::new();
    // Apply worker position has not reached LSN 100 yet (behind / None).
    assert_eq!(h.position.confirmed().await.unwrap(), None);

    let status = tokio::time::timeout(
        Duration::from_secs(2),
        write_events(
            &h.sink,
            WriteEventsDurability::MayDefer,
            vec![begin(100), widget_insert(&h.t, 100, 2, 1), commit(100)],
        ),
    )
    .await
    .expect("sync delivery must not wait for missing stamp")
    .unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);

    assert!(h.store.row_changes().is_empty());
    let parked = h.store.parked();
    assert_eq!(parked.len(), 1);
    assert!(!parked[0].flags.contains(&Flag::StampMissing));
    assert!(parked[0].flags.is_empty());
    assert_eq!(
        h.sink
            .stats()
            .stamp_missing
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );

    // Later, the apply worker delivers the stamp and the parked row resolves cleanly.
    let stamp = Stamp::attributed();
    write_events(
        &h.sink,
        WriteEventsDurability::MayDefer,
        vec![begin(100), stamp.event(&h.t, 100), commit(100)],
    )
    .await
    .unwrap();
    assert!(h.store.parked().is_empty());
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].operation_id, stamp.operation);
    assert!(rows[0].flags.is_empty());
}

#[tokio::test]
async fn parked_row_gets_stamp_missing_only_after_apply_position_passes() {
    let h = Harness::new();
    h.position.set(Lsn(50));
    h.deliver(vec![
        begin(100),
        widget_insert(&h.t, 100, 2, 1),
        commit(100),
    ])
    .await
    .unwrap();

    h.position.set(Lsn(99));
    h.sink.resolve_parked().await.unwrap();
    assert_eq!(h.store.parked().len(), 1);
    assert!(h.store.row_changes().is_empty());

    h.position.set(Lsn(100));
    h.sink.resolve_parked().await.unwrap();
    assert!(h.store.parked().is_empty());
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].flags, [Flag::StampMissing]);
    assert_eq!(rows[0].operation_id, None);
    assert_eq!(h.store.position(&source_id()), Some(Lsn(100)));
}

#[tokio::test]
async fn row_behind_the_apply_position_is_flagged_at_once() {
    let h = Harness::new();
    h.position.set(Lsn(500));
    h.deliver(vec![
        begin(100),
        widget_insert(&h.t, 100, 2, 1),
        commit(100),
    ])
    .await
    .unwrap();
    assert!(h.store.parked().is_empty());
    assert_eq!(h.store.row_changes()[0].flags, [Flag::StampMissing]);
}

#[tokio::test]
async fn parked_row_moves_when_its_stamp_arrives() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    h.position.set(Lsn(50));
    h.deliver(vec![
        begin(100),
        widget_insert(&h.t, 100, 2, 1),
        commit(100),
    ])
    .await
    .unwrap();
    assert_eq!(h.store.parked().len(), 1);

    h.deliver(vec![begin(100), stamp.event(&h.t, 100), commit(100)])
        .await
        .unwrap();
    assert!(h.store.parked().is_empty());
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].operation_id, stamp.operation);
    assert!(rows[0].flags.is_empty());
}

#[tokio::test]
async fn parked_row_survives_restart() {
    let mut h = Harness::new();
    let stamp = Stamp::attributed();
    h.position.set(Lsn(50));
    h.deliver(vec![
        begin(100),
        widget_insert(&h.t, 100, 2, 1),
        commit(100),
    ])
    .await
    .unwrap();
    h.restart().await;
    assert_eq!(h.store.parked().len(), 1);

    h.deliver(vec![begin(100), stamp.event(&h.t, 100), commit(100)])
        .await
        .unwrap();
    assert!(h.store.parked().is_empty());
    assert_eq!(h.store.row_changes()[0].operation_id, stamp.operation);
}

#[tokio::test]
async fn sink_restart_empties_cache_and_rows_still_join() {
    let mut h = Harness::new();
    let stamp = Stamp::attributed();
    h.deliver(vec![begin(100), stamp.event(&h.t, 100), commit(100)])
        .await
        .unwrap();
    h.restart().await;

    h.deliver(vec![
        begin(100),
        widget_insert(&h.t, 100, 2, 1),
        commit(100),
    ])
    .await
    .unwrap();
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].operation_id, stamp.operation);
    assert!(h.store.parked().is_empty());
}

#[tokio::test]
async fn restart_resumes_from_position() {
    let mut h = Harness::new();
    let first_stamp = Stamp::attributed();
    let first_tx = transaction(
        &h.t,
        100,
        &first_stamp,
        vec![widget_insert(&h.t, 100, 2, 1)],
    );

    h.position.set(Lsn(100));
    h.deliver(first_tx.clone()).await.unwrap();
    assert_eq!(h.store.position(&source_id()), Some(Lsn(100)));
    assert_eq!(h.store.stamps().len(), 1);
    assert_eq!(h.store.row_changes().len(), 1);

    h.restart().await;
    assert_eq!(h.store.position(&source_id()), Some(Lsn(100)));

    // Replaying the already-committed LSN 100 after restart adds no duplicates or conflicts.
    h.deliver(first_tx).await.unwrap();
    assert_eq!(h.store.position(&source_id()), Some(Lsn(100)));
    assert_eq!(h.store.stamps().len(), 1);
    assert_eq!(h.store.row_changes().len(), 1);
    assert_eq!(h.store.conflicts(), 0);

    let second_stamp = Stamp::attributed();
    h.position.set(Lsn(200));
    h.deliver(transaction(
        &h.t,
        200,
        &second_stamp,
        vec![widget_insert(&h.t, 200, 2, 2)],
    ))
    .await
    .unwrap();
    assert_eq!(h.store.position(&source_id()), Some(Lsn(200)));
    assert_eq!(h.store.stamps().len(), 2);
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].commit_lsn, Lsn(200));
    assert_eq!(rows[1].operation_id, second_stamp.operation);
    assert_eq!(h.store.conflicts(), 0);
}

#[tokio::test]
async fn catch_up_row_joins_its_stamp_after_a_long_copy() {
    // A cache of one entry stands for a copy that outlasted the cache.
    let h = Harness::with(config().cache_capacity(1));
    let first = Stamp::attributed();
    let second = Stamp::attributed();
    h.deliver(vec![begin(100), first.event(&h.t, 100), commit(100)])
        .await
        .unwrap();
    h.deliver(vec![begin(200), second.event(&h.t, 200), commit(200)])
        .await
        .unwrap();

    h.deliver(vec![
        begin(100),
        widget_insert(&h.t, 100, 2, 1),
        commit(100),
    ])
    .await
    .unwrap();
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].operation_id, first.operation);
}

#[tokio::test]
async fn unattributed_gets_its_own_operation() {
    let h = Harness::new();
    let stamp = Stamp::unattributed();
    let events = || transaction(&h.t, 100, &stamp, vec![widget_insert(&h.t, 100, 2, 1)]);
    h.deliver(events()).await.unwrap();

    let stored = &h.store.stamps()[0];
    assert!(stored.flags.contains(&Flag::Unattributed));
    assert_eq!(stored.operation_id.get_version_num(), 7);
    let rows = h.store.row_changes();
    assert_eq!(rows[0].operation_id, Some(stored.operation_id));
    assert!(rows[0].flags.contains(&Flag::Unattributed));

    // A replay makes the same operation id, so it is a duplicate and not a conflict (K16).
    h.deliver(events()).await.unwrap();
    assert_eq!(h.store.conflicts(), 0);
    assert_eq!(h.store.stamps().len(), 1);
}

#[tokio::test]
async fn foreign_session_is_flagged() {
    let h = Harness::new();
    let own = Stamp::attributed();
    let foreign = Stamp::attributed().role("postgres");
    h.deliver(transaction(
        &h.t,
        100,
        &own,
        vec![widget_insert(&h.t, 100, 2, 1)],
    ))
    .await
    .unwrap();
    h.deliver(transaction(
        &h.t,
        200,
        &foreign,
        vec![widget_insert(&h.t, 200, 2, 2)],
    ))
    .await
    .unwrap();

    let stamps = h.store.stamps();
    assert!(!stamps[0].flags.contains(&Flag::ForeignSession));
    assert!(stamps[1].flags.contains(&Flag::ForeignSession));
    let rows = h.store.row_changes();
    assert!(!rows[0].flags.contains(&Flag::ForeignSession));
    assert!(rows[1].flags.contains(&Flag::ForeignSession));
}

#[tokio::test]
async fn db_role_and_client_addr_are_carried() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    h.deliver(transaction(
        &h.t,
        100,
        &stamp,
        vec![widget_insert(&h.t, 100, 2, 1)],
    ))
    .await
    .unwrap();

    let addr = Some("10.1.2.3".parse().unwrap());
    let stored = &h.store.stamps()[0];
    assert_eq!(stored.db_role, "demo_app");
    assert_eq!(stored.client_addr, addr);
    let row = &h.store.row_changes()[0];
    assert_eq!(row.db_role.as_deref(), Some("demo_app"));
    assert_eq!(row.client_addr, addr);
}

/// An update whose after image leaves a column out (unchanged TOAST).
fn partial_update(t: &Tables) -> Event {
    Event::Update(UpdateEvent {
        commit_lsn: lsn(100),
        tx_ordinal: 2,
        replicated_table_schema: t.widget.clone(),
        updated_table_row: UpdatedTableRow::Partial(PartialTableRow::new(
            5,
            TableRow::new(widget_cells(1, "second", "secret", 2)[..4].to_vec()),
            vec![4],
        )),
        old_table_row: Some(OldTableRow::Full(TableRow::new(widget_cells(
            1, "first", "secret", 1,
        )))),
    })
}

/// Whether the rendered Prometheus text has this sample line.
fn has_sample(sink: &Sink, line: &str) -> bool {
    sink.stats().render_prometheus().lines().any(|l| l == line)
}

#[tokio::test]
async fn partial_update_row_fails_the_pipeline() {
    assert_eq!(
        Sink::update_row_requirement(),
        etl::destination::UpdateRowRequirement::RequiresFullRows
    );
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let error = h
        .deliver(transaction(&h.t, 100, &stamp, vec![partial_update(&h.t)]))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationError);
    assert!(h.store.stamps().is_empty());
    assert!(h.store.row_changes().is_empty());
}

#[tokio::test]
async fn halted_gauge_follows_the_pipeline() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    assert!(has_sample(&h.sink, "trailrock_pipeline_halted 0"));

    h.deliver(transaction(&h.t, 100, &stamp, vec![partial_update(&h.t)]))
        .await
        .unwrap_err();
    assert!(has_sample(&h.sink, "trailrock_pipeline_halted 1"));

    h.deliver(transaction(
        &h.t,
        200,
        &stamp,
        vec![widget_insert(&h.t, 200, 2, 1)],
    ))
    .await
    .unwrap();
    assert!(has_sample(&h.sink, "trailrock_pipeline_halted 0"));
}

#[tokio::test]
async fn stamp_missing_and_foreign_session_are_counted() {
    let h = Harness::new();
    let text = h.sink.stats().render_prometheus();
    assert!(text.contains("# HELP trailrock_stamp_missing_total "));
    assert!(text.contains("# TYPE trailrock_stamp_missing_total counter\n"));
    assert!(text.contains("# TYPE trailrock_pipeline_halted gauge\n"));
    assert!(has_sample(&h.sink, "trailrock_stamp_missing_total 0"));
    assert!(has_sample(&h.sink, "trailrock_foreign_session_total 0"));

    h.position.set(Lsn(500));
    h.deliver(vec![
        begin(100),
        widget_insert(&h.t, 100, 2, 1),
        commit(100),
    ])
    .await
    .unwrap();
    assert!(has_sample(&h.sink, "trailrock_stamp_missing_total 1"));

    let foreign = Stamp::attributed().role("postgres");
    h.deliver(transaction(
        &h.t,
        600,
        &foreign,
        vec![widget_insert(&h.t, 600, 2, 2)],
    ))
    .await
    .unwrap();
    assert!(has_sample(&h.sink, "trailrock_foreign_session_total 1"));
    assert!(has_sample(&h.sink, "trailrock_stamp_missing_total 1"));
    assert!(has_sample(&h.sink, "trailrock_pipeline_halted 0"));
}

#[tokio::test]
async fn failed_delivery_does_not_count_its_stamp_flags() {
    let h = Harness::new();
    let foreign = Stamp::attributed().role("postgres");
    h.deliver(transaction(&h.t, 100, &foreign, vec![partial_update(&h.t)]))
        .await
        .unwrap_err();
    assert!(has_sample(&h.sink, "trailrock_foreign_session_total 0"));

    h.deliver(transaction(
        &h.t,
        100,
        &foreign,
        vec![widget_insert(&h.t, 100, 2, 1)],
    ))
    .await
    .unwrap();
    assert!(has_sample(&h.sink, "trailrock_foreign_session_total 1"));
}

#[tokio::test]
async fn delete_without_a_full_before_image_fails_the_pipeline() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let delete = Event::Delete(DeleteEvent {
        commit_lsn: lsn(100),
        tx_ordinal: 2,
        replicated_table_schema: h.t.widget.clone(),
        old_table_row: Some(OldTableRow::Key(TableRow::new(widget_cells(1, "", "", 0)))),
    });
    assert!(
        h.deliver(transaction(&h.t, 100, &stamp, vec![delete]))
            .await
            .is_err()
    );
}

fn nulls(table: &ReplicatedTableSchema) -> Vec<Cell> {
    vec![Cell::Null; table.column_schemas().len()]
}

fn delete_full(table: &ReplicatedTableSchema, at: u64, ordinal: u64, cells: Vec<Cell>) -> Event {
    Event::Delete(DeleteEvent {
        commit_lsn: lsn(at),
        tx_ordinal: ordinal,
        replicated_table_schema: table.clone(),
        old_table_row: Some(OldTableRow::Full(TableRow::new(cells))),
    })
}

/// Delete and truncate of `trailrock.*` leave no record (retention, K9). The same events on an
/// audited table do.
#[tokio::test]
async fn trailrock_delete_and_truncate_leave_no_record() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let other = schema(4, "trailrock", "schema_version", &["version"]);
    h.deliver(transaction(
        &h.t,
        100,
        &stamp,
        vec![
            delete_full(&h.t.stamps, 100, 2, nulls(&h.t.stamps)),
            delete_full(&h.t.outbox, 100, 3, nulls(&h.t.outbox)),
            delete_full(&other, 100, 4, nulls(&other)),
            delete_full(&h.t.widget, 100, 5, widget_cells(1, "first", "secret", 1)),
            Event::Truncate(TruncateEvent {
                commit_lsn: lsn(100),
                tx_ordinal: 6,
                options: 0,
                truncated_tables: vec![
                    h.t.stamps.clone(),
                    h.t.outbox.clone(),
                    other,
                    h.t.widget.clone(),
                ],
            }),
        ],
    ))
    .await
    .unwrap();

    assert!(h.store.events().is_empty());
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .all(|row| row.schema_name == "public" && row.table_name == "widget")
    );
    assert!(
        rows.iter()
            .any(|row| row.row_operation == RowOperation::Delete)
    );
    assert!(
        rows.iter()
            .any(|row| row.row_operation == RowOperation::Truncate)
    );
}

/// A column absent from the policy is omitted from the stored image and counted (K5). A column
/// the policy names, including an omit, is not.
#[tokio::test]
async fn a_column_with_no_policy_is_omitted_and_counted() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    assert!(has_sample(&h.sink, "trailrock_unclassified_column_total 0"));

    h.deliver(transaction(
        &h.t,
        100,
        &stamp,
        vec![widget_insert(&h.t, 100, 2, 1)],
    ))
    .await
    .unwrap();
    assert!(has_sample(&h.sink, "trailrock_unclassified_column_total 0"));

    let wider = schema(
        2,
        "public",
        "widget",
        &["tenant_id", "id", "name", "note", "row_version", "surprise"],
    );
    let mut cells = widget_cells(2, "first", "secret", 1);
    cells.push(text("sur-secret"));
    h.deliver(transaction(
        &h.t,
        200,
        &Stamp::attributed(),
        vec![insert(&wider, 200, 2, cells)],
    ))
    .await
    .unwrap();

    assert!(has_sample(&h.sink, "trailrock_unclassified_column_total 1"));
    let stored: String = h
        .store
        .row_changes()
        .iter()
        .filter_map(|row| row.after_text.clone())
        .collect();
    assert!(!stored.contains("sur-secret"));
    assert!(!stored.contains("surprise"));
    assert!(!stored.contains("secret"));
}

#[tokio::test]
async fn table_with_no_policy_fails_the_pipeline() {
    let h = Harness::new();
    let other = schema(9, "public", "gadget", &["tenant_id"]);
    let error = h
        .deliver(vec![
            begin(100),
            insert(&other, 100, 2, vec![Cell::Uuid(TENANT)]),
            commit(100),
        ])
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationError);
}

#[tokio::test]
async fn column_policy_is_applied_before_storing() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    h.deliver(transaction(
        &h.t,
        100,
        &stamp,
        vec![widget_insert(&h.t, 100, 2, 1)],
    ))
    .await
    .unwrap();

    let row = &h.store.row_changes()[0];
    let after = row.after_text.as_deref().unwrap();
    assert!(after.contains("first"));
    assert!(!after.contains("secret"));
    assert!(!after.contains("note"));
    assert!(!row.changed_columns.contains(&"note".to_owned()));
    assert_eq!(row.row_operation, RowOperation::Insert);
    assert_eq!(row.capture_class, Class::Evidence);
    assert!(row.pk_key.contains(&Uuid::from_u128(1).to_string()));
}

#[tokio::test]
async fn update_that_changes_nothing_stored_writes_no_record() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    // Only the omitted column and the house column change (K17).
    let update = widget_update(
        &h.t,
        100,
        2,
        widget_cells(1, "first", "secret", 1),
        widget_cells(1, "first", "other", 2),
    );
    h.deliver(transaction(&h.t, 100, &stamp, vec![update]))
        .await
        .unwrap();
    assert!(h.store.row_changes().is_empty());
    assert!(h.store.parked().is_empty());
    assert_eq!(h.store.stamps().len(), 1);
}

#[tokio::test]
async fn unchanged_toast_after_image_is_complete() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    // The name changes; the key columns and the version are not "unchanged and left out": the
    // full row image of the after side carries every stored column.
    let update = widget_update(
        &h.t,
        100,
        2,
        widget_cells(1, "first", "secret", 1),
        widget_cells(1, "second", "secret", 2),
    );
    h.deliver(transaction(&h.t, 100, &stamp, vec![update]))
        .await
        .unwrap();
    let row = &h.store.row_changes()[0];
    assert_eq!(row.changed_columns, ["name", "row_version"]);
    let after = row.after_text.as_deref().unwrap();
    for column in ["tenant_id", "id", "name", "row_version"] {
        assert!(after.contains(column), "{column} is missing from {after}");
    }
    let before = row.before_text.as_deref().unwrap();
    assert!(before.contains("first") && !before.contains("note"));
}

#[tokio::test]
async fn outbox_event_carries_its_operation() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let event_id = Uuid::now_v7();
    let outbox = insert(
        &h.t.outbox,
        100,
        3,
        vec![
            Cell::Uuid(event_id),
            Cell::Uuid(TENANT),
            Cell::Null,
            text("demo.thing_done"),
            text("thing"),
            text("t1"),
            text("Thing one"),
            Cell::Null,
            text("Alice"),
            text("Org"),
            Cell::Null,
            text("admin"),
            Cell::Null,
            Cell::Bool(false),
            Cell::Null,
            text("info"),
            text("{}"),
            Cell::TimestampTz(Timestamp::Value(commit_date())),
        ],
    );
    h.deliver(transaction(&h.t, 100, &stamp, vec![outbox]))
        .await
        .unwrap();
    let events = h.store.events();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].id, event_id);
    assert_eq!(events[0].operation_id, stamp.operation);
    assert_eq!(events[0].action_type, "demo.thing_done");
}

#[tokio::test]
async fn copy_rows_are_snapshot_and_catch_up_rows_are_not() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    write_table_rows(
        &h.sink,
        &h.t.widget,
        vec![TableRow::new(widget_cells(1, "copied", "secret", 1))],
    )
    .await
    .unwrap();
    // The same row changes after the copy, as a sync worker replays it.
    h.deliver(transaction(
        &h.t,
        100,
        &stamp,
        vec![widget_update(
            &h.t,
            100,
            2,
            widget_cells(1, "copied", "secret", 1),
            widget_cells(1, "changed", "secret", 2),
        )],
    ))
    .await
    .unwrap();

    let rows = h.store.row_changes();
    let snapshot = rows
        .iter()
        .find(|r| r.row_operation == RowOperation::Snapshot)
        .unwrap();
    assert_eq!(snapshot.flags, [Flag::Snapshot]);
    assert_eq!(snapshot.operation_id, None);
    assert_eq!(snapshot.before_text, None);
    let change = rows
        .iter()
        .find(|r| r.row_operation == RowOperation::Update)
        .unwrap();
    assert!(!change.flags.contains(&Flag::Snapshot));
    assert_eq!(change.operation_id, stamp.operation);
}

#[tokio::test]
async fn copy_restart_does_not_duplicate_rows() {
    let mut h = Harness::new();
    let rows = || vec![TableRow::new(widget_cells(1, "copied", "secret", 1))];
    write_table_rows(&h.sink, &h.t.widget, rows())
        .await
        .unwrap();
    let first = h.store.row_changes();
    assert_eq!(first.len(), 1);

    // etl abandons the copy, restarts and copies again, later.
    tokio::time::sleep(Duration::from_millis(5)).await;
    h.restart().await;
    write_table_rows(&h.sink, &h.t.widget, rows())
        .await
        .unwrap();
    assert_eq!(h.store.row_changes(), first);
    assert_eq!(h.store.conflicts(), 0);
}

#[tokio::test]
async fn copy_restart_keeps_commit_date() {
    let mut h = Harness::new();
    write_table_rows(
        &h.sink,
        &h.t.widget,
        vec![TableRow::new(widget_cells(1, "copied", "secret", 1))],
    )
    .await
    .unwrap();
    let first = h.store.row_changes();
    assert_eq!(first.len(), 1);

    // etl abandons the copy, restarts and copies again, later.
    tokio::time::sleep(Duration::from_millis(5)).await;
    h.restart().await;
    write_table_rows(
        &h.sink,
        &h.t.widget,
        vec![TableRow::new(widget_cells(2, "copied-later", "secret", 1))],
    )
    .await
    .unwrap();
    let rows = h.store.row_changes();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].commit_date, first[0].commit_date);
    assert_eq!(rows[1].commit_date, first[0].commit_date);
    let copy = h
        .store
        .begin_table_copy(&source_id(), "public", "widget", Utc::now())
        .await
        .unwrap();
    assert_eq!(first[0].commit_date, copy.copy_started_date);
}

#[tokio::test]
async fn ack_follows_commit() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let events = transaction(&h.t, 100, &stamp, vec![widget_insert(&h.t, 100, 2, 1)]);
    h.store.hold_writes();

    let sink = h.sink.clone();
    let delivery =
        tokio::spawn(
            async move { write_events(&sink, WriteEventsDurability::MayDefer, events).await },
        );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!delivery.is_finished(), "acknowledged before the commit");
    assert_eq!(h.store.writes(), 0);

    h.store.release_writes();
    let status = delivery.await.unwrap().unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);
    assert_eq!(h.store.row_changes().len(), 1);
}

#[tokio::test]
async fn shutdown_drains_queued_deliveries() {
    let h = Harness::new();
    let stamp = Stamp::attributed();
    let events = transaction(&h.t, 100, &stamp, vec![widget_insert(&h.t, 100, 2, 1)]);
    h.store.hold_writes();

    let sink = h.sink.clone();
    let delivery =
        tokio::spawn(
            async move { write_events(&sink, WriteEventsDurability::MayDefer, events).await },
        );
    tokio::time::sleep(Duration::from_millis(50)).await;
    let sink = h.sink.clone();
    let shutdown = tokio::spawn(async move { sink.shutdown().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !shutdown.is_finished(),
        "shut down with a delivery in flight"
    );

    h.store.release_writes();
    delivery.await.unwrap().unwrap();
    shutdown.await.unwrap().unwrap();
    assert_eq!(h.store.row_changes().len(), 1);
    assert!(
        h.deliver(vec![]).await.is_err(),
        "a shut down sink takes no delivery"
    );
}

#[tokio::test]
async fn etl_checkpoint_is_the_apply_position_minus_one() {
    let store = EtlMemoryStore::new();
    let position = EtlCheckpoint(store.clone());
    assert_eq!(position.confirmed().await.unwrap(), None);
    // A sync worker's checkpoint does not move the position.
    store
        .upsert_replication_checkpoint(
            WorkerType::TableSync {
                table_id: TableId::new(2),
            },
            lsn(900),
        )
        .await
        .unwrap();
    assert_eq!(position.confirmed().await.unwrap(), None);
    store
        .upsert_replication_checkpoint(WorkerType::Apply, lsn(100))
        .await
        .unwrap();
    assert_eq!(position.confirmed().await.unwrap(), Some(Lsn(99)));
}

/// The redaction stamp (plan 10, T4.9, OD-234): the row change of a case redaction holds a marker
/// in place of the `keep` text, but only when a role of `redaction_roles` stamped the request.
mod redaction {
    use super::*;

    const REQUEST: &str = "req-1";

    fn redacting() -> Harness {
        Harness::with(config().redaction_roles(["demo_redactor"]))
    }

    /// One update of a widget name by the given stamp; returns the stored stamp and row change.
    async fn rename(
        h: &Harness,
        stamp: &Stamp,
    ) -> (
        trailrock_pg::sink::StampRecord,
        trailrock_pg::sink::RowChange,
    ) {
        let before = widget_cells(1, "old secret", "n", 1);
        let after = widget_cells(1, "new text", "n", 2);
        h.deliver(transaction(
            &h.t,
            100,
            stamp,
            vec![widget_update(&h.t, 100, 2, before, after)],
        ))
        .await
        .unwrap();
        let mut stamps = h.store.stamps();
        let mut rows = h.store.row_changes();
        assert_eq!((stamps.len(), rows.len()), (1, 1));
        (stamps.remove(0), rows.remove(0))
    }

    fn image(text: &Option<String>) -> serde_json::Map<String, serde_json::Value> {
        serde_json::from_str(text.as_deref().expect("an image")).expect("the image is valid JSON")
    }

    #[tokio::test]
    async fn redaction_row_change_holds_no_text() {
        let h = redacting();
        let stamp = Stamp::attributed().role("demo_redactor").redaction(REQUEST);
        let (stamp, row) = rename(&h, &stamp).await;

        let marker = format!(
            "[erased: request {REQUEST}, {}]",
            commit_date().format("%Y-%m-%d")
        );
        for text in [&row.before_text, &row.after_text] {
            let image = image(text);
            assert_eq!(image["name"], marker);
            // Keys and values that are not text are not touched.
            assert_eq!(image["id"], Uuid::from_u128(1).to_string());
            assert!(image["row_version"].is_i64());
            let raw = text.as_deref().unwrap();
            assert!(!raw.contains("old secret") && !raw.contains("new text"));
        }
        assert_eq!(stamp.redaction_request_id.as_deref(), Some(REQUEST));
        assert!(!row.flags.contains(&Flag::UntrustedContext));
    }

    #[tokio::test]
    async fn app_role_cannot_hide_text() {
        let h = redacting();
        let stamp = Stamp::attributed().redaction(REQUEST);
        let (stamp, row) = rename(&h, &stamp).await;

        assert_eq!(image(&row.before_text)["name"], "old secret");
        assert_eq!(image(&row.after_text)["name"], "new text");
        assert_eq!(stamp.redaction_request_id, None);
        assert!(stamp.flags.contains(&Flag::UntrustedContext));
        assert!(row.flags.contains(&Flag::UntrustedContext));
    }

    #[tokio::test]
    async fn stamp_without_the_setting_is_unchanged() {
        let h = redacting();
        let stamp = Stamp::attributed().role("demo_redactor");
        let (stamp, row) = rename(&h, &stamp).await;

        assert_eq!(image(&row.before_text)["name"], "old secret");
        assert_eq!(image(&row.after_text)["name"], "new text");
        assert_eq!(stamp.redaction_request_id, None);
        assert!(!stamp.flags.contains(&Flag::UntrustedContext));
    }
}
