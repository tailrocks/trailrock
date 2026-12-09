//! The sink's logic, with no etl runtime in it: events and copy rows in, a [`Batch`] out.
//!
//! One task owns a [`Core`], so its stamp cache and its transaction dates have one owner.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Write as _,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use chrono::{DateTime, Utc};
use etl::{
    data::{OldTableRow, TableRow, UpdatedTableRow},
    event::{DeleteEvent, Event, InsertEvent, TruncateEvent, UpdateEvent},
    schema::ReplicatedTableSchema,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use trailrock_core::{
    ActorKind, Flag,
    policy::{ColumnPolicy, HashKeys, Row, TablePolicy},
};
use uuid::Uuid;

use super::{
    cache::Lru,
    convert::RowView,
    error::SinkError,
    store::{
        Batch, EventRecord, Lsn, RecordStore, RowChange, RowOperation, SourceId, SourcePosition,
        StampRecord, StoreError,
    },
};

/// An update that changes only these (after the column policy) writes no record (K17).
const HOUSE_COLUMNS: [&str; 3] = ["row_updated_date", "row_updated_by", "row_version"];
/// Microseconds between the Unix epoch and the Postgres epoch (2000-01-01).
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
/// How many parked rows one resolver pass reads.
const RESOLVE_LIMIT: usize = 1_000;
/// How many transaction dates the sink keeps (two workers have a handful open at once).
const MAX_OPEN_TRANSACTIONS: usize = 4_096;
/// The tenant of a record that has none.
const NO_TENANT: Uuid = Uuid::nil();

/// Where the sink learns how far the apply worker has committed (K11).
///
/// `confirmed` is the highest commit LSN such that every apply-worker event with a commit LSN at
/// or below it has been acknowledged, which means committed to the store. The sink reads it
/// before it looks a stamp up, so a stamp that is absent from the store when the position is
/// at or past the row is absent for good.
pub trait ApplyPosition: Send + Sync + 'static {
    fn confirmed(&self) -> impl Future<Output = Result<Option<Lsn>, StoreError>> + Send;
}

/// What the sink needs to know about the source database.
#[derive(Clone, Debug)]
pub struct SinkConfig {
    /// The product database name, `operation_record.source`.
    pub source: String,
    pub source_id: SourceId,
    /// The roles of the service (`<d>_app`, `<d>_system`). A stamp from another role is flagged
    /// `foreign_session` (K10).
    pub app_roles: Vec<String>,
    /// The roles whose stamp may carry a redaction request id (OD-234). The same id from another
    /// role changes nothing and flags the stamp `untrusted_context`.
    pub redaction_roles: Vec<String>,
    /// The size of the stamp cache. There is no time limit.
    pub cache_capacity: usize,
    tables: BTreeMap<(String, String), TablePolicy>,
    hash_keys: HashKeys,
}

impl SinkConfig {
    pub fn new(
        source: impl Into<String>,
        source_id: SourceId,
        app_roles: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            source: source.into(),
            source_id,
            app_roles: app_roles.into_iter().map(Into::into).collect(),
            redaction_roles: Vec::new(),
            cache_capacity: 10_000,
            tables: BTreeMap::new(),
            hash_keys: HashKeys::new(),
        }
    }

    /// Declares an audited table and its column policy.
    #[must_use]
    pub fn table(
        mut self,
        schema: impl Into<String>,
        table: impl Into<String>,
        policy: TablePolicy,
    ) -> Self {
        self.tables.insert((schema.into(), table.into()), policy);
        self
    }

    /// The roles that may stamp a legal redaction (the `redaction_roles` of the source).
    #[must_use]
    pub fn redaction_roles(mut self, roles: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.redaction_roles = roles.into_iter().map(Into::into).collect();
        self
    }

    #[must_use]
    pub fn hash_keys(mut self, keys: HashKeys) -> Self {
        self.hash_keys = keys;
        self
    }

    #[must_use]
    pub fn cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity;
        self
    }
}

/// Counters the owner of the sink reads.
#[derive(Debug, Default)]
pub struct SinkStats {
    /// Columns seen with no policy, omitted (`trailrock_unclassified_column_total`, K5).
    pub unclassified_columns: AtomicU64,
    /// Records that clashed with a different stored record (K16).
    pub conflicts: AtomicU64,
    /// Rows written as `stamp_missing`.
    pub stamp_missing: AtomicU64,
    /// Stamps flagged `foreign_session`: written by a role outside `app_roles` (K10).
    pub foreign_session: AtomicU64,
    /// Stamps flagged `untrusted_context`: a redaction request id from a role not allowed to
    /// stamp one (OD-234).
    pub untrusted_context: AtomicU64,
    /// Whether the last delivery of events failed with an error the sink cannot pass (a
    /// `Partial` update row, no before image, an undecodable row). Cleared by the next delivery
    /// that applies.
    pub halted: AtomicBool,
}

impl SinkStats {
    fn note_stamp(&self, stamp: &StampRecord) {
        for (flag, counter) in [
            (Flag::ForeignSession, &self.foreign_session),
            (Flag::UntrustedContext, &self.untrusted_context),
        ] {
            if stamp.flags.contains(&flag) {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// The counters in the Prometheus text format, for the owner's `/metrics` route.
    pub fn render_prometheus(&self) -> String {
        let count = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let metrics = [
            (
                "trailrock_pipeline_halted",
                "gauge",
                "1 while the sink is stopped on an error it cannot pass.",
                u64::from(self.halted.load(Ordering::Relaxed)),
            ),
            (
                "trailrock_stamp_missing_total",
                "counter",
                "Rows written as stamp_missing.",
                count(&self.stamp_missing),
            ),
            (
                "trailrock_foreign_session_total",
                "counter",
                "Stamps flagged foreign_session.",
                count(&self.foreign_session),
            ),
            (
                "trailrock_untrusted_context_total",
                "counter",
                "Stamps flagged untrusted_context.",
                count(&self.untrusted_context),
            ),
            (
                "trailrock_record_conflicts_total",
                "counter",
                "Records that clashed with a different stored record.",
                count(&self.conflicts),
            ),
            (
                "trailrock_unclassified_column_total",
                "counter",
                "Columns seen with no policy, omitted.",
                count(&self.unclassified_columns),
            ),
        ];
        let mut text = String::new();
        for (name, kind, help, value) in metrics {
            // Writing to a String cannot fail.
            let _ = write!(
                text,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n"
            );
        }
        text
    }
}

#[derive(Clone, Copy)]
enum Kind<'a> {
    Stamps,
    Outbox,
    Audited(&'a TablePolicy),
    /// Another table of the capture schema: not captured (K9).
    Ignored,
}

/// One row operation of the stream, before the policy.
struct Change<'a> {
    row_operation: RowOperation,
    commit_lsn: Lsn,
    tx_ordinal: u64,
    before: Option<&'a TableRow>,
    after: Option<&'a TableRow>,
}

#[derive(Default)]
struct Work {
    stamps: Vec<StampRecord>,
    events: Vec<(EventRecord, Lsn)>,
    rows: Vec<RowChange>,
    finished: Vec<Lsn>,
}

pub(crate) struct Core<S, P> {
    store: S,
    apply: P,
    cfg: Arc<SinkConfig>,
    stats: Arc<SinkStats>,
    cache: Lru<Lsn, Arc<StampRecord>>,
    tx_dates: BTreeMap<Lsn, DateTime<Utc>>,
    /// Parked rows at or below this LSN were all resolved by an earlier pass.
    resolved_through: Option<Lsn>,
}

fn lsn(value: etl::schema::PgLsn) -> Lsn {
    Lsn(u64::from(value))
}

fn table_name(schema: &ReplicatedTableSchema) -> String {
    let name = schema.name();
    format!("{}.{}", name.schema, name.name)
}

/// A UUIDv7 that depends only on the source, the LSN and the commit time, so a replay of an
/// unattributed stamp makes the same operation id (K1) and is a duplicate, not a conflict.
fn derived_operation_id(source_id: &SourceId, commit_lsn: Lsn, date: DateTime<Utc>) -> Uuid {
    let digest = Sha256::new()
        .chain_update(source_id.0.as_bytes())
        .chain_update([0])
        .chain_update(commit_lsn.0.to_be_bytes())
        .finalize();
    let millis = u64::try_from(date.timestamp_millis()).unwrap_or(0);
    let mut bytes = [0u8; 16];
    bytes[..6].copy_from_slice(&millis.to_be_bytes()[2..]);
    bytes[6..].copy_from_slice(&digest[..10]);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    Uuid::from_bytes(bytes)
}

fn joined(
    cfg: &SinkConfig,
    mut row: RowChange,
    stamp: &StampRecord,
) -> Result<RowChange, SinkError> {
    row.operation_id = Some(stamp.operation_id);
    row.db_role = Some(stamp.db_role.clone());
    row.client_addr = stamp.client_addr;
    row.flags.clone_from(&stamp.flags);
    if let Some(request) = &stamp.redaction_request_id {
        let marker = format!(
            "[erased: request {request}, {}]",
            stamp.occurred_date.format("%Y-%m-%d")
        );
        erase_keep_text(cfg, &mut row, &marker)?;
    }
    Ok(row)
}

/// Replaces every `keep` text field of both images by `marker`, so the row change of a legal
/// redaction does not copy the erased text into a new audit row (OD-234). A key column stays,
/// because it identifies the row, and so does any value that is not a string.
fn erase_keep_text(cfg: &SinkConfig, row: &mut RowChange, marker: &str) -> Result<(), SinkError> {
    let Some(policy) = cfg
        .tables
        .get(&(row.schema_name.clone(), row.table_name.clone()))
    else {
        return Ok(());
    };
    let table = format!("{}.{}", row.schema_name, row.table_name);
    let bad = |problem: serde_json::Error| SinkError::Column {
        table: table.clone(),
        column: String::new(),
        problem: problem.to_string(),
    };
    for text in [&mut row.before_text, &mut row.after_text] {
        let Some(json) = text.as_deref() else {
            continue;
        };
        let mut image: Row = serde_json::from_str(json).map_err(bad)?;
        for (column, value) in &mut image {
            if value.is_string()
                && !policy.key_columns.contains(column)
                && matches!(policy.columns.get(column), Some(ColumnPolicy::Keep))
            {
                *value = Value::String(marker.to_owned());
            }
        }
        *text = Some(serde_json::to_string(&image).map_err(bad)?);
    }
    Ok(())
}

fn stamp_missing(mut row: RowChange) -> RowChange {
    row.flags = vec![Flag::StampMissing];
    row
}

impl<S: RecordStore, P: ApplyPosition> Core<S, P> {
    pub(crate) fn new(store: S, apply: P, cfg: Arc<SinkConfig>, stats: Arc<SinkStats>) -> Self {
        Self {
            store,
            apply,
            cache: Lru::new(cfg.cache_capacity),
            cfg,
            stats,
            tx_dates: BTreeMap::new(),
            resolved_through: None,
        }
    }

    fn kind<'c>(
        cfg: &'c SinkConfig,
        schema: &ReplicatedTableSchema,
    ) -> Result<Kind<'c>, SinkError> {
        let name = schema.name();
        if name.schema == "trailrock" {
            return Ok(match name.name.as_str() {
                "tx_context" => Kind::Stamps,
                "event_outbox" => Kind::Outbox,
                _ => Kind::Ignored,
            });
        }
        cfg.tables
            .get(&(name.schema.clone(), name.name.clone()))
            .map(Kind::Audited)
            .ok_or_else(|| SinkError::UnknownTable {
                schema: name.schema.clone(),
                table: name.name.clone(),
            })
    }

    fn note_date(&mut self, commit_lsn: Lsn, micros: i64) -> Result<(), SinkError> {
        let date = micros
            .checked_add(PG_EPOCH_MICROS)
            .and_then(DateTime::from_timestamp_micros)
            .ok_or(SinkError::UnknownCommitDate(commit_lsn))?;
        self.tx_dates.insert(commit_lsn, date);
        while self.tx_dates.len() > MAX_OPEN_TRANSACTIONS {
            self.tx_dates.pop_first();
        }
        Ok(())
    }

    fn date_of(&self, commit_lsn: Lsn) -> Result<DateTime<Utc>, SinkError> {
        self.tx_dates
            .get(&commit_lsn)
            .copied()
            .ok_or(SinkError::UnknownCommitDate(commit_lsn))
    }

    async fn apply_position(&self) -> Result<Option<Lsn>, SinkError> {
        Ok(self.apply.confirmed().await?)
    }

    /// The stamp of a transaction: this batch, then the cache, then the store.
    async fn stamp_for(
        &mut self,
        local: &HashMap<Lsn, Arc<StampRecord>>,
        commit_lsn: Lsn,
    ) -> Result<Option<Arc<StampRecord>>, SinkError> {
        if let Some(stamp) = local.get(&commit_lsn) {
            return Ok(Some(Arc::clone(stamp)));
        }
        if let Some(stamp) = self.cache.get(&commit_lsn) {
            return Ok(Some(Arc::clone(stamp)));
        }
        let Some(stamp) = self
            .store
            .find_stamp(&self.cfg.source_id, commit_lsn)
            .await?
        else {
            return Ok(None);
        };
        let stamp = Arc::new(stamp);
        self.cache.insert(commit_lsn, Arc::clone(&stamp));
        Ok(Some(stamp))
    }

    // ---- streaming events -------------------------------------------------------------

    /// Handles one delivery of streaming events. Returns when the batch is committed. An error
    /// halts the pipeline (`halted`) until a delivery applies.
    pub(crate) async fn events(&mut self, events: Vec<Event>) -> Result<(), SinkError> {
        let result = self.apply_events(events).await;
        self.stats.halted.store(result.is_err(), Ordering::Relaxed);
        result
    }

    async fn apply_events(&mut self, events: Vec<Event>) -> Result<(), SinkError> {
        // The position first: a stamp absent from the store after this read is absent for good.
        let position = self.apply_position().await?;
        let cfg = Arc::clone(&self.cfg);

        let mut work = Work::default();
        for event in events {
            match event {
                Event::Begin(begin) => self.note_date(lsn(begin.commit_lsn), begin.timestamp)?,
                Event::Commit(commit) => {
                    let at = lsn(commit.commit_lsn);
                    if !self.tx_dates.contains_key(&at) {
                        self.note_date(at, commit.timestamp)?;
                    }
                    work.finished.push(at);
                }
                Event::Insert(event) => self.insert(&cfg, event, &mut work)?,
                Event::Update(event) => self.update(&cfg, event, &mut work)?,
                Event::Delete(event) => self.delete(&cfg, event, &mut work)?,
                Event::Truncate(event) => self.truncate(&cfg, event, &mut work)?,
                Event::Relation(_) => {}
            }
        }

        let local: HashMap<Lsn, Arc<StampRecord>> = work
            .stamps
            .iter()
            .map(|stamp| (stamp.commit_lsn, Arc::new(stamp.clone())))
            .collect();
        let mut batch = Batch {
            stamps: work.stamps,
            position: position.map(|confirmed_lsn| SourcePosition {
                source_id: cfg.source_id.clone(),
                confirmed_lsn,
            }),
            ..Batch::default()
        };

        for (mut event, at) in work.events {
            event.operation_id = self.stamp_for(&local, at).await?.map(|s| s.operation_id);
            batch.events.push(event);
        }
        for row in work.rows {
            self.place(&local, position, row, &mut batch).await?;
        }
        let exhausted = self.resolve(&local, position, &mut batch).await?;

        let summary = self.store.write_batch(batch).await?;
        self.stats
            .conflicts
            .fetch_add(summary.conflicts, Ordering::Relaxed);
        for stamp in local.into_values() {
            self.cache.insert(stamp.commit_lsn, stamp);
        }
        for at in work.finished {
            self.tx_dates.remove(&at);
        }
        if exhausted {
            self.resolved_through = self.resolved_through.max(position);
        }
        Ok(())
    }

    /// Joins a row to its stamp, flags it, or parks it.
    async fn place(
        &mut self,
        local: &HashMap<Lsn, Arc<StampRecord>>,
        position: Option<Lsn>,
        row: RowChange,
        batch: &mut Batch,
    ) -> Result<(), SinkError> {
        match self.stamp_for(local, row.commit_lsn).await? {
            Some(stamp) => {
                batch.resolved.push(row.key());
                batch.row_changes.push(joined(&self.cfg, row, &stamp)?);
            }
            None if position >= Some(row.commit_lsn) => {
                self.stats.stamp_missing.fetch_add(1, Ordering::Relaxed);
                batch.resolved.push(row.key());
                batch.row_changes.push(stamp_missing(row));
            }
            None => batch.parked.push(row),
        }
        Ok(())
    }

    /// Resolves parked rows: those whose stamp this batch carries, and those the apply position
    /// has passed. Returns whether every parked row up to the position was looked at.
    async fn resolve(
        &mut self,
        local: &HashMap<Lsn, Arc<StampRecord>>,
        position: Option<Lsn>,
        batch: &mut Batch,
    ) -> Result<bool, SinkError> {
        let source_id = self.cfg.source_id.clone();
        let stamped: Vec<Lsn> = local.keys().copied().collect();
        let mut parked = if stamped.is_empty() {
            Vec::new()
        } else {
            self.store.parked_at(&source_id, &stamped).await?
        };
        let mut exhausted = false;
        if let Some(through) = position
            && self.resolved_through.is_none_or(|done| through > done)
        {
            let more = self
                .store
                .parked_through(&source_id, through, RESOLVE_LIMIT)
                .await?;
            exhausted = more.len() < RESOLVE_LIMIT;
            parked.extend(more);
        }
        let mut seen = HashSet::new();
        for row in parked {
            if !seen.insert(row.key()) {
                continue;
            }
            // A parked row is not parked again: it either moves or stays where it is.
            let mut again = Batch::default();
            self.place(local, position, row, &mut again).await?;
            if again.parked.is_empty() {
                batch.row_changes.append(&mut again.row_changes);
                batch.resolved.append(&mut again.resolved);
            }
        }
        Ok(exhausted)
    }

    fn insert(
        &self,
        cfg: &SinkConfig,
        event: InsertEvent,
        work: &mut Work,
    ) -> Result<(), SinkError> {
        let at = lsn(event.commit_lsn);
        let schema = &event.replicated_table_schema;
        match Self::kind(cfg, schema)? {
            Kind::Stamps => {
                let view = RowView::new(schema, &event.table_row)?;
                let date = self.date_of(at)?;
                let stamp = parse_stamp(cfg, &view, at, date)?;
                self.stats.note_stamp(&stamp);
                work.stamps.push(stamp);
            }
            Kind::Outbox => {
                let view = RowView::new(schema, &event.table_row)?;
                work.events.push((parse_event(cfg, &view)?, at));
            }
            Kind::Audited(policy) => {
                let row = self.row_change(
                    cfg,
                    policy,
                    schema,
                    Change {
                        row_operation: RowOperation::Insert,
                        commit_lsn: at,
                        tx_ordinal: event.tx_ordinal,
                        before: None,
                        after: Some(&event.table_row),
                    },
                )?;
                work.rows.extend(row);
            }
            Kind::Ignored => {}
        }
        Ok(())
    }

    fn update(
        &self,
        cfg: &SinkConfig,
        event: UpdateEvent,
        work: &mut Work,
    ) -> Result<(), SinkError> {
        let schema = &event.replicated_table_schema;
        let Kind::Audited(policy) = Self::kind(cfg, schema)? else {
            return Ok(());
        };
        let UpdatedTableRow::Full(after) = &event.updated_table_row else {
            return Err(SinkError::PartialRow(table_name(schema)));
        };
        let Some(OldTableRow::Full(before)) = &event.old_table_row else {
            return Err(SinkError::NoBeforeImage(table_name(schema)));
        };
        let row = self.row_change(
            cfg,
            policy,
            schema,
            Change {
                row_operation: RowOperation::Update,
                commit_lsn: lsn(event.commit_lsn),
                tx_ordinal: event.tx_ordinal,
                before: Some(before),
                after: Some(after),
            },
        )?;
        work.rows.extend(row);
        Ok(())
    }

    fn delete(
        &self,
        cfg: &SinkConfig,
        event: DeleteEvent,
        work: &mut Work,
    ) -> Result<(), SinkError> {
        let schema = &event.replicated_table_schema;
        let Kind::Audited(policy) = Self::kind(cfg, schema)? else {
            return Ok(());
        };
        let Some(OldTableRow::Full(before)) = &event.old_table_row else {
            return Err(SinkError::NoBeforeImage(table_name(schema)));
        };
        let row = self.row_change(
            cfg,
            policy,
            schema,
            Change {
                row_operation: RowOperation::Delete,
                commit_lsn: lsn(event.commit_lsn),
                tx_ordinal: event.tx_ordinal,
                before: Some(before),
                after: None,
            },
        )?;
        work.rows.extend(row);
        Ok(())
    }

    /// A TRUNCATE carries no row, so the record has the key of no row and the reserved tenant.
    fn truncate(
        &self,
        cfg: &SinkConfig,
        event: TruncateEvent,
        work: &mut Work,
    ) -> Result<(), SinkError> {
        let at = lsn(event.commit_lsn);
        for schema in &event.truncated_tables {
            let Kind::Audited(policy) = Self::kind(cfg, schema)? else {
                continue;
            };
            let name = schema.name();
            work.rows.push(RowChange {
                tenant_id: NO_TENANT,
                operation_id: None,
                source_id: cfg.source_id.clone(),
                schema_name: name.schema.clone(),
                table_name: name.name.clone(),
                pk_key: String::new(),
                row_operation: RowOperation::Truncate,
                capture_class: policy.class,
                changed_columns: Vec::new(),
                before_text: None,
                after_text: None,
                flags: Vec::new(),
                db_role: None,
                client_addr: None,
                commit_lsn: at,
                tx_ordinal: event.tx_ordinal,
                commit_date: self.date_of(at)?,
            });
        }
        Ok(())
    }

    /// The row change of one audited row, or `None` when the column policy leaves nothing to
    /// store of an update (K17).
    fn row_change(
        &self,
        cfg: &SinkConfig,
        policy: &TablePolicy,
        schema: &ReplicatedTableSchema,
        change: Change<'_>,
    ) -> Result<Option<RowChange>, SinkError> {
        let Change {
            row_operation,
            commit_lsn,
            tx_ordinal,
            before,
            after,
        } = change;
        let before_view = before.map(|row| RowView::new(schema, row)).transpose()?;
        let after_view = after.map(|row| RowView::new(schema, row)).transpose()?;
        let before_row: Option<Row> = before_view.as_ref().map(RowView::json);
        let after_row: Option<Row> = after_view.as_ref().map(RowView::json);
        let record = policy.capture(&cfg.hash_keys, before_row.as_ref(), after_row.as_ref())?;
        self.stats
            .unclassified_columns
            .fetch_add(record.unclassified_columns.len() as u64, Ordering::Relaxed);
        if row_operation == RowOperation::Update
            && record
                .changed_columns
                .iter()
                .all(|column| HOUSE_COLUMNS.contains(&column.as_str()))
        {
            return Ok(None);
        }
        let tenant_id = after_view
            .as_ref()
            .or(before_view.as_ref())
            .ok_or_else(|| SinkError::NoBeforeImage(table_name(schema)))?
            .uuid("tenant_id")?;
        let name = schema.name();
        let text = |row: Option<Row>| -> Result<Option<String>, SinkError> {
            row.map(|row| serde_json::to_string(&row))
                .transpose()
                .map_err(|error| SinkError::Column {
                    table: table_name(schema),
                    column: String::new(),
                    problem: error.to_string(),
                })
        };
        Ok(Some(RowChange {
            tenant_id,
            operation_id: None,
            source_id: cfg.source_id.clone(),
            schema_name: name.schema.clone(),
            table_name: name.name.clone(),
            pk_key: text(Some(record.key))?.unwrap_or_default(),
            row_operation,
            capture_class: policy.class,
            changed_columns: record.changed_columns,
            before_text: text(record.before)?,
            after_text: text(record.after)?,
            flags: Vec::new(),
            db_role: None,
            client_addr: None,
            commit_lsn,
            tx_ordinal,
            commit_date: self.date_of(commit_lsn)?,
        }))
    }

    // ---- initial copy ------------------------------------------------------------------

    /// Handles one batch of copied rows. An empty batch only records the start of the copy.
    pub(crate) async fn table_rows(
        &mut self,
        schema: &ReplicatedTableSchema,
        rows: Vec<TableRow>,
    ) -> Result<(), SinkError> {
        let cfg = Arc::clone(&self.cfg);
        let kind = Self::kind(&cfg, schema)?;
        let name = schema.name();
        let copy = self
            .store
            .begin_table_copy(&cfg.source_id, &name.schema, &name.name, Utc::now())
            .await?;
        let mut batch = Batch::default();
        for row in &rows {
            match kind {
                // Copied stamps have no commit LSN, and the rows they stamped are not in the
                // stream: nothing joins them.
                Kind::Stamps | Kind::Ignored => {}
                Kind::Outbox => {
                    let view = RowView::new(schema, row)?;
                    batch.events.push(parse_event(&cfg, &view)?);
                }
                Kind::Audited(policy) => {
                    let view = RowView::new(schema, row)?;
                    let image = view.json();
                    let record = policy.capture(&cfg.hash_keys, None, Some(&image))?;
                    self.stats
                        .unclassified_columns
                        .fetch_add(record.unclassified_columns.len() as u64, Ordering::Relaxed);
                    let to_text = |value: &Row| {
                        serde_json::to_string(value).map_err(|error| SinkError::Column {
                            table: table_name(schema),
                            column: String::new(),
                            problem: error.to_string(),
                        })
                    };
                    batch.row_changes.push(RowChange {
                        tenant_id: view.uuid("tenant_id")?,
                        operation_id: None,
                        source_id: cfg.source_id.clone(),
                        schema_name: name.schema.clone(),
                        table_name: name.name.clone(),
                        pk_key: to_text(&record.key)?,
                        row_operation: RowOperation::Snapshot,
                        capture_class: policy.class,
                        changed_columns: record.changed_columns,
                        before_text: None,
                        after_text: record.after.as_ref().map(to_text).transpose()?,
                        flags: vec![Flag::Snapshot],
                        db_role: None,
                        client_addr: None,
                        commit_lsn: copy.snapshot_lsn.unwrap_or_default(),
                        tx_ordinal: 0,
                        commit_date: copy.copy_started_date,
                    });
                }
            }
        }
        if !batch.is_empty() {
            let summary = self.store.write_batch(batch).await?;
            self.stats
                .conflicts
                .fetch_add(summary.conflicts, Ordering::Relaxed);
        }
        Ok(())
    }
}

fn parse_stamp(
    cfg: &SinkConfig,
    view: &RowView<'_>,
    commit_lsn: Lsn,
    date: DateTime<Utc>,
) -> Result<StampRecord, SinkError> {
    let bad = |column: &str, problem: String| SinkError::Column {
        table: "trailrock.tx_context".into(),
        column: column.into(),
        problem,
    };
    let mut flags = view
        .text_list("flags")?
        .into_iter()
        .map(|flag| {
            serde_json::from_value::<Flag>(Value::String(flag.clone()))
                .map_err(|_| bad("flags", format!("unknown flag {flag}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let operation_id = match view.opt_uuid("operation_id")? {
        Some(operation) => operation,
        None => {
            // K1: no operation id. The sink gives the transaction one of its own.
            if !flags.contains(&Flag::Unattributed) {
                flags.push(Flag::Unattributed);
            }
            derived_operation_id(&cfg.source_id, commit_lsn, date)
        }
    };
    let db_role = view.text("db_role")?;
    if !cfg.app_roles.contains(&db_role) && !flags.contains(&Flag::ForeignSession) {
        flags.push(Flag::ForeignSession);
    }
    // OD-234: only a listed role may stamp a redaction, so an app role cannot hide its own text.
    let redaction_request_id = match view.opt_text("redaction_request_id")? {
        Some(request) if cfg.redaction_roles.contains(&db_role) => Some(request),
        Some(_) => {
            if !flags.contains(&Flag::UntrustedContext) {
                flags.push(Flag::UntrustedContext);
            }
            None
        }
        None => None,
    };
    let actor_kind = view.text("actor_kind")?;
    let actor_kind = serde_json::from_value::<ActorKind>(Value::String(actor_kind.clone()))
        .map_err(|_| bad("actor_kind", format!("unknown actor kind {actor_kind}")))?;
    Ok(StampRecord {
        source: cfg.source.clone(),
        source_id: cfg.source_id.clone(),
        commit_lsn,
        source_record_id: view.uuid("id")?,
        tenant_id: view.opt_uuid("tenant_id")?,
        operation_id,
        parent_operation_id: view.opt_uuid("parent_operation_id")?,
        operation_kind: view.opt_text("operation_kind")?,
        actor_kind,
        actor_user_id: view.opt_uuid("actor_user_id")?,
        actor_session_id: view.opt_uuid("actor_session_id")?,
        actor_label: view.opt_text("actor_label")?,
        service: view.text("service")?,
        flags,
        db_role,
        client_addr: view.opt_addr("client_addr")?,
        redaction_request_id,
        occurred_date: date,
    })
}

fn parse_event(cfg: &SinkConfig, view: &RowView<'_>) -> Result<EventRecord, SinkError> {
    Ok(EventRecord {
        source: cfg.source.clone(),
        id: view.uuid("id")?,
        tenant_id: view.uuid("tenant_id")?,
        operation_id: None,
        investigation_id: view.opt_uuid("investigation_id")?,
        action_type: view.text("action_type")?,
        target_type: view.text("target_type")?,
        target_id: view.text("target_id")?,
        target_descriptor: view.text("target_descriptor")?,
        actor_user_id: view.opt_uuid("actor_user_id")?,
        actor_name: view.text("actor_name")?,
        actor_organization: view.text("actor_organization")?,
        actor_jurisdiction: view.opt_text("actor_jurisdiction")?,
        actor_role_at_action: view.text("actor_role_at_action")?,
        session_id: view.opt_uuid("session_id")?,
        tenant_admin_override: view.boolean("tenant_admin_override")?,
        reason: view.opt_text("reason")?,
        severity: view.text("severity")?,
        payload_text: view.text("payload_text")?,
        flags: Vec::new(),
        occurred_date: view.date("occurred_date")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_operation_id_is_a_stable_uuid_v7() {
        let source = SourceId("db@1".into());
        let date = DateTime::from_timestamp_millis(1_700_000_000_123).unwrap();
        let first = derived_operation_id(&source, Lsn(42), date);
        assert_eq!(first, derived_operation_id(&source, Lsn(42), date));
        assert_ne!(first, derived_operation_id(&source, Lsn(43), date));
        assert_eq!(first.get_version_num(), 7);
        assert_eq!(
            first.get_timestamp().map(|t| t.to_unix().0),
            Some(1_700_000_000)
        );
    }
}
