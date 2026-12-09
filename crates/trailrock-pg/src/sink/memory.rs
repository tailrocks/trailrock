//! An in-memory [`RecordStore`], with the key rules of the store DDL (section 6.1). It is the
//! store of the sink's tests and of any test of a service that embeds the sink.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use chrono::{DateTime, Utc};
use tokio::sync::watch;
use uuid::Uuid;

use super::{
    engine::ApplyPosition,
    store::{
        Batch, EventRecord, Lsn, RecordStore, RowChange, RowKey, RowOperation, SourceId,
        StampRecord, StoreError, TableCopy, WriteSummary,
    },
};

/// The unique key of a stored row change: `row_change_source_key` or `row_change_snapshot_key`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum RowId {
    Stream(RowKey),
    Snapshot(SourceId, String, String, String, Lsn, DateTime<Utc>),
}

impl RowId {
    fn of(row: &RowChange) -> Self {
        if row.row_operation == RowOperation::Snapshot {
            Self::Snapshot(
                row.source_id.clone(),
                row.schema_name.clone(),
                row.table_name.clone(),
                row.pk_key.clone(),
                row.commit_lsn,
                row.commit_date,
            )
        } else {
            Self::Stream(row.key())
        }
    }
}

#[derive(Default)]
struct State {
    stamps: BTreeMap<(SourceId, Lsn), StampRecord>,
    stamp_sources: BTreeMap<(String, Uuid), (SourceId, Lsn)>,
    events: BTreeMap<(String, Uuid), EventRecord>,
    rows: BTreeMap<RowId, RowChange>,
    parked: BTreeMap<RowKey, RowChange>,
    positions: BTreeMap<SourceId, Lsn>,
    copies: BTreeMap<(SourceId, String, String), TableCopy>,
    conflicts: u64,
    writes: u64,
}

struct Inner {
    state: Mutex<State>,
    gate: watch::Sender<bool>,
}

/// See the module documentation. Clones share one store.
#[derive(Clone)]
pub struct MemoryStore(Arc<Inner>);

impl Default for MemoryStore {
    fn default() -> Self {
        Self(Arc::new(Inner {
            state: Mutex::new(State::default()),
            gate: watch::channel(true).0,
        }))
    }
}

fn insert_once<K: Ord, V: PartialEq>(
    map: &mut BTreeMap<K, V>,
    key: K,
    value: V,
    conflicts: &mut u64,
) {
    match map.get(&key) {
        None => {
            map.insert(key, value);
        }
        Some(stored) if *stored == value => {}
        Some(_) => *conflicts += 1,
    }
}

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Makes every `write_batch` wait until [`MemoryStore::release_writes`].
    pub fn hold_writes(&self) {
        self.0.gate.send_replace(false);
    }

    /// Lets held writes through.
    pub fn release_writes(&self) {
        self.0.gate.send_replace(true);
    }

    /// The stored stamps, in key order.
    pub fn stamps(&self) -> Vec<StampRecord> {
        self.state().stamps.values().cloned().collect()
    }

    /// The stored events, in key order.
    pub fn events(&self) -> Vec<EventRecord> {
        self.state().events.values().cloned().collect()
    }

    /// The stored row changes, in key order.
    pub fn row_changes(&self) -> Vec<RowChange> {
        self.state().rows.values().cloned().collect()
    }

    /// The parked rows, in key order.
    pub fn parked(&self) -> Vec<RowChange> {
        self.state().parked.values().cloned().collect()
    }

    /// `audit_ctl.source_position.confirmed_lsn` of a source.
    pub fn position(&self, source_id: &SourceId) -> Option<Lsn> {
        self.state().positions.get(source_id).copied()
    }

    /// How many records clashed with a different stored record.
    pub fn conflicts(&self) -> u64 {
        self.state().conflicts
    }

    /// How many batches were written.
    pub fn writes(&self) -> u64 {
        self.state().writes
    }
}

impl RecordStore for MemoryStore {
    async fn write_batch(&self, batch: Batch) -> Result<WriteSummary, StoreError> {
        let mut open = self.0.gate.subscribe();
        open.wait_for(|open| *open)
            .await
            .map_err(|_| StoreError::Backend("the store was dropped".into()))?;
        drop(open);

        let mut guard = self.state();
        let state = &mut *guard;
        let before = state.conflicts;
        let mut conflicts = 0;
        for stamp in batch.stamps {
            let key = (stamp.source_id.clone(), stamp.commit_lsn);
            let source = (stamp.source.clone(), stamp.source_record_id);
            // One stamp per transaction, and one per tx_context row (the idempotent ingest key).
            let clash = state.stamp_sources.get(&source).is_some_and(|k| *k != key);
            if clash {
                conflicts += 1;
                continue;
            }
            state.stamp_sources.insert(source, key.clone());
            insert_once(&mut state.stamps, key, stamp, &mut conflicts);
        }
        for event in batch.events {
            insert_once(
                &mut state.events,
                (event.source.clone(), event.id),
                event,
                &mut conflicts,
            );
        }
        for row in batch.row_changes {
            insert_once(&mut state.rows, RowId::of(&row), row, &mut conflicts);
        }
        for row in batch.parked {
            let key = row.key();
            if !state.parked.contains_key(&key) {
                state.parked.insert(key, row);
            }
        }
        for key in &batch.resolved {
            state.parked.remove(key);
        }
        if let Some(position) = batch.position {
            let stored = state.positions.entry(position.source_id).or_default();
            *stored = (*stored).max(position.confirmed_lsn);
        }
        state.conflicts = before + conflicts;
        state.writes += 1;
        Ok(WriteSummary { conflicts })
    }

    async fn find_stamp(
        &self,
        source_id: &SourceId,
        commit_lsn: Lsn,
    ) -> Result<Option<StampRecord>, StoreError> {
        Ok(self
            .state()
            .stamps
            .get(&(source_id.clone(), commit_lsn))
            .cloned())
    }

    async fn parked_at(
        &self,
        source_id: &SourceId,
        commit_lsns: &[Lsn],
    ) -> Result<Vec<RowChange>, StoreError> {
        Ok(self
            .state()
            .parked
            .values()
            .filter(|row| row.source_id == *source_id && commit_lsns.contains(&row.commit_lsn))
            .cloned()
            .collect())
    }

    async fn parked_through(
        &self,
        source_id: &SourceId,
        through: Lsn,
        limit: usize,
    ) -> Result<Vec<RowChange>, StoreError> {
        Ok(self
            .state()
            .parked
            .values()
            .filter(|row| row.source_id == *source_id && row.commit_lsn <= through)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn begin_table_copy(
        &self,
        source_id: &SourceId,
        schema_name: &str,
        table_name: &str,
        started: DateTime<Utc>,
    ) -> Result<TableCopy, StoreError> {
        let key = (
            source_id.clone(),
            schema_name.to_owned(),
            table_name.to_owned(),
        );
        Ok(*self.state().copies.entry(key).or_insert(TableCopy {
            copy_started_date: started,
            snapshot_lsn: None,
        }))
    }
}

/// An [`ApplyPosition`] that a test moves by hand. Clones share one position.
#[derive(Clone, Debug, Default)]
pub struct ManualPosition(Arc<Mutex<Option<Lsn>>>);

impl ManualPosition {
    /// A position that is not known yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Moves the position, as the apply worker does after its batch committed.
    pub fn set(&self, lsn: Lsn) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(lsn);
    }
}

impl ApplyPosition for ManualPosition {
    async fn confirmed(&self) -> Result<Option<Lsn>, StoreError> {
        Ok(*self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}
