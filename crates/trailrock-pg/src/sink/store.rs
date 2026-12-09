//! The record store the sink writes to (plan 10, sections 6.1 and 6.2).
//!
//! `trailrock-pg` does not depend on the audit service. The service implements [`RecordStore`] on
//! its `audit` and `audit_ctl` tables; [`crate::sink::MemoryStore`] implements it in memory for
//! tests. Every method is safe to retry: a batch converges to the same stored state however many
//! times it is written.

use std::{fmt, future::Future, net::IpAddr};

use chrono::{DateTime, Utc};
use trailrock_core::{ActorKind, Flag, policy::Class};
use uuid::Uuid;

/// A WAL position (`pg_lsn`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Lsn(pub u64);

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

/// `<database>@<incarnation>`: minted when the sink creates the replication slot, so a new slot is
/// a new source and its LSNs never collide with the old ones.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SourceId(pub String);

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// `row_change.row_operation`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RowOperation {
    Insert,
    Update,
    Delete,
    Truncate,
    Snapshot,
}

/// A `stamped` operation record: one transaction's `trailrock.tx_context` row, keyed by
/// `(source_id, commit_lsn)`.
#[derive(Clone, Debug, PartialEq)]
pub struct StampRecord {
    /// The product database name (`operation_record.source`).
    pub source: String,
    pub source_id: SourceId,
    pub commit_lsn: Lsn,
    /// `tx_context.id`, the idempotency key together with `source`.
    pub source_record_id: Uuid,
    pub tenant_id: Option<Uuid>,
    /// The stamp's operation, or an id the sink derived for an unattributed transaction.
    pub operation_id: Uuid,
    pub parent_operation_id: Option<Uuid>,
    pub operation_kind: Option<String>,
    pub actor_kind: ActorKind,
    pub actor_user_id: Option<Uuid>,
    pub actor_session_id: Option<Uuid>,
    pub actor_label: Option<String>,
    pub service: String,
    pub flags: Vec<Flag>,
    pub db_role: String,
    pub client_addr: Option<IpAddr>,
    /// The id of a legal redaction request (`tx_context.redaction_request_id`). The sink keeps it
    /// only when the stamp comes from a role in `redaction_roles`; a row of such a transaction
    /// stores a marker in place of its `keep` text (plan 10, section 7.4).
    pub redaction_request_id: Option<String>,
    /// The commit time of the stamped transaction.
    pub occurred_date: DateTime<Utc>,
}

/// An `audit_event` row: one outbox row.
#[derive(Clone, Debug, PartialEq)]
pub struct EventRecord {
    pub source: String,
    pub id: Uuid,
    pub tenant_id: Uuid,
    /// The operation of the transaction that wrote the event, when its stamp was known.
    pub operation_id: Option<Uuid>,
    pub investigation_id: Option<Uuid>,
    pub action_type: String,
    pub target_type: String,
    pub target_id: String,
    pub target_descriptor: String,
    pub actor_user_id: Option<Uuid>,
    pub actor_name: String,
    pub actor_organization: String,
    pub actor_jurisdiction: Option<String>,
    pub actor_role_at_action: String,
    pub session_id: Option<Uuid>,
    pub tenant_admin_override: bool,
    pub reason: Option<String>,
    pub severity: String,
    pub payload_text: String,
    pub flags: Vec<Flag>,
    pub occurred_date: DateTime<Utc>,
}

/// A `row_change` row. A row that waits for its stamp (`audit_ctl.pending_row_change`) has the
/// same shape with no operation, no flags and no role.
#[derive(Clone, Debug, PartialEq)]
pub struct RowChange {
    pub tenant_id: Uuid,
    pub operation_id: Option<Uuid>,
    pub source_id: SourceId,
    pub schema_name: String,
    pub table_name: String,
    pub pk_key: String,
    pub row_operation: RowOperation,
    pub capture_class: Class,
    pub changed_columns: Vec<String>,
    /// Canonical JSON text, after the column policy. `None` for a `personal` table.
    pub before_text: Option<String>,
    pub after_text: Option<String>,
    pub flags: Vec<Flag>,
    pub db_role: Option<String>,
    pub client_addr: Option<IpAddr>,
    /// For a snapshot row, the snapshot LSN (zero while it is unknown, OI11).
    pub commit_lsn: Lsn,
    pub tx_ordinal: u64,
    pub commit_date: DateTime<Utc>,
}

/// The key of a row change in `row_change` and in `pending_row_change`: a replay hits it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RowKey {
    pub source_id: SourceId,
    pub commit_lsn: Lsn,
    pub tx_ordinal: u64,
    pub schema_name: String,
    pub table_name: String,
}

impl RowChange {
    /// The key a replay of this change hits.
    pub fn key(&self) -> RowKey {
        RowKey {
            source_id: self.source_id.clone(),
            commit_lsn: self.commit_lsn,
            tx_ordinal: self.tx_ordinal,
            schema_name: self.schema_name.clone(),
            table_name: self.table_name.clone(),
        }
    }
}

/// Where the sink resumed: the apply worker's position, `audit_ctl.source_position.confirmed_lsn`.
/// The store keeps the highest value it was given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourcePosition {
    pub source_id: SourceId,
    pub confirmed_lsn: Lsn,
}

/// `audit_ctl.table_copy`: one initial copy of one table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableCopy {
    /// The `commit_date` of every snapshot row of this copy, so a restarted copy carries the same
    /// value.
    pub copy_started_date: DateTime<Utc>,
    /// `None` until known (OI11: etl does not hand the snapshot LSN to a destination).
    pub snapshot_lsn: Option<Lsn>,
}

/// Everything one delivery writes, atomically.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Batch {
    pub stamps: Vec<StampRecord>,
    pub events: Vec<EventRecord>,
    pub row_changes: Vec<RowChange>,
    /// Rows that found no stamp and wait for it (`ON CONFLICT DO NOTHING` on their key).
    pub parked: Vec<RowChange>,
    /// Parked rows that are deleted because their row is in `row_changes` (or was written by an
    /// earlier run of the same delivery).
    pub resolved: Vec<RowKey>,
    pub position: Option<SourcePosition>,
}

impl Batch {
    /// Whether writing the batch changes nothing.
    pub fn is_empty(&self) -> bool {
        self.stamps.is_empty()
            && self.events.is_empty()
            && self.row_changes.is_empty()
            && self.parked.is_empty()
            && self.resolved.is_empty()
            && self.position.is_none()
    }
}

/// What a write found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteSummary {
    /// Records that clashed with a stored one on a unique key and differ from it (K16). The store
    /// never replaces the stored record; the service reports each as
    /// `failure.audit_record_conflict`.
    pub conflicts: u64,
}

/// Error from a record store.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The backend failed. The sink does not acknowledge the delivery, so etl replays it.
    #[error("record store: {0}")]
    Backend(String),
}

/// The record store, as the sink needs it.
pub trait RecordStore: Send + Sync + 'static {
    /// Writes a batch in one transaction. Each record is inserted if its key is free; an identical
    /// record is a duplicate and a different one counts as a conflict (K16).
    fn write_batch(
        &self,
        batch: Batch,
    ) -> impl Future<Output = Result<WriteSummary, StoreError>> + Send;

    /// The stamp of a transaction, by `(source_id, commit_lsn)`.
    fn find_stamp(
        &self,
        source_id: &SourceId,
        commit_lsn: Lsn,
    ) -> impl Future<Output = Result<Option<StampRecord>, StoreError>> + Send;

    /// The parked rows of the given transactions.
    fn parked_at(
        &self,
        source_id: &SourceId,
        commit_lsns: &[Lsn],
    ) -> impl Future<Output = Result<Vec<RowChange>, StoreError>> + Send;

    /// At most `limit` parked rows with `commit_lsn <= through`, oldest first.
    fn parked_through(
        &self,
        source_id: &SourceId,
        through: Lsn,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<RowChange>, StoreError>> + Send;

    /// Records the start of a table copy if there is none, and returns the stored row. The first
    /// call wins, so a restarted copy keeps its `copy_started_date`.
    fn begin_table_copy(
        &self,
        source_id: &SourceId,
        schema_name: &str,
        table_name: &str,
        started: DateTime<Utc>,
    ) -> impl Future<Output = Result<TableCopy, StoreError>> + Send;
}
