//! The supabase/etl destination of the audit kit (plan 10, T4.4).
//!
//! [`Sink`] receives the replication stream of a product database (publication `trailrock_pub`)
//! and writes three things to a [`RecordStore`]: the stamps of `trailrock.tx_context` as
//! `stamped` operation records keyed by `(source_id, commit_lsn)`, the rows of
//! `trailrock.event_outbox` as events, and the row changes of the audited tables with the column
//! policy applied. A row change joins its stamp by `(source_id, commit_lsn)`: this delivery,
//! then a size-bounded cache, then the store. A row with no stamp is parked in the store and
//! gets `stamp_missing` only once the apply worker's position has passed it (K11).
//!
//! One task owns all sink state. `write_events` and `write_table_rows` hand a delivery to it over
//! a bounded channel and return; the task acknowledges the delivery after the store committed it.
//! `shutdown` drains that queue first.

mod cache;
mod convert;
mod engine;
mod error;
mod memory;
mod store;

use std::sync::{Arc, Mutex, PoisonError};

use etl::{
    data::TableRow,
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
        UpdateRowRequirement, WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlError, EtlResult},
    event::Event,
    schema::ReplicatedTableSchema,
    store::{StateStore, WorkerType},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

use self::engine::Core;
pub use self::{
    engine::{ApplyPosition, SinkConfig, SinkStats},
    error::SinkError,
    memory::{ManualPosition, MemoryStore},
    store::{
        Batch, EventRecord, Lsn, RecordStore, RowChange, RowKey, RowOperation, SourceId,
        SourcePosition, StampRecord, StoreError, TableCopy, WriteSummary,
    },
};

/// Deliveries that wait for the task. etl keeps one streaming write pending, so a small queue
/// bounds memory without stalling the apply loop.
const QUEUE_DEPTH: usize = 8;

fn etl_error(error: &SinkError) -> EtlError {
    EtlError::from((
        ErrorKind::DestinationError,
        "trailrock sink",
        error.to_string(),
    ))
}

fn durable(outcome: Result<(), SinkError>) -> EtlResult<DestinationWriteStatus> {
    outcome
        .map(|()| DestinationWriteStatus::Durable)
        .map_err(|error| etl_error(&error))
}

/// Who waits for a delivery.
enum Reply {
    Etl(WriteEventsResult),
    Local(oneshot::Sender<Result<(), SinkError>>),
}

impl Reply {
    fn send(self, outcome: Result<(), SinkError>) {
        match self {
            Self::Etl(result) => result.send(durable(outcome)),
            Self::Local(done) => {
                let _ = done.send(outcome);
            }
        }
    }
}

enum Command {
    Events(Vec<Event>, Reply),
    Rows(ReplicatedTableSchema, Vec<TableRow>, WriteTableRowsResult),
    /// Everything queued before it is done when it is answered.
    Drain(oneshot::Sender<()>),
}

/// The destination. Clones are handles to one sink task.
#[derive(Clone)]
pub struct Sink {
    commands: mpsc::Sender<Command>,
    task: Arc<Mutex<Option<JoinHandle<()>>>>,
    stats: Arc<SinkStats>,
}

impl Sink {
    /// Starts the sink task on the current Tokio runtime.
    pub fn spawn<S: RecordStore, P: ApplyPosition>(
        store: S,
        apply_position: P,
        config: SinkConfig,
    ) -> Self {
        let stats = Arc::new(SinkStats::default());
        let mut core = Core::new(store, apply_position, Arc::new(config), Arc::clone(&stats));
        let (commands, mut queue) = mpsc::channel(QUEUE_DEPTH);
        let task = tokio::spawn(async move {
            while let Some(command) = queue.recv().await {
                match command {
                    Command::Events(events, reply) => reply.send(core.events(events).await),
                    Command::Rows(schema, rows, result) => {
                        result.send(durable(core.table_rows(&schema, rows).await));
                    }
                    Command::Drain(done) => {
                        let _ = done.send(());
                        break;
                    }
                }
            }
        });
        Self {
            commands,
            task: Arc::new(Mutex::new(Some(task))),
            stats,
        }
    }

    /// The counters of this sink.
    pub fn stats(&self) -> &SinkStats {
        &self.stats
    }

    /// Resolves parked rows against the apply position now, without waiting for the next
    /// delivery. It returns when the store has committed the result.
    pub async fn resolve_parked(&self) -> Result<(), SinkError> {
        let (done, pending) = oneshot::channel();
        self.commands
            .send(Command::Events(Vec::new(), Reply::Local(done)))
            .await
            .map_err(|_| SinkError::Closed)?;
        pending.await.map_err(|_| SinkError::Closed)?
    }
}

impl Destination for Sink {
    fn name() -> &'static str {
        "trailrock"
    }

    /// Row changes need a complete before and after image (K4).
    fn update_row_requirement() -> UpdateRowRequirement {
        UpdateRowRequirement::RequiresFullRows
    }

    async fn shutdown(&self) -> EtlResult<()> {
        let (done, drained) = oneshot::channel();
        if self.commands.send(Command::Drain(done)).await.is_ok() {
            let _ = drained.await;
        }
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.await?;
        }
        Ok(())
    }

    /// Snapshot rows are never deleted: the audit store is append-only. A restarted copy writes
    /// the same keys again.
    async fn drop_table_for_copy(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        async_result.send(Ok(()));
        Ok(())
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        let command = Command::Rows(replicated_table_schema.clone(), table_rows, async_result);
        self.commands
            .send(command)
            .await
            .map_err(|_| etl_error(&SinkError::Closed))
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        _durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        self.commands
            .send(Command::Events(events, Reply::Etl(async_result)))
            .await
            .map_err(|_| etl_error(&SinkError::Closed))
    }
}

/// The apply position from etl's own state store: the checkpoint of the apply worker.
///
/// etl advances it to a transaction's commit end LSN only after this sink acknowledged the
/// transaction, and a transaction that starts exactly at the checkpoint is still to come. So
/// every commit LSN below the checkpoint is committed in the store, and the position is the
/// checkpoint minus one. A sync worker never moves it, which is why the sink reads it here
/// instead of guessing from the deliveries (docs/etl-pin.md).
pub struct EtlCheckpoint<S>(pub S);

impl<S: StateStore + Send + Sync + 'static> ApplyPosition for EtlCheckpoint<S> {
    async fn confirmed(&self) -> Result<Option<Lsn>, StoreError> {
        let checkpoint = self
            .0
            .get_replication_checkpoint(WorkerType::Apply)
            .await
            .map_err(|error| StoreError::Backend(error.to_string()))?;
        Ok(checkpoint.map(|lsn| Lsn(u64::from(lsn).saturating_sub(1))))
    }
}
