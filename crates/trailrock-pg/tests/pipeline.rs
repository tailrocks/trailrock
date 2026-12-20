//! The two facts of the pinned `supabase/etl` that the sink rests on (plan 10, T4.11), shown by a
//! running pipeline against a live Postgres.

#![cfg(feature = "sink")]

mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use etl::{
    config::{PgConnectionConfig, TcpKeepaliveConfig, TlsConfig},
    data::TableRow,
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
        WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::EtlResult,
    event::{Event, EventType},
    schema::{ReplicatedTableSchema, TableId},
    test_utils::{
        event::EventCondition,
        faults::FaultyOp,
        memory_destination::MemoryDestination,
        notifying_store::NotifyingStore,
        pipeline::{PipelineBuilder, random_pipeline_id},
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};
use tokio_postgres::Client;
use trailrock_pg::sink::{ApplyPosition, EtlCheckpoint};

use common::Db;

const PUBLICATION: &str = "t4_11";
const STEP: Duration = Duration::from_secs(60);

async fn source(tables: &str) -> Option<(Db, Client, PgConnectionConfig)> {
    let db = common::start_logical().await?;
    let admin = common::connect(&db, "postgres", "postgres").await;
    admin.batch_execute(tables).await.unwrap();
    let connection = PgConnectionConfig {
        host: db.host.clone(),
        hostaddr: None,
        port: db.port,
        name: "postgres".to_owned(),
        username: "postgres".to_owned(),
        password: Some("postgres".to_owned().into()),
        tls: TlsConfig {
            trusted_root_certs: String::new(),
            enabled: false,
        },
        keepalive: TcpKeepaliveConfig::default(),
    };
    Some((db, admin, connection))
}

async fn table_id(admin: &Client, name: &str) -> TableId {
    let row = admin
        .query_one("SELECT $1::text::regclass::oid", &[&name])
        .await
        .unwrap();
    TableId::new(row.get::<_, u32>(0))
}

/// `(commit_lsn, tx_ordinal)` of every streamed insert into `table`, in delivery order.
fn inserts(events: &[Event], table: TableId) -> Vec<(u64, u64)> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(insert) if insert.replicated_table_schema.id() == table => {
                Some((u64::from(insert.commit_lsn), insert.tx_ordinal))
            }
            _ => None,
        })
        .collect()
}

/// One transaction reaches the destination in two parts. `alpha` is the apply worker's already.
/// `beta` is still in its copy, so the apply worker passes over its row, and the sync worker of
/// `beta` delivers it while catching up. Both number the rows by their place in the transaction.
#[tokio::test(flavor = "multi_thread")]
async fn tx_ordinal_is_the_same_on_the_apply_worker_and_a_sync_worker() {
    let Some((_db, admin, connection)) = source(&format!(
        "CREATE TABLE public.alpha (id bigint PRIMARY KEY);
         CREATE TABLE public.beta (id bigint PRIMARY KEY);
         CREATE PUBLICATION {PUBLICATION} FOR TABLE public.alpha;"
    ))
    .await
    else {
        return;
    };
    let alpha = table_id(&admin, "public.alpha").await;
    let beta = table_id(&admin, "public.beta").await;
    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let pipeline_id = random_pipeline_id();
    let pipeline = || {
        PipelineBuilder::new(
            connection.clone(),
            pipeline_id.as_str(),
            PUBLICATION.to_owned(),
            store.clone(),
            destination.clone(),
        )
        .with_max_table_sync_workers(2)
        .build()
    };

    let alpha_synced = store.notify_on_table_sync_complete(alpha).await;
    let mut first = pipeline();
    first.start().await.unwrap();
    alpha_synced.notified().await;
    first.shutdown_and_wait().await.unwrap();

    admin
        .batch_execute(&format!(
            "INSERT INTO public.beta VALUES (0);
             ALTER PUBLICATION {PUBLICATION} ADD TABLE public.beta;"
        ))
        .await
        .unwrap();
    let beta_copy = destination.hold_next(FaultyOp::WriteTableRows).await;
    let beta_synced = store.notify_on_table_sync_complete(beta).await;
    let mut second = pipeline();
    second.start().await.unwrap();
    beta_copy.wait_reached().await;
    beta_copy.release_ok();
    beta_synced.notified().await;

    let from_apply = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            alpha,
            2,
        )])
        .await;
    admin
        .batch_execute(
            "BEGIN;
             INSERT INTO public.alpha VALUES (1);
             INSERT INTO public.beta VALUES (1);
             INSERT INTO public.alpha VALUES (2);
             COMMIT;",
        )
        .await
        .unwrap();
    from_apply.notified().await;
    assert_eq!(
        inserts(&destination.get_events().await, beta),
        [],
        "the apply worker does not own a table that is still in its copy"
    );

    let from_sync = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, beta, 1)])
        .await;
    from_sync.notified().await;
    second.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let apply_rows = inserts(&events, alpha);
    let commit_lsn = apply_rows[0].0;
    assert_eq!(apply_rows, [(commit_lsn, 1), (commit_lsn, 3)]);
    assert_eq!(inserts(&events, beta), [(commit_lsn, 2)]);
}

struct Delivery {
    events: Vec<Event>,
    durability: WriteEventsDurability,
    answer: WriteEventsResult,
}

/// Answers `Durable` at once, until `by_hand` is set; then the test answers each write.
#[derive(Clone)]
struct ByHand {
    by_hand: Arc<AtomicBool>,
    deliveries: mpsc::UnboundedSender<Delivery>,
}

impl Destination for ByHand {
    fn name() -> &'static str {
        "by_hand"
    }

    async fn drop_table_for_copy(
        &self,
        _schema: &ReplicatedTableSchema,
        result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        result.send(Ok(()));
        Ok(())
    }

    async fn write_table_rows(
        &self,
        _schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        _rows: Vec<TableRow>,
        result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        result.send(Ok(DestinationWriteStatus::Durable));
        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        answer: WriteEventsResult,
    ) -> EtlResult<()> {
        if self.by_hand.load(Ordering::SeqCst) {
            let delivery = Delivery {
                events,
                durability,
                answer,
            };
            assert!(self.deliveries.send(delivery).is_ok());
        } else {
            answer.send(Ok(DestinationWriteStatus::Durable));
        }
        Ok(())
    }
}

async fn next(deliveries: &mut mpsc::UnboundedReceiver<Delivery>) -> Delivery {
    timeout(STEP, deliveries.recv())
        .await
        .expect("etl sends the next write")
        .expect("the destination is alive")
}

/// The position the sink reads: the checkpoint of the apply worker minus one.
async fn position(checkpoint: &EtlCheckpoint<NotifyingStore>) -> Option<u64> {
    checkpoint.confirmed().await.unwrap().map(|lsn| lsn.0)
}

/// An unanswered write and a write answered `Accepted` leave the checkpoint before their
/// transaction. A later `Durable` answer moves it past.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_durable_write_advances_the_apply_checkpoint() {
    let Some((_db, admin, connection)) = source(&format!(
        "CREATE TABLE public.alpha (id bigint PRIMARY KEY);
         CREATE PUBLICATION {PUBLICATION} FOR TABLE public.alpha;"
    ))
    .await
    else {
        return;
    };
    let alpha = table_id(&admin, "public.alpha").await;
    let store = NotifyingStore::new();
    let checkpoint = EtlCheckpoint(store.clone());
    let by_hand = Arc::new(AtomicBool::new(false));
    let (sender, mut deliveries) = mpsc::unbounded_channel();
    let destination = ByHand {
        by_hand: Arc::clone(&by_hand),
        deliveries: sender,
    };
    let synced = store.notify_on_table_sync_complete(alpha).await;
    let mut pipeline = PipelineBuilder::new(
        connection,
        random_pipeline_id().as_str(),
        PUBLICATION.to_owned(),
        store.clone(),
        destination,
    )
    .build();
    pipeline.start().await.unwrap();
    synced.notified().await;

    by_hand.store(true, Ordering::SeqCst);
    admin
        .batch_execute("INSERT INTO public.alpha VALUES (1)")
        .await
        .unwrap();
    let (first, committed) = loop {
        let delivery = next(&mut deliveries).await;
        if let Some(&(commit_lsn, _)) = inserts(&delivery.events, alpha).first() {
            break (delivery, commit_lsn);
        }
        delivery.answer.send(Ok(DestinationWriteStatus::Durable));
    };
    assert!(
        first.events.iter().any(|event| matches!(
            event,
            Event::Commit(commit) if u64::from(commit.commit_lsn) == committed
        )),
        "the write that holds the row also holds its commit"
    );
    assert_eq!(first.durability, WriteEventsDurability::MayDefer);
    assert!(
        position(&checkpoint)
            .await
            .is_none_or(|lsn| lsn < committed)
    );
    first.answer.send(Ok(DestinationWriteStatus::Accepted));

    // etl keeps one streaming write pending: the next one shows that `Accepted` was handled.
    admin
        .batch_execute("INSERT INTO public.alpha VALUES (2)")
        .await
        .unwrap();
    let later = next(&mut deliveries).await;
    assert!(
        position(&checkpoint)
            .await
            .is_none_or(|lsn| lsn < committed)
    );
    by_hand.store(false, Ordering::SeqCst);
    later.answer.send(Ok(DestinationWriteStatus::Durable));

    timeout(STEP, async {
        while position(&checkpoint)
            .await
            .is_none_or(|lsn| lsn < committed)
        {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the checkpoint passes the first transaction once a later write is durable");
    pipeline.shutdown_and_wait().await.unwrap();
}
