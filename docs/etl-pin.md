# supabase/etl pin

`crates/trailrock-pg` feature `sink` depends on `supabase/etl` by commit. The workspace
`Cargo.toml` holds the pin as `rev =`; CI fails if a `Cargo.toml` names `supabase/etl` with
`branch =` or without `rev =`.

| | |
|---|---|
| Repository | <https://github.com/supabase/etl> |
| Commit | `c22ffc4ce2189c8d089e901baad1f79930bc620f` (main, 2026-12-08, "ci(snowflake): alert on failed daily tests (#1362)") |
| Licence | Apache-2.0 (workspace `license`, GitHub API `license.spdx_id`) |
| Rust | `rust-version = 1.95.0`; trailrock pins 1.100.1 |
| Extra root config | `[patch.crates-io]` for `sqlx-core` and `sqlx-postgres` at the supabase/sqlx fork rev of etl's own workspace: Cargo applies a patch only at the workspace root, and etl's `Cargo.toml` says downstream workspaces must repeat it |

The crates.io `tokio-postgres` of this workspace and etl's `tokio-postgres` (a supabase/rust-postgres
fork at `ce3e70c`) are two packages. The sink never passes a type of one to the other: it converts
etl's `PgLsn` to its own `Lsn(u64)` at the boundary.

Licence note. The Apache-2.0 licence of etl itself is read from the repository. The licences of
its transitive dependencies (sqlx, rustls, the forks) were not audited: this repository has no
`cargo deny` configuration. etl's own `deny.toml` ignores two advisories (`RUSTSEC-2024-0436`,
`RUSTSEC-2026-0543`, both "unmaintained"). A `cargo deny` pass belongs with the first release.

## What was verified at this commit (OI11)

Read from the source at the pin; the full pipeline against a live Postgres is not run in this
change (see "Not verified").

**`Destination`** (`crates/etl/src/destination/base.rs`). Methods: `name`,
`update_row_requirement` (default `AcceptsPartialRows`; the sink returns `RequiresFullRows`),
`shutdown`, `startup`, `drop_table_for_copy`, `abort_table_copy`, `write_table_rows`,
`write_events`. Results go through `AsyncResult::send`; its constructor is `pub(crate)`, so the
sink's tests build one with `etl::test_utils::destination` (feature `test-utils`, a dev
dependency only). The sink returns `Durable` only after the store committed the delivery
(`ack_follows_commit`) and `write_events` returns once the delivery is queued.

**Where `snapshot_lsn` comes from.** It is `slot.consistent_point` of the per-table copy slot that
the table-sync worker creates (`replication/table_sync/mod.rs`, `create_table_copy_slot`). The
worker keeps it as `start_lsn` and stores it in the table state `SyncWait { lsn }`
(same file, "We mark this worker as `SyncWait`"). The `Destination` never receives it:
`write_table_rows` gets a `TableCopyBatchId` (a fresh attempt id and a sequence) and rows, and
`table_rows` have no LSN. The attempt id is new on every restarted copy, so it is not a stable
key either. Consequence in the sink: a snapshot row is keyed
`(source_id, schema, table, pk_key, commit_lsn, commit_date)` with `commit_lsn` from
`audit_ctl.table_copy.snapshot_lsn` and, while that is `NULL`, `0/0`. `commit_date` is
`copy_started_date`, which `begin_table_copy` keeps across a restarted copy, so a restarted copy of
unchanged rows hits the same key. A row that changed between two attempts clashes with its stored
snapshot and is counted as a conflict (K16): it is not replaced. The way to fill `snapshot_lsn` is
to read `TableState::SyncWait` (or `SyncDone`) of the table from etl's `StateStore` after the
copy and write it to `audit_ctl.table_copy`; that is not in this change.

**Where `confirmed_lsn` comes from, and who moves it.** etl persists one checkpoint per worker in
its own state store: `StateStore::get_replication_checkpoint(WorkerType::Apply)` and
`WorkerType::TableSync { table_id }` (`replication/apply/mod.rs`, `persist_replication_checkpoint`).
etl advances a checkpoint to a transaction's commit end LSN only after the destination write for it
returned `Durable` (`store/state/base.rs`), and "a transaction whose commit record starts exactly
at this LSN remains replayable". Only the `Apply` checkpoint is the apply worker's.

**The destination cannot tell an apply-worker delivery from a sync-worker delivery.**
`write_events` carries no worker identity. Both streams emit `Begin` and `Commit`
(`handle_begin_message` and `handle_commit_message` emit them for every worker); the sync worker
drops only the row events of other tables (`table_sync_worker::should_apply_changes`). A sink that
advanced `confirmed_lsn` from the deliveries it sees would be moved by a sync worker that is ahead
of the apply worker (the apply loop waits in `Catchup` while the sync worker runs to the catchup
LSN), and would flag `stamp_missing` on a row whose stamp the apply worker has not delivered.
So the sink does not use its own deliveries: `sink::ApplyPosition` is where it learns the position,
and `sink::EtlCheckpoint` reads the `Apply` checkpoint from etl's store. The position is the
checkpoint minus one, because the checkpoint is an exclusive boundary. Because etl moves it only
after the sink acknowledged, every apply event below it is committed in the store; the sink reads
the position before it looks a stamp up, so a stamp that is absent afterwards is absent for good
(K11). The sink stores the position it observed in `audit_ctl.source_position` with each batch (the
store keeps the highest value); that row is the sink's record of it, not where etl resumes.

**Where a restart resumes.** etl's own state: `runtime/apply/worker.rs` starts the apply worker
at the greater of the slot's `confirmed_flush_lsn` and the durable store checkpoint. The sink does
not read `audit_ctl.source_position` to resume.

**Rows the sink sees.** `Event::{Begin, Commit, Insert, Update, Delete, Truncate, Relation}`; every
row event carries `commit_lsn`, `tx_ordinal` and its `ReplicatedTableSchema`; only `Begin` and
`Commit` carry the commit time (`timestamp`, microseconds since 2000-01-01). A transaction can be
split over two deliveries, so the sink keeps the commit time of each open transaction from its
`Begin`; a row event of a transaction whose `Begin` the sink never saw fails the delivery
(`UnknownCommitDate`) instead of guessing a date. etl resumes at a commit boundary, so a replay
starts at a `Begin`.

## Not verified

- No pipeline ran against a live Postgres: the column cells of `trailrock.tx_context` (the enum
  `actor_kind`, the enum array `flags`, `inet client_addr`) are decoded from `Cell::String` and
  `ArrayCell::String`, the shape etl gives unknown types, but that mapping is not checked here.
- A test that compares `tx_ordinal` of one transaction between an apply-worker and a sync-worker
  delivery, and a test that shows which deliveries advance the checkpoint, need a running
  pipeline. The reading of the source above stands in for them until then.

Refresh the pin: pick a commit of `supabase/etl` main, change the one `rev =` in the workspace
`Cargo.toml` and the `sqlx` patch revisions if etl's `[patch.crates-io]` changed, update the table
above and re-read the three places named under "What was verified".
