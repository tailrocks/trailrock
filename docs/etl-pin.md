# supabase/etl pin

`crates/trailrock-pg` feature `sink` depends on `supabase/etl` by commit. The workspace
`Cargo.toml` holds the pin as `rev =`.

## Pin policy

- Pin by commit. Every git dependency on `github.com/supabase/*` (etl and the sqlx forks in
  `[patch.crates-io]`) carries a 40-hex `rev`; `branch`, `tag` or no `rev` is an error.
  `bun scripts/check-etl-pin.ts` enforces it in the `test` CI job, and `--self-test` proves it
  rejects a `branch` line. Run both locally before a push.
- Re-check on each etl release tag. `.github/workflows/etl-pin-recheck.yml` runs weekly (and on
  demand) and fails when the latest `supabase/etl` release tag points at a commit that the pin
  does not contain; while etl publishes no release (none as of the pin) it records that and
  passes. A failure means a human decides: bump, or record why not.
- `cargo deny` must pass (`deny.toml`, the `deny` CI job) at the old and the new commit.
- Bump: pick a commit (normally the release tag's commit), change the one `rev =` of `etl` in the
  workspace `Cargo.toml`, copy etl's `[patch.crates-io]` revisions if they changed, run
  `cargo update -p etl`, update the table below and re-read the three places named under
  "What was verified". Open one PR; CI (check script, `cargo deny`, tests) must be green.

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
its transitive dependencies (sqlx, rustls, the forks) are checked by `cargo deny` (`deny.toml`)
on every change. etl's own `deny.toml` ignores two advisories (`RUSTSEC-2024-0436`,
`RUSTSEC-2026-0543`, both "unmaintained").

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

## The T4.11 answers (plan 10, section 14, row T4.11)

Each answer is read at the pinned commit. Paths are under `crates/etl/src/`; `apply/mod.rs` is
`replication/apply/mod.rs`, `sync/mod.rs` is `replication/table_sync/mod.rs`, `store/base.rs` is
`store/state/base.rs`. Line numbers are those of the file at the pin.

1. **Where `snapshot_lsn` comes from.** `slot.consistent_point` of the per-table copy slot
   (`sync/mod.rs:252` creates it with `create_table_copy_slot`, `:440` returns
   `slot.consistent_point` as `start_lsn`, `:476` stores `TableState::SyncWait { lsn: start_lsn }`).
   `Destination::write_table_rows` (`destination/base.rs:176`) never receives it, so the sink
   fills `audit_ctl.table_copy.snapshot_lsn` from the table state (OI11) and uses `0/0` until then.
2. **Which deliveries advance `confirmed_lsn`.** None of the sink's own deliveries do. etl
   persists a checkpoint per worker type (`apply/mod.rs:3429`, `WorkerType::Apply` or
   `TableSync { table_id }` from `:303`) from `process_syncing_tables_after_flush`, which runs
   only for a write that completed `Durable` and whose batch ended at a commit, that is whose
   metadata holds `commit_end_lsn` (`apply/mod.rs:2060`; the comment there says a batch cut inside
   a huge transaction carries none and moves nothing). The checkpoint is written at `:3401` and is
   monotonic (`store/base.rs:72`). A result of `Accepted` moves nothing: its commit end LSN is
   carried into the next write (`apply/mod.rs:865-879`), and a later `Durable` covers it
   cumulatively (`destination/base.rs:230-262`). A keepalive can therefore call `write_events`
   with an empty vector and `RequireDurable` (`apply/mod.rs:2256-2264`), which the sink
   answers like any delivery, `Durable` after everything queued before it is committed. So the checkpoint of the `Apply` worker is the one the sink reads
   (`sink::EtlCheckpoint`); a `TableSync` checkpoint is not the position of the apply worker.
3. **`tx_ordinal` of one transaction is the same on the apply and the sync worker.** Both run the
   one `ApplyLoop` (`apply_worker.rs:346` and `table_sync_worker.rs:807` call `ApplyLoop::start`).
   `OpenTransaction` (`apply/mod.rs:537-585`) numbers from 0: `Begin` takes 0 (`:2671`), each
   `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` message takes the next number in
   `next_change_ordinal` (`:3229`, `:3261`) before `should_apply_changes` is asked, so a message
   for a table the worker does not own consumes its number and emits nothing (`:3239`,
   `:3271`-`:3277`), and `Commit` takes the next (`:2712`). `Relation` and DDL messages take
   none. The doc comment of `next_ordinal` (`:543-549`) states the guarantee: a row keeps the same
   `EventPosition` whichever worker emits it. So `(commit_lsn, tx_ordinal)` is a stable key of a
   row, and a replay by either worker hits the same `row_change` unique key.
4. **The store contract.** The sink needs exactly the five `RecordStore` calls of
   `crates/trailrock-pg/src/sink/store.rs`: `write_batch` (one transaction, insert-if-free,
   duplicate or conflict by K16), `find_stamp(source_id, commit_lsn)`, `parked_at(source_id,
   commit_lsns)`, `parked_through(source_id, through, limit)` and `begin_table_copy(source_id,
   schema, table, started)` (first call wins). The position is read from `ApplyPosition`, not from
   the store.

## Not verified

- No pipeline ran against a live Postgres: the column cells of `trailrock.tx_context` (the enum
  `actor_kind`, the enum array `flags`, `inet client_addr`) are decoded from `Cell::String` and
  `ArrayCell::String`, the shape etl gives unknown types, but that mapping is not checked here.
- The two tests of the T4.11 row (a `tx_ordinal` comparison between an apply-worker and a
  sync-worker delivery, and a test that shows which deliveries advance the checkpoint) need a
  running pipeline against a live Postgres. The reading of the source above ("The T4.11
  answers") stands in for them until then; a pipeline test lands with the sink integration tests.

Refresh the pin: pick a commit of `supabase/etl` main, change the one `rev =` in the workspace
`Cargo.toml` and the `sqlx` patch revisions if etl's `[patch.crates-io]` changed, update the table
above and re-read the three places named under "What was verified".
