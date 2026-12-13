# trailrock

Operation-grouped audit toolkit for Rust services and PostgreSQL databases.

## Workspace crates

- [`trailrock-core`](crates/trailrock-core): Core operation model, stamp context, and baggage rules. No I/O and no async runtime.
- [`trailrock-pg`](crates/trailrock-pg): PostgreSQL capture schema (`trailrock.*`), table registration and catalog checks (`trailrock-pg check`), `AuditedTransaction`, and the `supabase/etl` sink.
- [`trailrock-layers`](crates/trailrock-layers): OpenTelemetry `Context` operation propagation and transport adapters (no SDK or exporter).

## Optional features

All transport and integration dependencies are opt-in:

- `trailrock-layers`:
  - `axum` — edge middleware and extractor
  - `tonic` — gRPC server and client layers (enables `egress`)
  - `juniper` — `HasOperation` GraphQL context trait
  - `tokio` — `spawn_in_context` task propagation
  - `egress` — outbound `http`/`tower` egress filter
- `trailrock-pg`:
  - `deadpool` — `AuditedTransaction` over `deadpool-postgres`
  - `sink` — `supabase/etl` destination for stamps, outbox rows, and row changes

## Dependency policy

The `trailrock-pg` `sink` feature depends on `supabase/etl` and its `sqlx` fork patches in `[patch.crates-io]`, pinned by commit SHA in [`Cargo.toml`](Cargo.toml). See [`docs/etl-pin.md`](docs/etl-pin.md) for the pin policy and update procedure.

## Verification

```sh
cargo test --workspace --all-features --locked
mise run etl-pin
mise run layers-no-features
mise run deny
mise run runner-labels
```

## License

Licensed under the Apache License, Version 2.0. See [`LICENSE`](LICENSE).
