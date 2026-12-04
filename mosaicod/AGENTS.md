# mosaicod/AGENTS.md

Rust daemon. Read the root `AGENTS.md` first. This file adds what is specific to `mosaicod/`.

## Commands

Run from `mosaicod/`. These are the checks CI runs (`.github/workflows/mosaicod-ci.yml` and `cargo-deny.yml`), so run all of them before opening a PR:

```bash
cargo +nightly fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo clippy -p mosaicod-build --all-targets -- -D warnings -W clippy::pedantic
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items
../scripts/tests --mosaicod
cargo deny --all-features --locked check bans licenses sources
```

- `cargo deny` is installed with `cargo install --locked cargo-deny`.
- Format with `cargo +nightly fmt`. `rustfmt.toml` uses `group_imports = "StdExternalCrate"`, which stable rustfmt ignores.
- The `cargo lint` alias (`.cargo/config.toml`) is a subset of the CI checks, not a replacement.
- `cargo doc` fails on any rustdoc warning, private items included, so intra-doc links must resolve.
- `cargo test` needs Postgres and `DATABASE_URL`: the `#[sqlx::test]` tests create a throwaway database each. `../scripts/tests --mosaicod` sets everything up.
- Run the daemon: start `docker/devel`, `cp env.devel .env` (the daemon loads `.env` from the working directory, and needs the database and store settings), then `cargo run -- server`. It listens on 6726, the default port of the SDK and CLI. Other subcommands: `cleanup`, `store-optimizer`, `ps`, `api-key`, `hook`.

## Crate layout

Internal crates live in `crates/`, the binary in `bin/mosaicod`, cross-crate integration tests in `tests/`. Respect the layering:

| Crate | Owns |
|---|---|
| `mosaicod-core` | Domain types, errors (`PublicError`), logger. No internal dependencies. |
| `mosaicod-config` | `config.toml` and `MOSAICOD_*` env vars into `Params` (`src/default/params.rs`). |
| `mosaicod-proto` | Prost types generated from `../proto`. No logic. |
| `mosaicod-marshal` | Conversions between proto/JSON and domain types. Serialization dependencies go here. |
| `mosaicod-db` | Postgres via sqlx: queries in `src/sql/pg_queries/` (feature `postgres`), migrations in `migrations/`. |
| `mosaicod-store`, `mosaicod-rw` | Object store wrapper, Parquet chunk read/write. |
| `mosaicod-query` | Query IR on DataFusion. |
| `mosaicod-facade` | Business logic and transactions across DB and store. |
| `mosaicod-grpc-flight`, `mosaicod-grpc-common`, `mosaicod-grpc` | Arrow Flight endpoints and actions, auth layer and error mapping, server startup. |
| `mosaicod-hook`, `mosaicod-task`, `mosaicod-instance-registry` | Webhooks, background tasks (cleanup, store optimizer), instance heartbeat. |
| `mosaicod-commands` | CLI command implementations. |

Don't put logic in the gRPC crates that belongs in the facade, and inject dependencies (dispatchers, clients) rather than building them inside the transport layer.

## Database

- After adding or changing a `query!` / `query_as!` / `query_scalar!` macro, regenerate the offline cache and commit it. Builds use `SQLX_OFFLINE=true`, so a stale cache breaks CI and the Docker build:

  ```bash
  cd crates/mosaicod-db
  cargo sqlx migrate run
  cargo sqlx prepare -- --features postgres
  ```

- Create migrations with `cargo sqlx migrate add -t <snake_name>` in `crates/mosaicod-db`. Migrations are forward-only SQL with a leading `--` comment that explains the change. Tables use the `_t` suffix.
- Never modify a released migration, not even a comment: sqlx checksums make the daemon refuse to start.
- Schema, config and store layout changes are breaking for `mosaicod`: document the upgrade steps in `docs/main/docs/daemon/migration.md`.
- DB functions are free async functions named `<entity>_<verb>` (`api_key_create`, `session_find_by_id`) that take `exe: &mut impl AsExec`. Use `Database::transaction()` for writes and `connection()` for reads.

## Conventions

- **Errors:** `thiserror`, one `error.rs` per crate. Errors returned to clients implement `mosaicod_core::error::PublicError`, and internal details are never exposed to clients. Map an error to the crate's error type with one of its constructors and `?`, e.g. `.map_err(|e| core::Error::unsupported_time(e.to_string()))?`. In the gRPC crates, convert to `tonic::Status` with `.to_status()` or `.log_to_status()` (`ToStatusExt` in `mosaicod-grpc-common`).
- **Logging:** `tracing` macros (`use tracing::{debug, info, warn};`). No `println!` outside CLI output and build scripts.
- **Async:** the Tokio runtime is built explicitly in `mosaicod-commands`. Don't add `#[tokio::main]`.
- **Imports:** alias internal crates by their short name: `use mosaicod_db as db;`, `use mosaicod_marshal as marshal;`.
- **Modules:** keep `lib.rs` thin (`mod x; pub use x::*;`) with crate-level `//!` docs. Export only what other crates need.
- **Types:** use enums instead of strings or boolean flags. Give constants the type they are used with, so no casts are needed, and declare named `const`s at the top of the module.
- **Docs:** `///` on public items and struct fields. Say what a function takes and returns, with an example when it isn't obvious.
- **Config parameters:** a new `MOSAICOD_*` parameter is a documented field on `Params`, and is added to `docs/main/docs/daemon/config.md` / `env.md`.

## Dependencies

- Declare every dependency in `[workspace.dependencies]` with `default-features = false`, then use `{ workspace = true }` in the crate and enable features there.
- A new crate sets `publish.workspace = true`, otherwise `cargo deny` rejects its path dependencies without a version.
- A dependency's license must be in the `allow` list of `deny.toml`.
- `-Wunused-crate-dependencies` is on and clippy runs with `-D warnings`, so an unused dependency fails CI. Remove it from the crate's `Cargo.toml`.
- Integration test files in `tests/tests/` need `#![allow(unused_crate_dependencies)]` at the top, like the existing ones.
- Raise the minimum supported Rust version (`rust-version` in `mosaicod/Cargo.toml`) only when a dependency update requires a newer Rust release. Say in the PR description which dependency requires it. The same version is pinned in the `rust` image of `docker/dockerfiles/Dockerfile.mosaicod` and in `rust-version` of `.github/workflows/cargo-deny.yml`: update all three together.

## Tests

- Unit tests: `#[cfg(test)] mod tests` at the bottom of the source file. Use `#[sqlx::test(migrator = "...::testing::MIGRATOR")]` when a database is needed, `#[tokio::test]` otherwise.
- Integration tests: `tests/tests/*.rs`, using the helpers in `tests/src/` (`common::ServerBuilder`, `ClientBuilder`, `actions`).
- Test helpers in library crates sit behind `#[cfg(any(test, feature = "testing"))]`.
- Config is a process-wide `OnceLock`: in tests use `mosaicod_config::testing::load()`.

## Docker image

The build context is the repository root, because the image copies `proto/` too:

```bash
docker build -f docker/dockerfiles/Dockerfile.mosaicod .
```
