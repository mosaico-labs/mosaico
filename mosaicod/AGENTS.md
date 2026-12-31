# mosaicod/AGENTS.md

Rust daemon. Read the root `AGENTS.md` first. This file adds what is specific to `mosaicod/`.

## Commands

Run from `mosaicod/`. The checks to run before opening a PR, the same ones CI runs, are in "Checks to run locally before opening a PR" in `CONTRIBUTING.md`.

- The binary enables `postgres` by default. When selecting individual packages that depend on `mosaicod-db`, pass `--features mosaicod-db/postgres`.
- When testing the selector on its own, run `cargo test -p mosaicod-db --features mosaicod-db/postgres,mosaicod-db/testing` to include the database test harness.
- `cargo test` needs Postgres and `DATABASE_URL`: database tests create a throwaway database each. `../scripts/tests --mosaicod` sets everything up and checks the compiled integration suites before running tests.
- Run the daemon: start `docker/devel`, `cp env.devel .env` (the daemon loads `.env` from the working directory, and needs the database and store settings), then `cargo run -- server`. It listens on 6726, the default port of the SDK and CLI. Other subcommands: `cleanup`, `store-optimizer`, `ps`, `api-key`, `hook`.

## Crate layout

Internal crates live in `crates/`, the binary in `bin/mosaicod`, cross-crate integration tests in `tests/`. Respect the layering:

| Crate | Owns |
|---|---|
| `mosaicod-core` | Domain types, errors (`PublicError`), logger. No internal dependencies. |
| `mosaicod-config` | `config.toml` and `MOSAICOD_*` env vars into `Params` (`src/default/params.rs`). |
| `mosaicod-api-key` | API keys: tokens, permissions, their storage, the `ApiKeyAuthenticator` of the server and the `PermissionsAuthorizer` that applies them. |
| `mosaicod-proto` | Prost types generated from `../proto`. No logic. |
| `mosaicod-marshal` | Conversions between proto/JSON and domain types. Serialization dependencies go here. |
| `mosaicod-db` | Selects the database adapter at compile time and re-exports its API. |
| `mosaicod-db-test-macros` | Test attribute for an isolated, migrated database. |
| `mosaicod-db-model` | Database records and their conversions to domain types. |
| `mosaicod-db-postgres` | PostgreSQL via sqlx: queries in `src/sql/pg_queries/`, migrations in `migrations/`. |
| `mosaicod-store`, `mosaicod-rw` | Object store wrapper, Parquet chunk read/write. |
| `mosaicod-query-model` | Filter predicates, operators and validation shared by the protocol converters and query backends. |
| `mosaicod-query` | Executes time series queries with DataFusion. |
| `mosaicod-facade` | Business logic and transactions across DB and store. |
| `mosaicod-grpc-flight`, `mosaicod-grpc-common`, `mosaicod-grpc` | Arrow Flight endpoints and actions, auth layer and error mapping, server startup. |
| `mosaicod-hook`, `mosaicod-task`, `mosaicod-instance-registry` | Webhooks, background tasks (cleanup, store optimizer), instance heartbeat. |
| `mosaicod-commands` | CLI command implementations. |

Don't put logic in the gRPC crates that belongs in the facade, and inject dependencies (dispatchers, clients) rather than building them inside the transport layer.

## Database

- After adding or changing a `query!` / `query_as!` / `query_scalar!` macro, regenerate the offline cache and commit it. Builds use `SQLX_OFFLINE=true`, so a stale cache breaks CI and the Docker build:

  ```bash
  cd crates/mosaicod-db-postgres
  cargo sqlx migrate run
  cargo sqlx prepare
  ```

- Create migrations with `cargo sqlx migrate add -t <snake_name>` in `crates/mosaicod-db-postgres`. Migrations are forward-only SQL with a leading `--` comment that explains the change. Tables use the `_t` suffix.
- Never modify a released migration, not even a comment: sqlx checksums make the daemon refuse to start.
- Schema, config and store layout changes are breaking changes (see "Breaking changes" in the "Use conventional PR titles" section of `CONTRIBUTING.md`): document the upgrade steps in `docs/main/docs/daemon/migration.md`.
- DB functions are free async functions named `<entity>_<verb>` (`api_key_create`, `session_find_by_id`) that usually take `exe: &mut impl AsExec`. New operations that must hold locks across statements take `tx: &mut Tx<'_>` so the locks last until commit or rollback. Use `Database::transaction()` for writes and `connection()` for reads.

## Conventions

- **Errors:** `thiserror`, one `error.rs` per crate. Errors returned to clients implement `mosaicod_core::error::PublicError`, and internal details are never exposed to clients. Map an error to the crate's error type with one of its constructors and `?`, e.g. `.map_err(|e| core::Error::unsupported_time(e.to_string()))?`. In the gRPC crates, convert to `tonic::Status` with `.to_status()` or `.log_to_status()` (`ToStatusExt` in `mosaicod-grpc-common`).
- **Logging:** `tracing` macros (`use tracing::{debug, info, warn};`). No `println!` outside CLI output and build scripts.
- **Async:** the Tokio runtime is built explicitly in `mosaicod-commands`. Don't add `#[tokio::main]`.
- **Imports:** alias internal crates by their short name: `use mosaicod_db as db;`, `use mosaicod_marshal as marshal;`.
- **Modules:** keep `lib.rs` thin (`mod x; pub use x::*;`) with crate-level `//!` docs. Export only what other crates need.
- **Types:** use enums instead of strings or boolean flags. Give constants the type they are used with, so no casts are needed, and declare named `const`s at the top of the module.
- **Docs:** `///` on public items and struct fields. Say what a function takes and returns, with an example when it isn't obvious. A public function, or a method of a public trait, that returns an error or can panic lists the cases in an `# Errors` or `# Panics` section; on a trait method, the section says which errors and panics the implementations may produce. A trait implementation documents its own cases when they are more specific than the trait's. A public `unsafe` function or trait states what the caller must guarantee in a `# Safety` section, as in the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/documentation.html#c-failure). For private items the sections are optional.
- **Config parameters:** a new `MOSAICOD_*` parameter is a documented field on `Params`, and is added to `docs/main/docs/daemon/config.md` / `env.md`.

## Dependencies

- Declare every dependency in `[workspace.dependencies]` with `default-features = false`, then use `{ workspace = true }` in the crate and enable features there.
- A new crate sets `publish.workspace = true`, otherwise `cargo deny` rejects its path dependencies without a version.
- A dependency's license must be in the `allow` list of `deny.toml`.
- Every crate sets `[lints] workspace = true`, so Cargo's `unused_dependencies` lint (set to `deny` in the workspace) fails the build on an unused dependency with stable Rust, as in CI. Remove it, or move it to `[dev-dependencies]` if only tests use it.
- rustc's `-Wunused-crate-dependencies` (`.cargo/config.toml`) is also on and checks each target on its own. Each integration suite compiles into one test target. Only the contract suite's `main.rs` allows `unused_crate_dependencies`.

## Tests

- Unit tests: `#[cfg(test)] mod tests` at the bottom of the source file. Use `#[db::testing::test]` when a database is needed outside the adapter, `#[sqlx::test]` with its migrator inside the adapter, and `#[tokio::test]` otherwise.
- The weekly `miri` workflow runs the unit tests under Miri. A test that cannot run under Miri gets `#[cfg_attr(miri, ignore = "...")]` with the reason: every database test, because sqlx calls `getpwuid_r`, which Miri does not emulate, and every test that executes code compiled from C, such as aws-lc through the HTTP client.
- Integration tests: `tests/contract/tests/` for tests shared by all backends, `tests/postgres/tests/` for tests that require PostgreSQL, and `tests/support/src/` for fixtures shared by the suites. The suites enable the support crate's `testing` feature through their dev-dependencies. See `tests/README.md` for the layout and commands.
- Test helpers in library crates sit behind `#[cfg(any(test, feature = "testing"))]`.
- Config is a process-wide `OnceLock`: in tests use `mosaicod_config::testing::load()`.

## Docker image

The build context is the repository root, because the image copies `proto/` too:

```bash
docker build -f docker/dockerfiles/Dockerfile.mosaicod .
```
