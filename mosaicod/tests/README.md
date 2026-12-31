# Integration Tests

The contract suite exercises the daemon's components together with any selected database backend. Each backend has its own integration suite for backend-specific behavior.

## Layout

```text
tests/
├── data/       # TLS certificates shared with the SDK and development scripts
├── contract/   # Contract suite (Cargo package tests)
├── postgres/   # PostgreSQL-specific suite (Cargo package tests-postgres)
└── support/    # Shared fixtures (Cargo package mosaicod-test-support)
```

Each suite links its tests into a single binary. Declare every new test file as a module in the suite's `tests/main.rs` so that Cargo compiles it. Keep backend-specific tests in their backend's package.

The `support` crate contains the helpers shared by the suites, including the Flight server, client, and health service fixtures. Enable its `testing` feature only through a test suite's dev-dependencies. The contract-specific helpers are in `contract/tests/helpers/`.

## Running the tests

From `mosaicod/`, run the contract and PostgreSQL-specific integration suites together:

```bash
cargo test -p tests -p tests-postgres --features mosaicod-db/postgres
```

To run only one contract module, filter by its name:

```bash
cargo test -p tests --features mosaicod-db/postgres auth::
```

Select the same backend for both packages. The `mosaicod` binary enables PostgreSQL by default, and `./scripts/tests --mosaicod` from the repository root runs the unit and integration suites. The script checks the compiled integration suites for required tests in their intended packages before running them.
