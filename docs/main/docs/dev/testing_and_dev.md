--- 
title: Testing & Development
position: 2
description: "Development environment setup and contribution procedures for the Mosaico project. Covers local orchestration, database schema migration, and the test suite required before submitting changes."
---

This section outlines the standard procedures for contributing to the project. It covers local environment orchestration, database schema management, and the verification suite required to maintain code quality.

## Branches

`main` is the only long-lived branch. Every change to `mosaicod`, the SDK and the documentation is merged into `main` through a pull request. A pull request is merged into `main` only if the code still builds and all the tests pass. This way, a new release can be created from `main` at any time.

Every other branch is short-lived: it is created from `main`, merged back via pull request and then deleted. To learn how to name a branch, read [Creating a branch](https://github.com/mosaico-labs/mosaico/blob/main/CONTRIBUTING.md#creating-a-branch). To learn what a pull request must include, read [Opening Pull Requests](https://github.com/mosaico-labs/mosaico/blob/main/CONTRIBUTING.md#opening-pull-requests).

## Developing the Daemon

The development lifecycle relies on a containerized infrastructure that includes a preconfigured **PostgreSQL** instance and a **VersityGW** S3 object store.

### Environment Setup

Initialize the required services using the provided docker compose file:

```bash
cd docker/devel
docker compose up -d
```

To configure the application for the development environment, initialize your local `.env` file:

```bash
cd mosaicod
cp env.devel .env
```

This configuration exports the `MOSAICOD_DB_URL`, database credentials, storage backend variables, and the `DATABASE_URL` required for compile-time query verification by [sqlx](https://github.com/launchbadge/sqlx).

### Update sqlx Queries Cache
If you modify SQL queries, you must refresh the offline metadata cache to allow the project to compile. This requires the sqlx command line tool, which can be installed with:

```bash
cargo install sqlx-cli
```

Run the following command to update the cache:

```bash
cd mosaicod/crates/mosaicod-db
cargo sqlx prepare -- --features postgres
```

### Apply Migrations

As detailed in the [Setup](../daemon/install.md) guide, the build process validates queries against the schema. Ensure your local database is synchronized with the latest migrations:

```bash 
cd mosaicod/crates/mosaicod-db
cargo sqlx migrate run
```

### Execution

You can execute the daemon directly from the source tree:

```bash
cd mosaicod
cargo run -- run [OPTIONS]
```

or compiled with:

```bash
cd mosaicod
cargo build --bin mosaicod --profile [PROFILE]
```

The current available prfiles are:

- `debug`: Default profile, optimized for development with debug symbols and no optimizations.
- `release`: Optimized for production, good amount of optimizations, smaller binary size, and few link-time optimizations but with no debug symbols.
- `docker`: As release but without link-time optimizations to reduce the binary size and speed up compilation. 
- `optimized`: Profile with high optimizations, slow to compile but with the best runtime performance. 

### Tests

The daemon tests need a PostgreSQL database. The following command starts a PostgreSQL database in Docker, runs the daemon tests against it, and removes the database when the tests end:

```bash
./scripts/tests --mosaicod
```

### Linting

Before opening a pull request, run the checks listed in [Checks to run locally before opening a PR](https://github.com/mosaico-labs/mosaico/blob/main/CONTRIBUTING.md#checks-to-run-locally-before-opening-a-pr). They are the same checks CI runs.

### Dependency Checks

When a pull request changes a `Cargo.toml` file, `mosaicod/Cargo.lock` or `mosaicod/deny.toml`, CI runs [`cargo deny`](https://embarkstudios.github.io/cargo-deny/) on the whole dependency tree of *mosaicod*, including the crates that other crates pull in. The check fails on the pull request when:

- a dependency has a `*` version requirement
- a crate has a license that `mosaicod/deny.toml` doesn't allow
- a crate comes from a source other than crates.io

Crates that appear in several versions are reported, but they don't fail the check.

To run the same check locally:

```bash
cargo install --locked cargo-deny
cd mosaicod
cargo deny --all-features --locked check bans licenses sources
```

The internal crates are never published (`publish = false` in `[workspace.package]`), so `cargo deny` accepts their path dependencies without a version (`allow-wildcard-paths`). A new crate inherits it with `publish.workspace = true`.

## Developing the Python SDK

The Python SDK lives in `sdk/python`. Its compiled extension module, `mosaicolabs._core`, is built by [maturin](https://www.maturin.rs/) from the PyO3 binding in `sdk/python/rust` and the Rust crates in `sdk/crates`, so building the SDK needs a Rust toolchain. Set up the SDK as described in [Python SDK setup](https://github.com/mosaico-labs/mosaico/blob/main/CONTRIBUTING.md#python-sdk-setup).

Use `uv add PACKAGE` for runtime dependencies, `uv add --dev PACKAGE` for development tools, and `uv lock --upgrade-package PACKAGE` for a targeted update. Commit both `pyproject.toml` and `uv.lock` when changing dependencies. Rust dependencies go in `[workspace.dependencies]` of the Cargo workspace, `sdk/Cargo.toml`, and the crates refer to them with `.workspace = true`: commit `sdk/Cargo.lock` with them. Build distributable packages with `uv build` from `sdk/python`.

The Python documentation has its own environment and lockfile and requires Python 3.11.5 or newer:

```bash
cd docs/py # From the repository root
uv sync --locked
uv run --locked mkdocs build
```

## Developing the Rust SDK

The Rust crates of the SDK (`mosaico-core`, `mosaico-ontology`) and the PyO3 binding form one Cargo workspace, in `sdk/`. Run the checks from there:

```bash
cd sdk # From the repository root
cargo fmt --check
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo test
```

Use plain `cargo fmt`, never `cargo fmt --all`: `--all` also formats the path dependencies of the workspace, such as `mosaicod-proto` in `mosaicod/`.

The end-to-end tests are ignored by default, because they need a running `mosaicod` on `localhost`. Pass its port in `MOSAICO_PORT` to run them too. They write test sequences to that instance, so use a disposable one, such as the [development environment](#development-environment), which listens on port 6276 without API keys or TLS:

```bash
MOSAICO_PORT=6276 cargo test -- --include-ignored
```

`./scripts/tests --full-stack-rust` does the same from the repository root, against a disposable `mosaicod` that it builds and starts with a PostgreSQL database in Docker, as CI does.

## Testing

The project includes a comprehensive suite of unit and integration tests to validate functionality and prevent regressions.

The test suite can be executed with:

```bash
./scripts/tests
```

Use `--help` to see available options.

By default, the Python SDK tests run against the sources. To test a built wheel instead, pass its path with `--wheel`, so the tests import the SDK as users install it:

```bash
uv build --wheel sdk/python
./scripts/tests --sdk-python --wheel sdk/python/dist/mosaicolabs-*.whl
```

If `sdk/python/dist/` holds more than one wheel, pass the path of the one to test instead of the pattern.

A wheel is built for one Python version, so the tests must run on the same version as the build: set `UV_PYTHON` (for example `UV_PYTHON=3.12`) for both commands to pick it. The release workflow builds one wheel per platform and Python version (3.11 to 3.15), and runs the unit and full-stack tests this way on the Linux x86_64 wheels of every release, each on its Python version.

## Development Environment

The project provides a script that generates a disposable development environment. This environment launches a clean `mosaicod` instance without any data, allowing you to test and interact with the daemon without needing to set up your own data.

This is particularly useful when developing client applications or testing the API, as it provides a consistent and isolated environment for experimentation.

The environment can be launched with:

```bash
./scripts/dev_env
```

Use `--help` to see available options.
