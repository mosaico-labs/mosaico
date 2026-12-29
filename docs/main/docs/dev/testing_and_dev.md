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

The release workflow runs the same check on the commit to release, together with the security advisories from the [RustSec advisory database](https://rustsec.org/). If any crate has a known vulnerability, the release stops before the tag. Unmaintained crates, instead, don't block it, since the `cargo-audit` workflow already reports them every week.

Pull requests don't check the advisories. A new advisory concerns a crate that is already in `mosaicod/Cargo.lock`, so it would fail every pull request that changes the file, even one that doesn't touch that crate.

To run the release check locally:

```bash
cd mosaicod
cargo deny --all-features --locked check advisories bans licenses sources
```

If an advisory can't be fixed before the release, add its ID to `ignore` in the `[advisories]` section of `mosaicod/deny.toml`, with a reason that says what the fix is waiting for.

Every crate also inherits Cargo's `unused_dependencies` lint, set to `deny` in the workspace `Cargo.toml`. A dependency that a crate declares but never uses fails the build: remove it, or move it to `[dev-dependencies]` if only tests use it.

### Security Advisories

The `cargo-audit` workflow runs [`cargo audit`](https://github.com/rustsec/rustsec/tree/main/cargo-audit) on `main` every Wednesday at 01:00 UTC. It can also be started manually.

The workflow checks `Cargo.lock`, including the crates that other crates pull in, against the [RustSec advisory database](https://rustsec.org/). GitHub's Dependabot alerts don't cover all of these advisories.

On `main`, the audit opens or updates an issue for each advisory and for each warning, such as an unmaintained or yanked crate, and labels it `security report`. Warnings don't fail the run. When a result is gone, the audit closes its issue, which it finds by a title starting with `RUSTSEC-` or `Crate `, so don't use these prefixes for other issues.

To run the same check locally:

```bash
cargo install --locked cargo-audit
cd mosaicod
cargo audit
```

If an advisory can't be fixed yet, add its ID to `ignore` in `mosaicod/.cargo/audit.toml`, with a comment that says what the fix is waiting for.

### Undefined Behaviour

The `miri` workflow runs the unit tests of *mosaicod* under [Miri](https://github.com/rust-lang/miri) every Thursday at 01:00 UTC. While the tests are running, Miri finds undefined behaviour in our `unsafe` code and in the Rust code of our dependencies. The workflow can also be started manually.

Every run writes its report in the description of the issue titled `Miri Execution Report`, whether the tests pass or fail. The first run opens the issue, and a run reopens it if the issue was closed. The report lists the test targets that failed and shows only the end of the log, because an issue description holds at most 65,536 characters. It links to the full log, which is kept for 14 days as an artifact of the run.

Two kinds of tests cannot run under Miri, so they are ignored under Miri with a short reason:

- Miri interprets the Rust code, so it cannot execute code compiled from C, apart from some functions of the C library that it emulates. For example, Miri cannot execute the HTTP client, since it calls aws-lc, which is written in C. Miri has an experimental `-Zmiri-native-lib` flag that calls a C library directly, but Miri does not check that code.
- sqlx reads the user name with `getpwuid_r` when it parses the database URL, and Miri does not emulate this function. So no `#[sqlx::test]` can run under Miri.

```rust
#[sqlx::test(migrator = "db::testing::MIGRATOR")]
#[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
```

To run the same check locally:

```bash
rustup +nightly component add miri rust-src
cd mosaicod
MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly miri test --workspace --exclude tests --no-fail-fast
```

## Developing the Python SDK

The Python SDK lives in `sdk/python`. Its compiled extension module, `mosaicolabs._core`, is built by [maturin](https://www.maturin.rs/) from the PyO3 binding in `sdk/python/rust` and the Rust crates in `sdk/crates`, so building the SDK needs a Rust toolchain. Set up the SDK as described in [Python SDK setup](https://github.com/mosaico-labs/mosaico/blob/main/CONTRIBUTING.md#python-sdk-setup).

Use `uv add PACKAGE` for runtime dependencies, `uv add --dev PACKAGE` for development tools, and `uv lock --upgrade-package PACKAGE` for a targeted update. Commit both `pyproject.toml` and `uv.lock` when changing dependencies. Rust dependencies go in `[workspace.dependencies]` of the Cargo workspace, `sdk/Cargo.toml`, and the crates refer to them with `.workspace = true`: commit `sdk/Cargo.lock` with them. Build distributable packages with `uv build` from `sdk/python`.

The Python documentation has its own environment and lockfile and requires Python 3.11.5 or newer:

```bash
cd docs/py # From the repository root
uv sync --locked
uv run --locked mkdocs build
```

## Developing the SDK Core (Rust)

The Rust core of the SDK (`mosaico-core`) and the PyO3 binding form one Cargo workspace, in `sdk/`. Run the checks from there:

```bash
cd sdk # From the repository root
cargo +nightly fmt -- --check
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items
cargo test
```

These are the same checks as for `mosaicod`, except that clippy's pedantic lints apply to every crate of the SDK, while `mosaicod` applies them only to the crates listed in its pedantic clippy check. `sdk/Cargo.toml` turns them on and lists the lints the SDK allows, so don't add `-W clippy::pedantic` to the command: it would turn the allowed lints back on. A new crate sets `version.workspace = true` and `[lints] workspace = true`, so that it has the same version as `mosaicod` and the Python SDK and the pedantic lints apply to it. Only the latest stable release of Rust is supported, and CI uses it: update yours with `rustup update stable` before running clippy, because a newer clippy can bring new lints. Format with `cargo +nightly fmt`, because `rustfmt.toml` groups the imports with an option that stable rustfmt ignores. Never add `--all`: it also formats the path dependencies of the workspace, such as `mosaicod-proto` in `mosaicod/`. `cargo doc` fails on any warning, private items included.

The end-to-end tests are ignored by default, because they need a running `mosaicod` on `localhost`. Pass its port in `MOSAICO_PORT` to run them too. They write test sequences to that instance, so use a disposable one, such as the [development environment](#development-environment), which listens on port 6276 without API keys or TLS:

```bash
MOSAICO_PORT=6276 cargo test -- --include-ignored
```

`./scripts/tests --full-stack-sdk-core` does the same from the repository root, against a disposable `mosaicod` that it builds and starts with a PostgreSQL database in Docker, as CI does.

## Testing

The project includes a comprehensive suite of unit and integration tests to validate functionality and prevent regressions.

The test suite can be executed with:

```bash
./scripts/tests
```

Use `--help` to see available options.

The full-stack tests of the Python SDK run against a real `mosaicod`, with four different connections:

| Option | Connection | Tests that run |
|---|---|---|
| `--full-stack` | Plain | All |
| `--full-stack-tls` | TLS | Only the `connection` tests |
| `--full-stack-api-key` | API keys | Only the `connection` tests |
| `--full-stack-gzip` | gzip compression | Only the `connection` tests |

The `connection` tests are the ones marked with `@pytest.mark.connection`. They check what can change with the connection, such as logging in with an API key, or uploading and reading data. The other tests should give the same result on every connection, so by default they run only on the plain one.

When you write a test, add the marker if its result can depend on the connection. For example, a new CLI command that connects to `mosaicod` needs at least one marked test, which checks that the command also works with TLS and API keys.

To run all the tests on every connection, add `--all-connections`. The `--all` option, which is the default, already includes it:

```bash
./scripts/tests --full-stack-python --all-connections
```

By default, the Python SDK tests run against the sources. To test a built wheel instead, pass `--wheel` with the wheel or the folder that holds it, so the tests import the SDK as users install it:

```bash
uv build --wheel sdk/python
./scripts/tests --sdk-python --wheel sdk/python/dist
```

With a folder, the script tests its wheel for the Python version that uv runs the tests with, and stops if the folder holds none or more than one. The tests install the dependencies of the wheel at the versions in `uv.lock`, as the tests on the sources do, so the two runs differ only in how the SDK is built.

A wheel is built for one Python version, so the tests must run on the same version as the build: set `UV_PYTHON` (for example `UV_PYTHON=3.12`) for both commands to pick it. The release workflow builds one wheel per platform and Python version (3.11 to 3.15). It runs the unit tests this way on every wheel, on its platform and Python version, and the full-stack tests on the Linux x86_64 wheels. For the full-stack tests it builds `mosaicod` once and passes it with `--mosaicod-bin`, which runs the tests with a `mosaicod` that is already built instead of building one. The unit tests include `testing/unit/test_package.py`, which checks that the installed console scripts are the ones in `pyproject.toml` and starts each of them with `--help`, so a new console script needs no test of its own. Before the release is published, the workflow also checks that it holds exactly one wheel per platform and Python version and the sdist, all with the version of the release, and that their metadata is valid for PyPI.

The sdist is tested by building a wheel from it on Python 3.11, the oldest version the SDK supports, and running the unit tests on that wheel. This happens on every PR, and in the release workflow on the sdist that it publishes. One Python version is enough, because the sdist is the same file for all of them and the test only checks that it holds everything a build needs.

To run the same check locally, use the commands above with `uv build sdk/python` instead of `uv build --wheel sdk/python`. It builds the sdist and then a wheel from it, as pip does on a platform with no wheel.

CI runs the tests of the Python SDK on these Python versions:

| Tests | On every PR | Every night on `main` and before a release |
|---|---|---|
| Unit tests | 3.11 and 3.15, the oldest and the newest supported versions | 3.11 to 3.15 |
| Full-stack tests | 3.11 | 3.11 to 3.15 |

CI also chooses which full-stack tests to run on each connection:

| Connection | On every PR and push to `main` | Every night on `main` and before a release |
|---|---|---|
| Plain | All the tests | All the tests |
| TLS, API keys and gzip compression | Only the `connection` tests | All the tests |

This keeps PRs fast. If a test without the marker fails only on one of these connections, the nightly run finds it.

## Development Environment

The project provides a script that generates a disposable development environment. This environment launches a clean `mosaicod` instance without any data, allowing you to test and interact with the daemon without needing to set up your own data.

This is particularly useful when developing client applications or testing the API, as it provides a consistent and isolated environment for experimentation.

The environment can be launched with:

```bash
./scripts/dev_env
```

Use `--help` to see available options.
