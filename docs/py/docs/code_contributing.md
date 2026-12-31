# Contributing

If you plan to contribute to the codebase, set up the Git hooks in addition to the standard installation. They check the quality of your code on every commit.

## Prerequisites

* **Python:** Version **3.11** or newer is required.
* **uv:** Version **0.13.1** or newer for package management ([installation guide](https://docs.astral.sh/uv/getting-started/installation/)).
* **Rust:** The latest **stable** release ([installation guide](https://www.rust-lang.org/tools/install)). The Python package includes a compiled extension module, `mosaicolabs._core`, built from the Rust crates of the SDK.

## Development Setup

Clone the repository and navigate to the SDK directory:

```bash
cd mosaico/sdk/python
```

Install the dependencies **and** turn on the Git hooks:

```bash
uv sync --locked && git config core.hooksPath .githooks
```

The first command also compiles the extension module `mosaicolabs._core` with [maturin](https://www.maturin.rs/), from the PyO3 binding in `sdk/python/rust` and the Rust crates in `sdk/crates`; `uv sync` compiles it again when their sources change. The second command tells Git to use the hooks in the `.githooks` folder of the repository, instead of those in `.git/hooks`. From then on, a commit that changes Python files is blocked if [Ruff](https://docs.astral.sh/ruff/) finds a problem.

> **Why this matters:** Without the hooks, you only find out about these problems when CI fails on your Pull Request.

## What the hooks do

When a commit changes Python files, the hook runs two checks on the SDK:

- **Formatting**: the code follows a consistent style
- **Linting**: the code has no common errors, unused imports or style violations

The hook reports the problems without changing your files. The hooks also run the format, lint and documentation checks of the Rust code when you change it.

## Running checks manually

You can run the same checks without committing, from `sdk/python/`:

```bash
uv run --locked --only-group dev ruff format --check .
uv run --locked --only-group dev ruff check .
```

To fix the problems that Ruff can fix by itself:

```bash
uv run --locked --only-group dev ruff check --fix .
uv run --locked --only-group dev ruff format .
```

## Verify the hooks are on

```bash
git config core.hooksPath
```

The command prints `.githooks`. If it prints nothing, run `git config core.hooksPath .githooks`.
