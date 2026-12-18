# sdk/python/AGENTS.md

Python SDK and CLI. Read the root `AGENTS.md` first. This file adds what is specific to `sdk/python/`.

## Commands

Run from `sdk/python/` and always keep `--locked`. The setup, with the required Python, uv and Rust versions, is in "Python SDK setup" in `CONTRIBUTING.md`, and the checks to run before opening a PR, the same ones CI runs, are in "Checks to run locally before opening a PR" in the same file. CI tests Python 3.11 to 3.15.

The pre-commit hook runs `ruff check --fix` and `ruff format` on every commit. To run only the unit tests, which need no daemon, use `uv run --locked pytest testing -k unit`.

- Unit and integration tests are selected by `-k unit` / `-k integration`, which match the directory names in `testing/`. `testing/` uses no pytest markers, so don't put `unit` or `integration` in the name of a test that belongs to the other suite.
- Integration tests need a running daemon. `scripts/tests` starts one on port **6276**. The SDK and CLI default port is **6726**, so don't confuse the two.
- There is no type checker in CI. The typing style below is enforced in review.
- The benchmarks run only by hand, never in CI or in `scripts/tests`: `testpaths` keeps a bare `pytest` on `testing/`, and `pytest .` fails because `testing/` and `benchmarks/` both define `--host` and `--port`. They need a release build of the daemon with normal logging, not `scripts/dev_env`. Usage is in `benchmarks/conftest.py`.
- Add dependencies with `uv add` (or `uv add --dev`). Leave a comment next to any unusual pin to explain it.

## Layout

- `src/mosaicolabs/`: the SDK.
  - `comm/`: `MosaicoClient`, created only through `MosaicoClient.connect(...)` or `from_env()`.
  - `handlers/`: sequence and topic writers, readers and streamers.
  - `models/`: the ontology (pydantic v2 `Serializable` subclasses).
  - `query/`: query builders and the `.Q` proxy.
  - `ml/`: DataFrame extraction and sync transformers.
  - `bridges/`: ROS, MCAP, ULog, LeRobot.
  - `profiles/`: connection profiles (`~/.mosaico/config.toml`), shared with the CLI.
- `src/mosaicolabs_cli/`: the Typer CLI (`mosaico` command).
- `rust/`: the PyO3 binding, built by maturin into the native module `mosaicolabs._core`.
- `../crates/`: the Rust crates the binding uses (`mosaico-core`, `mosaico-ontology`). `../Cargo.toml` is the Cargo workspace of both crates and the binding. Every public item of the crates needs a `///` doc comment: they set `#![warn(missing_docs)]`, so CI's `cargo clippy -- -D warnings` fails on a missing one. Each module of `mosaico-core` and of the binding starts with a `//!` description, at most two lines long, of what it is for.
- `proto/`: a symlink to the repository's `proto/`, which `pyproject.toml` includes in the sdist so that it can build. Keep it a link, not a copy.
- `LICENSE`: a symlink to the repository's `LICENSE`, which maturin puts in the wheels and the sdist. Keep it a link, not a copy.
- `testing/`: unit and integration tests (`unit/`, `integration/`). **Never** add tests under `src/`.
  - `unit/sdk/proto/`: generated protobuf code, used only by the fake server of the offline tests. Don't edit it, see the root `AGENTS.md`.
- `benchmarks/`: pytest-benchmark benchmarks of the SDK against a running daemon. The read benchmarks write the sequences they need once and leave them on the server, under names starting with `benchmark_`.

## Code style

**Typing.** Use the `typing` module forms:

```python
from typing import Dict, List, Optional, Union

def get_default(self) -> Optional[Profile]: ...
path: Optional[Union[str, os.PathLike[str]]] = None
```

- Never use `X | None`, `A | B` or builtin generics (`dict[...]`, `list[...]`, `tuple[...]`) in new code. Some old files still use them; don't copy them.
- The SDK requires Python 3.11: remove any 3.10 compatibility shim you find (for example, `import tomllib` directly, without a `tomli` fallback).

**Docstrings.** Google style, complete on every public function and method:

```python
def connect(cls, host: str, port: int) -> "MosaicoClient":
    """Open a connection to a mosaicod instance.

    Args:
        host (str): Hostname of the daemon.
        port (int): Port of the daemon.

    Returns:
        MosaicoClient: The connected client.

    Raises:
        ConnectionError: If the daemon cannot be reached.
    """
```

- Types in the docstring match the type hints.
- Cross-references use the mkdocstrings form, e.g. `` [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog] ``.
- A constant's docstring goes right after the constant.
- State scope limits explicitly (for example "single pass" or "whole episodes only").

**Other conventions:**

- Logging: `logger = get_logger(__name__)` from `mosaicolabs.logging_config`. No `print` in the SDK. The CLI prints records with `render` (`utils/output.py`) and messages with `print_message` / `print_warning` (`utils/config.py`), which go to stderr. Its output is ASCII only, styled after the GitHub CLI.
- Errors: a module-level exception hierarchy when callers need to tell errors apart (see `profiles/errors.py`), built-ins otherwise. Chain with `raise ... from e`.
- Value objects are `@dataclass` (often frozen). Ontology and wire models subclass `Serializable`.
- Private helpers start with `_`.
- Internal modules go in `internal/` subpackages.
- Constants are `UPPER_CASE`.
- Every `typer.Typer` of the CLI takes `cls=MosaicoGroup` and every command `cls=MosaicoCommand` (`utils/help.py`), so that help pages share one format.
- CLI flags use dashes, not underscores. Reuse the shared argument types in `mosaicolabs_cli` (`InputFileArg`, `InputDirArg`, ...) instead of redefining them. CLI output must stay machine-parseable.

## Pitfalls

- Don't remove or reorder the side-effect imports in `src/mosaicolabs/__init__.py` (`models.futures`, marked `!!DO NOT REMOVE!!`, and `bridges.ros.data_ontology`, marked `# isort: skip`). They register ontology types.
- Two `Serializable` classes with the same name or `__ontology_tag__` raise `ValueError` at import. Give test ontologies unique names.
- Bridges keep their metadata under a single reserved key (`_mcap_`, `_ros_`, `_lerobot_`, ...).

## Public API and docs

When you add or rename a public symbol:

1. Re-export it in the subpackage `__init__.py` with the explicit form `from .module import Name as Name`.
2. If it is top-level, also import it in `src/mosaicolabs/__init__.py` and add it to `__all__`.
3. Add a `::: mosaicolabs.<path>.<Name>` entry to the matching page in `docs/py/docs/SDK/API_reference/`, and register any new page in the `nav` of `docs/py/mkdocs.yml`.
4. Update the narrative page in `docs/py/docs/SDK/` (and the CLI page in `docs/main/docs/cli/` for CLI changes) when users will notice the change.
5. PR CI builds the API reference, and any warning fails CI, for example a docstring argument without a type. To run the same check before pushing: `cd ../../docs/py && uv sync --locked && uv run --locked mkdocs build --strict`.

Removing or renaming a public API is a breaking change: see "Breaking changes" in the "Use conventional PR titles" section of `CONTRIBUTING.md`.
