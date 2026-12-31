# AGENTS.md

Mosaico is a data platform for robotics and Physical AI. This monorepo holds:

| Path | What it is |
|---|---|
| `mosaicod/` | Rust daemon (Cargo workspace). See `mosaicod/AGENTS.md`. |
| `sdk/` | SDK (Cargo workspace). `python/`: Python SDK (`mosaicolabs`) and CLI (`mosaicolabs_cli`, `mosaico` command), with the PyO3 binding that builds `mosaicolabs._core` in `python/rust/`. `crates/`: the Rust crate `mosaico-core`. See `sdk/python/AGENTS.md`. |
| `proto/mosaico/v1/` | Protobuf messages shared by the daemon and the SDK. |
| `docs/main/` | User docs, Docusaurus, published at docs.mosaico.dev. |
| `docs/py/` | Python SDK API reference, MkDocs + mkdocstrings, published at docs.mosaico.dev/python-sdk. |
| `docker/` | `devel/` compose for manual development, `testing/` compose used by the test scripts, `dockerfiles/`. |
| `scripts/` | `tests` (all test suites), `dev_env` (throwaway local daemon), `check_db_boundary.py` (database dependency and feature checks), `check_integration_inventory.py` (compiled integration suite registration), and `test_check_db_boundary.py` (tests for those checks, feature and integration suite declarations and the database test attribute). |
| `.agents/` | User-facing Agent Skills and their evals, for people *using* Mosaico. Not contributor instructions. |

The SDK talks to the daemon over Apache Arrow Flight (gRPC). Control calls are Flight `do_action`, data goes through `do_put` / `do_get`, and the protobuf messages from `proto/` travel inside the Flight fields.

**Read `CONTRIBUTING.md` before making any change.** It defines how a change is proposed and the CLA every contributor must sign before a PR can be merged. Before opening a PR, check that the user's GitHub username is listed in `CONTRIBUTORS.md`. If it isn't, tell them that the PR cannot be merged until they sign the CLA, and point them to the "Contributor License Agreement (CLA)" section of `CONTRIBUTING.md`.

`CONTRIBUTING.md` is the source of truth for how to contribute. The `AGENTS.md` files don't repeat it, and if one of them disagrees with `CONTRIBUTING.md`, `CONTRIBUTING.md` wins.

Contributor docs worth reading before larger changes: `docs/main/docs/dev/testing_and_dev.md`, `docs/main/docs/dev/release_cycle.md`, `RELEASING.md`.

## Commands

The checks to run before opening a PR, the same ones CI runs, are in "Checks to run locally before opening a PR" in `CONTRIBUTING.md`. The Python SDK setup is in "Python SDK setup" in the same file. The daemon setup, tests and docs builds are described in `docs/main/docs/dev/testing_and_dev.md`. Each component's own commands are in its `AGENTS.md`.

What those docs don't say:

- The Docker setups use different ports, so don't mix them. `docker/testing`, used by `scripts/*`, has Postgres on 6543 and 6544 (TLS) and wipes its volumes on exit. `docker/devel`, used with `mosaicod/env.devel`, has Postgres on 5432 and S3 on 7090.
- PR CI builds a docs site only when its files change. The main site is built when `docs/main/` changes. The Python SDK API reference is built when `docs/py/` or `sdk/python/src/` changes, because it is generated from the docstrings. In the API reference build, any warning fails CI.

## Pull Requests and commits

**Read the "Implementing a change" section of `CONTRIBUTING.md` before creating a branch, writing a commit message or opening a PR.** It defines the branch names, the scope of a PR, tests, docs and comments, the environment setup and the checks, draft PRs, the PR description and title format, the CLA, the branch updates and the review cycle.

**Read the "Proposing a change" section of `CONTRIBUTING.md` before opening an RFC, an Issue or a Discussion.** It defines when to open each one, the Issue title and the body for each Issue type.

Every Issue follows one of the forms in `.github/ISSUE_TEMPLATE/`: an Issue that doesn't follow a form is closed automatically. Either give the user a prefilled link to the form and let them submit it, or open the Issue with `gh issue create`. The link names the form file with `template` and fills in the title and each field by its `id`, with URL-encoded values, for example `https://github.com/mosaico-labs/mosaico/issues/new?template=01-bug.yml&title=...&what-happens=...&how-to-reproduce=...`. With `gh issue create`, write the body as the form would: a `### <label>` section for each field, in the form's order, with the chosen **Components** separated by commas, such as `mosaicod, CI`, and only among the choices of that form. The type and the component labels then come from the body.

Never add yourself as a co-author: no `Co-Authored-By` trailer in commits and no "Generated with" line in PRs. Keep commit messages short: a subject line without commas, and a body only when the change needs one.

The PR title is checked by `.github/workflows/pr-title.yml`, and the release notes are generated from the titles by git-cliff with `.github/cliff.toml`. Always open a PR with `.github/pull_request_template.md`: read its opening comment, then fill in its sections as "Write a clear PR description" in `CONTRIBUTING.md` asks.

## Review rules that apply everywhere

These are the points maintainers raise most often in review.

- **Comments: as few as possible.** Unnecessary comments are the most common problem in agent-written PRs. Follow "Keep comments few and self-contained" in `CONTRIBUTING.md`, and before opening a PR remove every comment that only repeats what the code says.
- **Docs are written for people to understand.** Docs, docstrings and comments must help a reader who doesn't know the code: use plain, complete sentences and spell out terms, never cryptic shorthand. Docs and docstrings stay generic and user-facing: don't expose internal details (the database, a specific cloud provider) in user-facing text. Docstrings say what a function takes, returns and raises.
- **Tests:** follow "Tests are part of the change" in `CONTRIBUTING.md`. Reuse the existing fixtures and fakes instead of writing new ones. Prefer tests against a real daemon over mocking private internals. Don't commit third-party binary test data.
- **Fail loudly.** Raise instead of silently falling back, warn when renaming or dropping something, never log secrets (API keys, hook URLs). Write to a temporary file or folder and rename on success. A partial success returns a partial status and a non-zero exit code.
- **Reuse before adding.** Move duplicated helpers to the shared module, respect the layering of crates and packages, use a library's public API rather than its private fields.
- **Keep changes minimal.** Don't add dependencies, manifest entries or config that the change doesn't need.

## Cross-component changes

- **Protobuf:** edit `proto/mosaico/v1/*.proto`. Rust code regenerates at build time (a new `.proto` file must also be listed in `mosaicod/crates/mosaicod-proto/build.rs`). The Python bindings (`sdk/python/testing/unit/sdk/proto/`), used only by the fake server of the offline SDK tests, are committed and must stay importable with the oldest `protobuf` allowed by `sdk/python/pyproject.toml`. Code generated by a recent `protoc` checks the runtime version at import and fails with older `protobuf` releases, and CI does not catch it because it tests against the locked version. Ask before regenerating them with `sdk/python/testing/unit/sdk/proto/compile_protos.sh`.
- **Versions:** `mosaicod/Cargo.toml`, `sdk/Cargo.toml` and `sdk/python/pyproject.toml` always carry the same version, and the release workflow bumps all three.
- **Docs paths:** the skills and evals in `.agents/` cite doc pages by path and line. When you move or rename a doc page, check `.agents/` and run `.agents/evals/mosaico-docs-guide/check_paths.py`.

## Keeping AGENTS.md up to date

After every commit, and after every change to the docs, check that the `AGENTS.md` files are still accurate: this one, `mosaicod/AGENTS.md` and `sdk/python/AGENTS.md`. Look in particular at commands, paths, ports, conventions and CI checks. If the change made any of them wrong or incomplete, update the affected file in the same PR.

## Boundaries

**Never:**

- Bump the version of `mosaicod` or of the SDK.
- Edit a migration that has been released. Add a new one.
- Edit or recreate a `CHANGELOG.md`. Release notes are generated.
- Hand-edit generated code (`sdk/python/testing/unit/sdk/proto/*_pb2.py*`, `mosaicod/crates/mosaicod-db-postgres/.sqlx/`).
- Add anyone to `CONTRIBUTORS.md`. Maintainers do it after the CLA is signed.
- Commit `.env` files or credentials.

**Ask first:**

- Changing `.github/` (workflows, CODEOWNERS, Dependabot) or `docker/`.
- Moving or renaming doc pages.
- Regenerating the Python protobuf bindings (see Cross-component changes).
- Any breaking change (see "Breaking changes" in the "Use conventional PR titles" section of `CONTRIBUTING.md`).
