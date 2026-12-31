# Contributing to Mosaico

Mosaico is free and open-source software, and we welcome contributions. This guide explains how to propose a change, how to implement it and what we need from you before we can merge it.

## Did you find a security vulnerability?

**Please do not report security vulnerabilities through public GitHub Discussions or Issues.** Instead, report them privately via [GitHub Security Advisories](https://github.com/mosaico-labs/mosaico/security/advisories/new). This allows us to assess and address the Issue before it is publicly disclosed.

## Did you find a bug?

If you have found a bug, see [Proposing a change](#proposing-a-change) to decide whether to open an [Issue](https://github.com/mosaico-labs/mosaico/issues/new) or a Pull Request.

## Proposing a change

For most changes, let us know what you'd like to change before you start writing code. This way we can agree on the approach early, avoid two people working on the same thing, and make sure your time is well spent. Depending on the change, you'll open a Pull Request directly, an Issue, an RFC or a Discussion.

If no Issue exists for the change, the change doesn't need an RFC and you are fixing it now, open a Pull Request directly (see [Implementing a change](#implementing-a-change)). The same procedure applies to small changes, such as typos, broken links and dependency updates.

Open an Issue instead when you want to report a problem that you won't fix yourself, or when the work will be done later (see [Opening Issues](#opening-issues)). Anyone can then propose to work on it. If your change needs a design of its own, start from an RFC (see [Opening RFCs](#opening-rfcs)).

If you have a question rather than a change to propose, open a Discussion (see [Opening Discussions](#opening-discussions)).

### Opening Issues

[Open an Issue](https://github.com/mosaico-labs/mosaico/issues/new/choose) with one of the three forms: **Bug report**, **Feature request** or **Task** (see [Choose the kind of Issue](#choose-the-kind-of-issue)). The form sets the Issue type and asks for the fields described in [Describe the real problem](#describe-the-real-problem).

Always open an Issue with one of the forms. If you open it another way, such as with `gh issue create`, give its body the same sections as one of the forms and choose only the **Components** that form offers, otherwise the Issue is closed automatically.

#### Search before opening an Issue

- Check that there isn't already an Issue (open or closed) or a Discussion on the same topic, even if it covers it more broadly or only in part
- If there is, add your information there instead of opening a duplicate

#### One Issue, one problem

- An Issue describes **one** bug, **one** feature or **one** task
- If an Issue involves more than one component, split it into [sub-issues](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/adding-sub-issues), one for each component. An Issue that implements an RFC is split by the parts of the RFC instead (see [Opening RFCs](#opening-rfcs))
- Some changes need an RFC before an Issue can be opened. [Opening RFCs](#opening-rfcs) lists the changes that need one

#### Give it a meaningful title

The title says **what** the problem is, not how you feel about it.

- Be specific and mention the component involved (`mosaicod`, the SDK, the CI, etc.)
- Describe the problem, not the solution you have in mind

Examples:

- ✅ `` `mosaicod` fails when trying to connect to postgres over TLS ``
- ✅ `` `do_put` accepts duplicate field names ``
- ❌ `Upload broken`
- ❌ `Fix the bug in the SDK`

#### Choose the kind of Issue

Every Issue is a bug, a feature or a task, the default [Issue types](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/managing-issue-types) of GitHub. To choose, first ask whether something in Mosaico doesn't work. If so, the Issue is a bug. If not, ask whether users of `mosaicod`, the SDK or the CLI will notice the change. If they will, the Issue is a feature, otherwise it's a task.

- **Bug:** something in Mosaico doesn't work, such as an error, a crash, a wrong result or a feature that stopped working
- **Feature:** a new feature or an improvement that users can notice and use
- **Task:** the work doesn't change the behaviour for users, such as CI, docs, refactoring, tests, dependencies and chores

Some cases that are easy to confuse:

- Mosaico does something different from what the docs say. If the docs are right and Mosaico is wrong, open a bug. If Mosaico is right and the docs are wrong, open a task to fix the docs
- Mosaico works as designed, but you think it should work differently. Open a feature, not a bug, even if the current behaviour looks wrong to you
- Mosaico uses a dependency that needs an update. If the current version breaks something in Mosaico, open a bug. Otherwise, open a task

#### Describe the real problem

The body explains the actual problem and what the Issue is going to solve. Every form guides you through it in two steps:

1. In **Components**, choose the parts of Mosaico the Issue involves, such as `mosaicod`, the SDK or the CLI
2. Fill in the other fields of the form. See below for the fields of each form

Some fields are required, so you can't create the Issue until you fill them in. The others are optional: leave them empty when they don't fit your Issue, such as **Logs** when there is no error message.

**Bug**

- **What happens:** a short description of the bug
- **How to reproduce:** steps and/or a minimal code sample (a failing test is even better)
- **What you expected:** what Mosaico should have done instead, such as the result or the output you expected
- **Logs:** the logs and the errors, pasted as text (optional)
- **Environment:** Mosaico version (shared by `mosaicod` and the SDK), Python version, OS and anything else that matters (only if relevant)
- **Possible fix:** where you think the problem is, or how it could be solved (optional)

**Feature**

- **Use case:** how you would use the feature, and why you need it
- **Proposal:** what the feature should do (an example, such as a code sample or a command, helps)
- **Alternatives:** other solutions you have considered (optional)

**Task**

- **Why:** why the work is needed, and what happens if it isn't done
- **What needs to be done:** the work to do, and the result you expect once it's done

**RFC implementation**

Open the Issue of an approved RFC, and each of its sub-issues, with the form that fits its content, usually **Feature request** or **Task** (see [Choose the kind of Issue](#choose-the-kind-of-issue)). Write what follows in **Proposal** for a feature, or in **What needs to be done** for a task.

That field starts with a link to the RFC, for example:

```markdown
Designed in [RFC 0003](https://github.com/mosaico-labs/rfcs/blob/main/text/0003-my-feature.md).
```

Then describe the work to do. If the Issue has sub-issues, each sub-issue describes the part of the RFC it implements. If it has none, the Issue describes the whole RFC, after the link. In both cases, the description contains:

- **RFC sections:** links to the sections of the RFC that describe this work
- **Plan:** how you will implement this work
- **Implementation Questions:** your answers to the questions in the Implementation Questions section of the RFC that concern this work

> [!TIP]
> Paste logs and errors as text in a code block, not as screenshots: text can be searched and copied.
> Long logs or PoCs go in a collapsible `<details>` block.

#### How Issues are triaged

When a contributor opens an Issue, it gets the `triage` label. This label tells maintainers that nobody has reviewed the Issue yet. A maintainer then analyzes it:

1. Checks that it isn't a duplicate, that it describes the problem well enough to work on it and that its Issue type (Bug, Feature or Task) is right
2. Checks the labels that the Issue got from the **Components** the reporter chose, such as `mosaicod` or `sdk`, and fixes them if they don't match the parts of Mosaico involved
3. Reviews its [Priority field](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/adding-and-managing-issue-fields), which starts at Medium for every Issue opened by a person, and changes it to Urgent, High or Low if needed
4. Removes the `triage` label

During these steps, the maintainer may also:

- Leave a comment on the Issue to ask you for more details, if something is missing or unclear
- Close the Issue if it's a duplicate, or if it's a question that belongs in a [Discussion](#opening-discussions)

Only maintainers set the priority of an Issue, so please don't ask them to raise or change it.

The reports that our scheduled workflows open, such as the security advisories of our dependencies, skip triage: they get the `security report` label instead.

### Opening RFCs

An RFC (Request for Comments) is a high-level design of a change to Mosaico: the problem it solves, how it works, its drawbacks and its open questions. RFCs live in the [`rfcs`](https://github.com/mosaico-labs/rfcs) repository, where anyone can comment on a design until it is approved.

Write an RFC when the design:

- spans several parts of Mosaico at once, such as the SDK, the protocol, `mosaicod`, the store and the database
- changes a single component considerably, such as a new serialization format, a new store layout or a new database schema
- is too long or too complex for a single Issue
- needs several Issues just to explain the idea, even without describing the code

The [RFC process](https://github.com/mosaico-labs/rfcs/blob/main/README.md) explains how to write an RFC and how it is approved.

Once an RFC is approved, anyone can implement it, not only its author:

1. Open an Issue that links the RFC (see [RFC implementation](#describe-the-real-problem))
2. If the RFC has an **Implementation Parts** section, add one sub-issue to the Issue for each part listed in it. If the RFC has no such section, sub-issues are optional. Add them only if smaller pieces would make the work easier
3. Open one Pull Request for each sub-issue. If the Issue has no sub-issues, open a single Pull Request for the whole Issue. To open them, follow [Implementing a change](#implementing-a-change)

> [!IMPORTANT]
> Most changes don't need an RFC, and a bug never does: open an Issue instead.

### Opening Discussions

If you have a question about how to use Mosaico, such as `mosaicod`, the SDK or the CLI, open a [Discussion](https://github.com/mosaico-labs/mosaico/discussions) instead of an Issue. Before opening one, check that the same question hasn't already been asked.

Discussions and Issues serve different purposes:

- A **Discussion** is for questions, Stack Overflow style: how something works, how to use it, whether a behaviour is expected
- An **Issue** describes work that someone has to do, now or later: a bug to fix, a new feature to implement or a task, such as a refactoring or a CI change

We keep them separate so that our backlog holds only work to do:

- **Issues are the backlog.** Each one has an assignee and a priority
- **Discussions stay out of it.** A question needs an answer, not someone assigned to work on it

| | Discussion | Issue |
|---|---|---|
| **Use it when** | you have a question | you report something, or plan work for later |
| **Goal** | get an answer | get the work done |
| **Ends with** | an answer (and maybe an Issue) | a merged PR, or a decision not to do the work |

## Implementing a change

Once you know what to change, it's time to build it! Here you'll find everything you need to go from your first commit to a merged Pull Request: how to get assigned to an Issue, create a branch, write the change, set up your environment and run the checks, open the Pull Request, get it reviewed and sign the CLA.

### Getting assigned to an Issue

If an Issue already exists for the change, get assigned to it before you start:

- Comment on the open, unassigned Issue to let everyone know you want to work on it. The first person to comment gets assigned, and **only** the assignee can open a Pull Request for that Issue
- If the assignee stops working on it, a maintainer unassigns them and the Issue becomes available again
- If **one week** passes after the assignment and the assignee still hasn't opened a Pull Request, a maintainer may assign the Issue to someone else. If the Issue is urgent, a maintainer takes it over. Otherwise, it goes to the first contributor who asked to work on the Issue after the old assignee

If you open a Pull Request to close an Issue you aren't assigned to, a maintainer will close it. The Pull Request will be reopened if and only if the Issue has no assignee and you write a comment on it asking to be assigned.

If you'd like to contribute but don't know where to start, look for Issues labeled [`good first issue`](https://github.com/mosaico-labs/mosaico/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22good%20first%20issue%22).

### Creating a branch

1. **Fork** the repository, if you are an external contributor
2. **Create a branch** from `main`:
   - `issue/<issue-number>` when the change addresses an Issue, e.g. `issue/123` for Issue #123
   - `<github-username>/<short-description>` for a change without an Issue, e.g. `user1/fix-broken-link`
3. **Commit** your changes, with messages that follow the [PR title format](#use-conventional-pr-titles)

### Writing the change

#### Keep changes small and focused

- A PR does **one thing**
- Short PRs get reviewed faster and more carefully
- Split the work into multiple, meaningful commits to guide reviewers through the change

#### Tests are part of the change

Every PR comes with tests. They check that:

- **Normal use works:** the change does its job with typical inputs
- **Edge cases work:** inputs at the limits, such as an empty list, a single element, the largest allowed value or a missing optional field
- **Hidden mistakes are caught:** errors that could slip by unnoticed, such as results in the wrong order, mixed-up units or time zones, or two operations running at the same time
- **Failures are correct:** invalid input or a missing resource makes the code fail with the right error

If a part of the code has already had bugs, add tests that make sure they don't come back. Such a regression test can name the Issue of the bug in a comment, so that whoever reads it later can find the context:

```text
Regression test for #123
```

Keep the tests useful: skip very specific tests that slow down CI without catching a real problem.

#### Docs are part of the change

If the change affects how Mosaico behaves or how it is used, such as an API, a configuration parameter or a CLI command, update the documentation in the same PR.

#### Keep comments few and self-contained

> [!IMPORTANT]
> Most code needs **no comments at all**. Unnecessary comments are one of the most common reasons a PR is sent back, and AI agents tend to add many of them. Before opening the PR, review every comment you added and remove the ones that only repeat what the code already says.

- Comment only when the **why** isn't obvious from the code, and keep it short
- A comment must make sense on its own: no references to Issues, PRs or Discussions, and nothing that only makes sense in the context of the current PR. The only exception is a regression test, which can name the Issue of the bug it covers (see [Tests are part of the change](#tests-are-part-of-the-change))
- No TODOs: open an Issue instead
- No commented-out code: delete code you don't need instead of turning it into a comment

### Setting up your environment

The backend (`mosaicod`), Python SDK (`sdk/python`, with its Rust crates in `sdk/crates`), and documentation (`docs`) each live in their own directory. Before running the checks, set up the components you changed: the Python SDK setup is described below, the `mosaicod` build and setup are in the [official documentation](https://docs.mosaico.dev/daemon), and the documentation builds are in the [development guide](docs/main/docs/dev/testing_and_dev.md).

#### Git hooks

The hooks in `.githooks/` run the format, lint and Rust documentation checks for the components you changed: format and lint when you commit, documentation when you push. Turn them on once per clone, in one of these ways:

- Tell Git to use the folder (recommended). Git then ignores the hooks in `.git/hooks`:

  ```bash
  git config core.hooksPath .githooks
  ```

- Link only the hooks you want, from the repository root. This keeps any other hook you have in `.git/hooks`:

  ```bash
  ln -s ../../.githooks/pre-commit .git/hooks/pre-commit
  ln -s ../../.githooks/pre-push .git/hooks/pre-push
  ```

The format checks and `ruff` only look at what you staged, while clippy and the documentation checks read your working folder, so there changes that you have not staged count too. The hooks only report problems: fix them, stage the changes and commit again. The Python checks need uv, and the Rust checks need the stable and nightly toolchains. To skip the hooks once, add `--no-verify` to `git commit` or `git push`.

#### Python SDK setup

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) 0.13.1 or newer and the latest stable release of [Rust](https://www.rust-lang.org/tools/install), then run from the repository root:

```bash
cd sdk/python
uv sync --locked
```

The SDK supports Python 3.11 or newer. uv creates the local `.venv`, installs the SDK in editable mode, builds its Rust extension with maturin, and includes development tools. Python changes take effect right away; after changing Rust code, rebuild the extension with `uv sync --locked --reinstall-package mosaicolabs`. See the [development guide](docs/main/docs/dev/testing_and_dev.md) for dependency updates.

### Checks to run locally before opening a PR

These are the checks CI runs. Run the ones for the components you changed before opening a PR.

**`mosaicod`**, from `mosaicod/`:

```bash
cargo +nightly fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo clippy -p mosaicod-build -p mosaicod-config -p mosaicod-instance-registry -p mosaicod-os -p mosaicod-store --all-targets --no-deps -- -D warnings -W clippy::pedantic
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items
../scripts/tests --mosaicod
cargo deny --all-features --locked check bans licenses sources
```

- Install `cargo deny` with `cargo install --locked cargo-deny`
- Format with `cargo +nightly fmt`: `rustfmt.toml` groups the imports with an option that stable rustfmt ignores
- The `cargo lint` alias is only a subset of these checks, not a replacement
- `cargo doc` fails on any warning, private items included, so every intra-doc link must resolve

**Python SDK and CLI**, from `sdk/python/`:

```bash
uv run --locked --only-group dev ruff format --check .
uv run --locked --only-group dev ruff check .
../../scripts/tests --sdk-python
```

**SDK Core (Rust)**, from `sdk/`:

```bash
cargo +nightly fmt -- --check
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --document-private-items
../scripts/tests --sdk-core
```

- Format with `cargo +nightly fmt`: `rustfmt.toml` groups the imports with an option that stable rustfmt ignores
- Never add `--all`: it also formats `mosaicod-proto`, a path dependency in `mosaicod/`
- Don't add `-W clippy::pedantic`: `sdk/Cargo.toml` already turns on the pedantic lints, and the flag would turn the lints it allows back on
- Only the latest stable release of Rust is supported, and CI uses it: update yours with `rustup update stable` before running clippy, because a newer clippy can bring new lints
- A new crate sets `version.workspace = true` and `[lints] workspace = true`, so that it has the same version as `mosaicod` and the Python SDK and the pedantic lints apply to it
- `cargo doc` fails on any warning, private items included, so every intra-doc link must resolve

**Both components together**, from the repository root, when a change touches how the SDK and `mosaicod` talk to each other:

```bash
./scripts/tests --full-stack-all
```

Run `./scripts/tests --help` for the other test suites.

### Opening Pull Requests

1. **Push** the branch, to your fork if you made one, and open a **Pull Request** against `main`. If it addresses an Issue, write `Close #<issue-number>` in its description, e.g. `Close #123`
2. Ensure all automated checks pass before requesting a review. See [Checks to run locally before opening a PR](#checks-to-run-locally-before-opening-a-pr) to run them locally

> [!NOTE]
> If you are a first-time contributor, meaning that none of your Pull Requests has been merged into Mosaico yet, none of the automated checks start on their own. GitHub marks them as awaiting approval, and they start only after a maintainer reviews your changes and clicks the **Approve Workflow** button. After your first Pull Request is merged, your next Pull Requests no longer need this approval: their checks start as soon as you open or update them.

#### Draft or ready?

A PR that is still a work in progress is opened as a draft. Mark it as ready for review when the whole change is complete.

If the PR needs the contribution of members working on different components (e.g. `mosaicod` and `sdk-py`), list in the description the parts already done, so they can be reviewed.

The author owns the draft and is responsible for it:

- Point out in the PR what is keeping it blocked (open problems, pending decisions, dependencies, etc.)
- Don't leave it hanging forever: move it forward, or close it if it's no longer relevant

#### Write a clear PR description

The reviewer shouldn't have to guess the intent.

- **Title:** what changes, following the [PR title format](#use-conventional-pr-titles)
- **Body:** fills in the sections of the [PR template](.github/pull_request_template.md)

Keep the body short: a sentence or two per section, only what a reviewer needs to know. Leave out what is already visible in the diff, such as file lists or the commit messages. Under "Are these changes tested?", say what you ran and what you could not verify. Delete the sections about user-facing changes and documentation updates when they don't apply.

If an AI agent worked on the PR and you are not yet listed in [CONTRIBUTORS.md](CONTRIBUTORS.md), state in the body what it was used for (for example: writing the implementation, writing tests, drafting docs, reviewing). One short, factual line is enough.

PRs are squash-merged with the title alone: the title becomes the commit on `main` and a line of the release notes, while the body stays only in the PR. When a later push changes the substance of the PR (scope, approach, user-facing behaviour, breaking or not), update the title and the body too, so both describe what is actually merged.

#### Use conventional PR titles

The title follows the format `type(scope): description`.

**Type:** what kind of change the PR makes.

| Type       | Use it when the PR                                                                              |
| ---------- | ----------------------------------------------------------------------------------------------- |
| `feat`     | adds new functionality, or changes how existing functionality behaves for users                 |
| `fix`      | fixes a bug                                                                                     |
| `refactor` | restructures code without changing its behaviour                                                |
| `perf`     | makes the code faster or lighter without changing its behaviour                                 |
| `test`     | adds, updates or removes tests, without changing the code under test                            |
| `docs`     | adds, updates or removes documentation, docstrings or comments                                  |
| `build`    | changes how `mosaicod` is compiled or how the Python SDK is packaged, without changing the code |
| `ci`       | changes the CI workflows in `.github/`                                                          |
| `chore`    | does maintenance that fits none of the types above, such as a dependency update                 |

A PR that fixes a bug or adds a feature includes its tests and docs, and still uses `fix` or `feat`: `test` and `docs` are for PRs that change only tests or only docs.

**Scope:** the component the PR touches, or `deps` for dependency updates.

| Scope        | Use it for                            |
| ------------ | ------------------------------------- |
| `mosaicod`   | Backend                               |
| `sdk-py`     | Python SDK                            |
| `sdk-rs`     | SDK Core (Rust)                       |
| `cli`        | Command-line tool (`mosaicolabs_cli`) |
| `docs`       | Documentation site (`docs/` folder)   |
| `docker`     | Docker setup (`docker/` folder)       |
| `deps`       | Dependency updates, in any component  |

**Required scope:** the scope is required for `feat`, `fix`, `refactor`, `perf` and `test`. `docs`, `chore`, `ci` and `build` may omit it, since they often touch the whole repository rather than a single component. Add the scope when the change is limited to one or a few components, except for dependency updates (see below).

`docs` can be both a type and a scope, with different meanings:

- **`docs` without scope:** content changes not tied to a single component, e.g. `docs: add contributing page`
- **`docs(<component>)`:** content changes limited to one component, e.g. `docs(mosaicod): fix typo in the API reference`
- **`<type>(docs)`:** changes to how the documentation site is built, not to its pages, e.g. `build(docs): build the Python API reference with MkDocs`

If the PR touches more than one component, list all the scopes separated by commas, except for dependency updates.

**Dependency updates:** a PR that only updates dependencies uses the `deps` scope alone, without the component:

- `chore(deps)` for the dependencies of `mosaicod`, the SDKs, the docs and the Docker setup, e.g. `chore(deps): bump tokio`
- `ci(deps)` for the GitHub Actions used by the CI, e.g. `ci(deps): bump actions/checkout`

**Description:** starts with a lowercase letter, uses the imperative mood ("add", not "added") and doesn't end with a period. Keep it around 60 characters and put code identifiers in backticks.

**Breaking changes:** add `!` before the colon, e.g. `feat(mosaicod)!: remove the legacy upload endpoint`. What counts as breaking is defined in the [release cycle documentation](https://docs.mosaico.dev/dev/release_cycle).

Examples:

- `feat(mosaicod): add retry on upload failure`
- `fix(sdk-py): handle empty response`
- `feat(mosaicod, sdk-py): expose dataset metadata`
- `ci: validate PR title`
- `build(mosaicod): optimize release builds for size`
- `chore: clean up the development scripts`
- `chore(deps): bump tokio`

### Getting your PR reviewed

#### Contributor License Agreement (CLA)

After your first Pull Request to Mosaico has been reviewed, you must sign our Contributor License Agreement (CLA). Send an email to [opensource@mosaico.dev](mailto:opensource@mosaico.dev) to start and complete the signing process. If you don't sign it, we cannot merge your Pull Request and it will be closed.

By submitting a Pull Request, you also declare that it does not include code (or comments) copied from proprietary sources or from open-source projects with incompatible licenses.

Once you have signed, a maintainer adds your GitHub username to [CONTRIBUTORS.md](CONTRIBUTORS.md). Since `main` has most likely moved on in the meantime, you will probably need to [rebase your Pull Request](#keep-your-branch-up-to-date) before it can be merged. Rebasing also runs the CLA check again.

#### Keep your branch up to date

Update your branch by rebasing it on `main`, never by merging `main` into it.

#### Address the review and ask for a new one

The author, not the reviewer, resolves the comments of a review:

1. Update the PR to address each comment, or reply explaining why you disagree
2. Click **Resolve conversation** on each comment you have addressed
3. Once all comments are addressed, click **Re-request review** next to the reviewer's name to start a new review cycle

> [!IMPORTANT]
> Don't wait for the reviewer to notice your changes: a new review cycle starts **only** when you click **Re-request review**.

#### Final review

The last review of a Pull Request is done by [@cabba](https://github.com/cabba) or [@fdicorato](https://github.com/fdicorato), who decide whether to merge the Pull Request or not. When a Pull Request is ready for this review, it gets the `last review` label. This happens when:

- Another reviewer has approved the Pull Request
- One of them is the only reviewer

#### Stale Pull Requests

A Pull Request that hasn't been updated for a week is marked as stale. So that its changes don't get stuck, a maintainer can then take it over:

- If its author hasn't signed the CLA, the maintainer always supersedes it with a new Pull Request
- If its author has signed the CLA, the maintainer completes it by pushing the missing changes to its branch, if the author left **Allow edits by maintainers** checked on the Pull Request. Otherwise, or when the change is needed quickly, the maintainer supersedes it with a new Pull Request

When the new Pull Request is merged, the maintainer closes the one it supersedes.
