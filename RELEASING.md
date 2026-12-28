# Releasing

This document describes how a release is cut and published. The release cycle
itself, with releases and security updates, is described in
[`docs/main/docs/dev/release_cycle.md`](docs/main/docs/dev/release_cycle.md).

Two workflows are involved. `release.yml` tests `main`, tags it with a signed
tag and bumps the version. The push of that tag starts `publish.yml`, which
builds every artifact and publishes them only if all of them were built: the
container image on GHCR, the Python SDK on PyPI, the docs online and the GitHub
release. The SDK Core (Rust) is tested with the rest, but not published.

Both workflows run as a dry run when `release.yml` is started with `dry_run`
ticked. Every job runs on the commit to release, but nothing is pushed or
published, so a failure shows up before the tag exists. A release should always
follow a successful dry run.

In the diagrams below, solid arrows follow a successful run and dashed arrows
lead to where a run stops, in red when the run fails. An arrow into a box
starts all the jobs inside it in parallel. The colors mark the kind of each
node:

- blue: what starts the workflow;
- yellow: a check;
- grey: a step;
- green: what gets published;
- red: a failure;
- light grey: a stop that is not a failure.

## `release.yml`: cut a release

```mermaid
flowchart TD
    trigger(["workflow_dispatch<br/>optional dry_run"])

    subgraph prep["#emsp;#emsp;#emsp;#emsp;#emsp;#emsp;prepare"]
        onMain{"Started<br/>from main?"}
        sameVersion{"mosaicod version =<br/>Python SDK version =<br/>SDK Core (Rust) version?"}
        releaseVersion{"Version in the<br/>form 0.N.0?"}
        tagExists{"Tag v0.N.0<br/>already exists?"}
    end

    subgraph tests["#emsp;#emsp;#emsp;#emsp;#emsp;#emsp;tests"]
        mosaicodCi["mosaicod-ci.yml<br/>static analysis,<br/>unit tests"]
        pyCi["py-ci.yml<br/>static analysis,<br/>unit tests,<br/>sdist test"]
        sdkRsCi["sdk-rs-ci.yml<br/>static analysis,<br/>unit tests"]
        ci["ci.yml<br/>full-stack tests,<br/>Python SDK,<br/>SDK Core (Rust)"]
        cargoDeny["cargo-deny.yml<br/>mosaicod dependencies,<br/>security advisories"]
    end

    subgraph tb["#emsp;#emsp;#emsp;#emsp;#emsp;#emsp;tag-and-bump"]
        sign["Sign tag v0.N.0<br/>on the tested commit"]
        signed{"Tag signed with<br/>the release key?"}
        bump["Signed commit on main:<br/>bump to 0.(N+1).0"]
        dryRun{"dry_run<br/>ticked?"}
        push["Push tag and bump<br/>(atomic: both or neither)"]
    end

    allPass{"All pass?"}
    skipped(["Every job skipped"])
    failMismatch(["FAIL: version mismatch"])
    failVersion(["FAIL: not a 0.N.0<br/>version"])
    failExists(["FAIL: tag already exists"])
    failTests(["FAIL: no tag, no bump"])
    failSign(["FAIL: nothing pushed"])
    summary(["Dry run: nothing pushed,<br/>publish.yml in dry run"])
    publish(["The tag push starts<br/>publish.yml"])

    trigger --> onMain
    onMain -. no .-> skipped
    onMain -- yes --> sameVersion
    sameVersion -. no .-> failMismatch
    sameVersion -- yes --> releaseVersion
    releaseVersion -. no .-> failVersion
    releaseVersion -- yes --> tagExists
    tagExists -. yes .-> failExists
    tagExists -- no --> tests
    tests --> allPass
    allPass -. no .-> failTests
    allPass -- yes --> sign
    sign --> signed
    signed -. no .-> failSign
    signed -- yes --> bump
    bump --> dryRun
    dryRun -. yes .-> summary
    dryRun -- no --> push
    push --> publish

    classDef start fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    classDef check fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef step fill:#f1f5f9,stroke:#64748b,color:#0f172a
    classDef done fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef fail fill:#fee2e2,stroke:#dc2626,color:#7f1d1d
    classDef skip fill:#f3f4f6,stroke:#9ca3af,color:#374151
    linkStyle default stroke:#64748b,stroke-width:2px
    linkStyle 3,5,7,10,13 stroke:#dc2626,stroke-width:2px

    class trigger start
    class onMain,sameVersion,releaseVersion,tagExists,allPass,signed,dryRun check
    class mosaicodCi,pyCi,sdkRsCi,ci,cargoDeny,sign,bump,push step
    class publish done
    class failMismatch,failVersion,failExists,failTests,failSign fail
    class skipped,summary skip
```

A maintainer starts the workflow by hand from the Actions tab. Releases are cut
only from `main`, so a run started from another branch skips every job.

1. **prepare** reads the versions of `mosaicod`, of the Python SDK and of the
   SDK Core (Rust). They must be equal, because they are versioned together. The
   version must also be in the form `0.N.0`: this workflow cuts only `0.N.0`
   releases, while security updates are tagged by hand. Finally, the tag
   `v0.N.0` must not exist yet, so the same release can't be cut twice.
2. **Tests.** The checks that run on pull requests also run on the commit to
   release: static analysis and unit tests of `mosaicod` (`mosaicod-ci.yml`),
   of the Python SDK (`py-ci.yml`) and of the SDK Core (`sdk-rs-ci.yml`), the
   full-stack tests of the Python SDK and of the SDK Core (`ci.yml`) and the
   dependency checks of `mosaicod` (`cargo-deny.yml`). Some of these checks
   are stricter than on pull requests:
   - The unit and full-stack tests of the Python SDK run on every supported
     Python version, while pull requests run the unit tests only on the oldest
     and the newest ones, and the full-stack tests only on the oldest
   - The dependency checks also look up the security advisories, and fail if
     any crate has a known vulnerability

   If any check fails, nothing is tagged.
3. **tag-and-bump** signs the tag `v0.N.0` on the tested commit and checks the
   signature against the public release key. Then it bumps the version to
   `0.(N+1).0` in the manifests and in the lock files, with a signed commit on
   the latest `main`. The tag stays on the tested commit, even if `main` moved
   during the tests. The tag and the bump are pushed together in an atomic
   push, so either both land or neither does. With `dry_run` ticked, nothing
   is pushed: the run writes its summary, with the tag and the next version,
   and then calls `publish.yml` in dry run on the tested commit (see [Dry
   run](#dry-run)).

The workflow pushes with a GitHub App instead of `GITHUB_TOKEN`. The App is
allowed to push to the protected `main`, and its pushes trigger other
workflows, while those made with `GITHUB_TOKEN` don't. This way, the tag push
starts `publish.yml`.

## `publish.yml`: build and publish

```mermaid
flowchart TD
    trigger(["Push of a tag v*.*.*<br/>or workflow_dispatch from it"])
    dryTrigger(["Called by release.yml<br/>in dry run"])

    subgraph verify["#emsp;#emsp;#emsp;#emsp;#emsp;#emsp;verify"]
        signed{"Tag signed with<br/>the release key?"}
        versions{"Tag = mosaicod version<br/>= Python SDK version?"}
        highest["Record latest:<br/>is the tag the<br/>highest release?"]
    end

    subgraph build["#emsp;#emsp;#emsp;#emsp;#emsp;#emsp;Phase 1: build"]
        binaries["binaries<br/>Linux amd64, arm64,<br/>macOS arm64<br/>tar.gz + sha256"]
        pythonSdk["python-sdk (py-wheel.yml)<br/>wheels per platform and<br/>Python version, and sdist,<br/>tested on Py 3.11-3.15"]
        docsMain["docs-main<br/>Docusaurus"]
        docsPy["docs-py<br/>MkDocs"]
        container["container<br/>amd64, arm64,<br/>pushed by digest<br/>(only built in dry run)"]
    end

    subgraph pub["#emsp;#emsp;#emsp;#emsp;#emsp;#emsp;Phase 2: publish"]
        pubImage["publish-container<br/>GHCR X.Y.Z, X.Y,<br/>latest if latest"]
        pubPypi["publish-pypi<br/>wheels and sdist<br/>to PyPI, every release"]
        pubDocs["publish-docs<br/>docs online if latest,<br/>else skipped"]
    end

    allBuilt{"All built?"}
    allPublished{"All published?<br/>(PyPI can be skipped<br/>in dry run, docs<br/>if not latest)"}
    ghRelease(["github-release<br/>notes, binaries,<br/>wheels, sdist"])
    failSign(["FAIL: nothing built<br/>or published"])
    failVersion(["FAIL: versions<br/>differ from the tag"])
    failBuild(["FAIL: nothing published"])
    failPublish(["FAIL: no GitHub release"])

    trigger --> signed
    signed -. no .-> failSign
    signed -- yes --> versions
    versions -. no .-> failVersion
    versions -- yes --> highest
    highest --> build
    build --> allBuilt
    allBuilt -. no .-> failBuild
    allBuilt -- yes --> pub
    pub --> allPublished
    allPublished -. no .-> failPublish
    allPublished -- yes --> ghRelease
    dryTrigger -- "tag not created yet,<br/>signature already checked" --> versions

    classDef start fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    classDef check fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef step fill:#f1f5f9,stroke:#64748b,color:#0f172a
    classDef done fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef fail fill:#fee2e2,stroke:#dc2626,color:#7f1d1d
    classDef skip fill:#f3f4f6,stroke:#9ca3af,color:#374151
    linkStyle default stroke:#64748b,stroke-width:2px
    linkStyle 1,3,7,10 stroke:#dc2626,stroke-width:2px

    class trigger,dryTrigger start
    class signed,versions,allBuilt,allPublished check
    class highest,binaries,pythonSdk step
    class docsMain,docsPy,container step
    class pubImage,pubPypi,pubDocs,ghRelease done
    class failSign,failVersion,failBuild,failPublish fail
```

The workflow starts on the push of a release tag. A `0.N.0` release is tagged by
`release.yml`, while a security update is tagged by hand on a temporary branch.
A run can also be started again from the tag with `workflow_dispatch`.

1. **verify** checks that the tag is signed with the release key and that
   `mosaicod` and the Python SDK have the version of the tag. Then it records
   whether the tag is the highest release. This check never fails the run: it
   only decides whether phase 2 replaces the `latest` container tag, the online
   docs and the latest GitHub release.
2. **Phase 1: build.** Every artifact is built in parallel, and nothing is
   public yet:
   - `binaries`: the `mosaicod` binaries for amd64 and arm64 on Linux and for
     arm64 on macOS, as tarballs with their checksums. The macOS one is built by
     `macos-release.yml` (see [macOS runner](#macos-runner));
   - `python-sdk`: the wheels and the sdist, built once by `py-wheel.yml`.
     There is one wheel per platform (Linux x86_64 and aarch64, macOS arm64)
     and Python version (3.11 to 3.15). Every wheel runs the unit tests on its
     platform and Python version, and the Linux x86_64 wheels also run the
     full-stack tests, so the files that get published are the files that were
     tested. The tests install the dependencies at the versions in `uv.lock`,
     as the tests on the sources do, so a dry run and the release test the
     same thing. The unit tests also start every console script of the wheel.
     The sdist is tested by building a wheel from it, as pip does on a
     platform with no wheel, and running the unit tests on it. It carries the
     protobuf schemas through the `sdk/python/proto` link to `proto/`, and the
     wheels and the sdist carry the license through the `sdk/python/LICENSE`
     link to `LICENSE`. Last, the workflow checks that there is exactly one
     wheel per platform and Python version and the sdist, all with the version
     of the release, and that their metadata is valid for PyPI;
   - `docs-main` and `docs-py`: the Docusaurus docs and the MkDocs docs of the
     Python SDK;
   - `container`: one image per platform, pushed to GHCR by digest only.
     Without a tag, nobody sees them yet.

   If any build fails, the run stops and nothing is published.
3. **Phase 2: publish.** These jobs only upload what phase 1 built:
   - `publish-container` joins the two images into a multi-platform image with
     the tags `X.Y.Z` and `X.Y`. Only the highest release also gets `latest`;
   - `publish-pypi` uploads the wheels and the sdist to PyPI. A security
     update of an older release is uploaded too, because pip always installs
     the highest version anyway;
   - `publish-docs` replaces the online docs, only for the highest release. For
     an older release it is skipped.
4. **github-release** runs last, so a release is announced only once it is
   available everywhere. It also runs when `publish-docs` is skipped, but never
   after a failed or cancelled job. It writes the release notes with git-cliff
   and attaches the binaries with their checksums, the wheels and the
   sdist. Only the highest release is marked as the latest GitHub release.

### Dry run

In a dry run, `release.yml` calls `publish.yml` with the tag that it would
push. The tag does not exist yet, so **verify** skips the signature check,
which `release.yml` has just run on the same tag. Phase 1 builds and tests
every artifact as in a release, but the container images are only built and
never pushed to GHCR. Phase 2 checks what it would publish without uploading
anything. `publish-container` computes the image tags and lists them in the run
summary. `publish-docs` runs `aws s3 sync --dryrun`, which checks the R2
credentials and lists the files that would change. `publish-pypi` is skipped,
because PyPI has no dry run, but its files are the ones tested in
phase 1. Finally, `github-release` writes the release notes and collects the
files, then shows them in the run summary instead of creating the release.

If the dry run passes, every step of the release works. The only steps that it
can't check are the uploads themselves to GHCR, PyPI, the docs and the GitHub
release.

A failed publish job can be retried with "Re-run failed jobs", which uploads
the artifacts already built. Starting the workflow again with
`workflow_dispatch` builds every artifact from scratch instead. In both cases,
`publish-pypi` skips the files that are already on PyPI, because a version
uploaded there can never be replaced.

## Setup

`publish-pypi` uploads with [Trusted
Publishing](https://docs.pypi.org/trusted-publishers/), so it needs no API
token. It requires:

- a trusted publisher on the PyPI project `mosaicolabs`, with repository
  `mosaico-labs/mosaico`, workflow `publish.yml` and environment `pypi`;
- a `pypi` environment in the repository settings, with its deployments
  restricted to the release tags (`v*`), so no other ref can publish.

The secrets and variables of the other jobs are listed at the top of
`release.yml` and `publish.yml`.

### macOS runner

The macOS binary and wheels are built and tested by `macos-release.yml` on our
own Mac, the self-hosted runner `runner-osx-27`, so that a release does not
depend on the availability of hosted macOS runners. If the Mac is offline, these
jobs stay in the queue until it comes back, for at most 24 hours.

The Mac is not wiped between jobs, so it must never run the code of a pull
request. Two settings ensure it:

- the runner group `open-release` of the organization accepts only this
  repository and only `macos-release.yml` from `main`. This is why the other
  workflows call it with `@main`, also from a release tag, and why a change to
  it takes effect only once it is merged;
- the jobs of `macos-release.yml` run only when the workflow was started by a
  push or by hand, which needs write access to the repository.
