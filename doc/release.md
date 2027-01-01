# Release procedure

How the one published Python distribution, `artalized` -- the server, the pipeline engine, the
CLI and the allowlisted first-party packs, built by `platform-dist/` -- is versioned, built and
published, and how an end user installs it without a repository checkout. See
REQ-PLATFORM-029 and
REQ-PLATFORM-071 for the requirements this
operationalizes.

The version scheme (Semantic Versioning, with pre-1.0 semantics) and what each kind of bump means
for the server API, the pack format and the client are in [versioning.md](versioning.md).

The first-party Flutter client is not part of a platform release. It lives in its own
repository under the same license, carries its own version, and is released from that
repository. A platform release neither builds nor links to it.

## Starting a release

Run the workflow [Start a release](../.github/workflows/start-release.yml) from the Actions page of
the repository, on `master`. It chooses the next version from the commits since the last release:

| Commits since the last release | Before 1.0 | From 1.0 on |
|---|---|---|
| a breaking change (`feat!:` or a `BREAKING CHANGE:` footer) | minor | major |
| `feat:` | minor | minor |
| `fix:` or `perf:`, or only an `## Unreleased` changelog section | patch | patch |
| nothing of these | refused | refused |

`bump` overrules that choice. The title of a pull request becomes the commit subject, so the title
decides. The release notes are the `## Unreleased` section of `CHANGELOG.md`; when there is none, the
workflow writes one from the `feat:`, `fix:` and `perf:` subjects. A breaking change is refused until
that section describes it under `### Breaking Changes`.

| `mode` | What it does |
|---|---|
| `preview` | Shows the version, the commits and the release notes. Changes nothing. |
| `test-release` | Pushes only a `vX.Y.ZrcN` tag, which goes to TestPyPI. `master` stays as it is. |
| `release` | Pushes the release commit to `master`, with its `vX.Y.Z` tag. |

The last two need a passed CI run on the commit. The tag starts the release workflow below. For a
release, that workflow first waits about half an hour for CI on the release commit itself, and asks
for the approval only when it passed. Nothing is published before that approval. `python3 scripts/start-release.py --mode preview` shows
the same on your own machine.

### The key that may push to master

`master` takes changes by pull request only, for administrators too. The release commit is the one
exception. The workflow pushes it with a deploy key that is a secret of the environment
`release-start`, and only runs on `master` can use that environment. The key cannot delete `master`
or rewrite its history. The workflow's own `GITHUB_TOKEN` would not do, because a tag pushed with it
starts no other workflow.

## Cutting a release

[Starting a release](#starting-a-release) does steps 1 and 3 for you. By hand, the release commit
reaches `master` through a pull request.

Pushing a `vX.Y.Z` tag produces the release (REQ-PLATFORM-056). Pushing a `vX.Y.ZrcN` tag
(REQ-PLATFORM-079) produces a release candidate that is published to TestPyPI only. These are the
only release tags.

1. **Bump and stamp.** From a clean worktree on the release commit:

   ```bash
   python3 scripts/release.py --version X.Y.Z --stamp-changelog
   python3 scripts/release.py --check
   ```

   This writes the root `VERSION` file and every file derived from it (see
   [versioning.md](versioning.md)), and renames the changelog's `## Unreleased` heading to
   `## X.Y.Z - YYYY-MM-DD`. It refuses, changing nothing, when there is no Unreleased section, when
   X.Y.Z is already stamped, or when X.Y.Z disagrees with `VERSION`.

2. **Rehearse.** Show the tag gate and the stamp with no external side effect:

   ```bash
   python3 scripts/release-platform.py --tag vX.Y.Z --dry-run
   ```

   A tag whose X.Y.Z disagrees with `VERSION` is rejected before anything is built, naming both
   versions. A release candidate tag `vX.Y.ZrcN` is accepted on a commit whose `VERSION` is the
   plain X.Y.Z; only the built distribution is versioned X.Y.ZrcN, and nothing in the tree is
   rewritten to say so. A dry run on a tree whose changelog is not yet stamped stamps it, builds,
   publishes to a loopback substitute, verifies the install, and then reverts the stamp. Without the
   inputs of the overlap check it still runs, and says at the end that the check did not run.

3. **Commit and tag.** Commit the bump and the stamp, merge the pull request, then tag the merged
   commit:

   ```bash
   git commit -sam "chore(release): vX.Y.Z"
   git tag vX.Y.Z && git push origin vX.Y.Z
   ```

4. **The workflow does the rest.** [`.github/workflows/release.yml`](../.github/workflows/release.yml)
   verifies the tag against `VERSION`, every component and the stamped changelog entry
   (`release-platform.py --tag ... --verify-only`) before building anything, builds the
   `artalized` wheel and sdist through `scripts/release-platform.py`, publishes them to PyPI
   (TestPyPI for a release candidate), attaches them and `install.sh` to the GitHub Release for the
   tag (a pre-release for a release candidate), with the stamped changelog section as the release
   notes, then installs the published version from the index and runs the clean-machine check against
   it, failing when either does not pass. It builds no client artifacts. Without the secrets of the
   overlap check it publishes nothing. The workflow never
   pushes to a branch: the stamp lands in the tagged commit, and the workflow only verifies it.

The tag push is the trigger, not the approval. The publish job runs in the GitHub environment
`release`, whose required reviewer approves the run before the job starts; that approval is the one
human approval point for the PyPI and TestPyPI publish and for the GitHub Release, so the tag push
and that approval are the only manual steps. The typed confirmation is skipped only inside the
Actions run of that gated job. GitHub creates an environment that nobody configured without any
protection, so the run first reads the environment's rules through the GitHub API and stops before
building when it cannot confirm a required reviewer. A local `release-platform.py --tag vX.Y.Z`
without `--dry-run` is refused immediately, before any check, build or prompt: only the public
repository `Artalized/artalized`, from its own Actions run, publishes to PyPI or TestPyPI. The name
alone is not enough: the run also asks the GitHub API for the repository's visibility and stops
before building, with nothing published, when it is not public or cannot be read.

### Publishing to PyPI and TestPyPI

The upload is `uv publish` with PyPI trusted publishing: the run mints an OIDC token, so no PyPI
token is stored in any repository, organization or environment secret. One-time setup, done by the
owner outside this repository, on both pypi.org and test.pypi.org:

1. Create the account and add a trusted publisher for the project `artalized`: owner `Artalized`,
   repository `artalized`, workflow `release.yml`, environment `release`. Trusted publishing names
   the calling workflow, so the publisher is registered for `release.yml`.
2. In the repository settings, create the environment `release` and add the required reviewer.

Rehearse before the first real publish. Push a release candidate tag on the commit whose `VERSION`
is the release's X.Y.Z, approve the run, and confirm the post-publish verification passed against
TestPyPI:

```bash
git tag vX.Y.Zrc1 && git push origin vX.Y.Zrc1
```

Only then push the plain `vX.Y.Z` tag. PyPI never accepts a version twice, so a failed or mistaken
release is fixed with a new version, never by re-uploading.

When a run fails after the upload (the index was slow to list the files, or docker or the network
failed), re-run the same tag's workflow. It skips the files already on the index, replaces the assets
of the existing GitHub Release (publishing it if the first run left a draft), and runs the
post-publish checks again. The index step skips a file only when the rebuilt one is identical, which
is why `platform-dist/pyproject.toml` pins its build backend to an exact version. If a rebuild
differs anyway, `uv publish` fails and nothing is overwritten; release a new version.


## Composed operation (recommended)

REQ-PLATFORM-041 composes every step below
into one rehearsable operation, `scripts/release-platform.py`, so cutting a release does not mean
reconstructing the order of the `scripts/release.py` steps from memory each time. This is the
recommended entry point; the sections that follow describe what it does internally, and remain
the way to run one step in isolation (a rebuild without re-verifying, for instance).

```bash
# Prove the whole sequence end to end with zero external side effect: publishes to a
# loopback HTTP package index instead of GitHub Releases, then rehearses the one-command install, install.sh
# and the upgrade against it.
python3 scripts/release-platform.py --version X.Y.Z --dry-run

# The real thing: identical sequence, but the one approval-gated step publishes a real,
# permanent GitHub Release on the existing origin and everything after it verifies
# against that release.
python3 scripts/release-platform.py --version X.Y.Z
```

The untagged real run publishes the GitHub Release only, never to a package index, and refuses to
overwrite an existing release. The release it creates also creates the tag `vX.Y.Z`, which starts the
tag workflow: once approved, that run publishes to PyPI and replaces the release's assets with the
files it uploaded. To release to PyPI, push the tag as described under "Cutting a release"; the
untagged run adds nothing to that.

The sequence: preflight checks that fail loudly before anything is built or published (the
`pyproject.toml` files and pack manifests agree, the working tree is clean, the full local test matrix is green,
`CHANGELOG.md` carries a stamped `## X.Y.Z - YYYY-MM-DD` entry with no `## Unreleased` above it) -> local build of everything the platform ships
(the `artalized` wheel and sdist, and `install.sh`) -> the artifact inspection and the overlap check
on the released tree and on every one of those files -> a single
approval-gated publish step behind `scripts/publish_sinks.py`'s `PublishSink` interface (a
`GitHubReleaseSink` in production, plus a `PackageIndexSink` for PyPI or TestPyPI on a tag run; a
`LocalHttpSink` loopback substitute under `--dry-run`) -> the `verify-published-install.py`
post-publish verification, run against the index or the base URL the sinks just published to. On a
tag run the index is published first, because nothing can undo it, then the GitHub Release.

The inputs of the overlap check are read before the preflight checks, so a real release without them
stops at once. Directly before publishing, every file must still have the SHA-256 it had when it
was checked. A dry run without the inputs continues, and its closing message says that the overlap
check did not run and that a real release refuses to publish without it. A dry run that has the
inputs fails when the check fails.

### The dry run rehearses the one-command install

`LocalHttpSink` serves the published assets on `http://127.0.0.1:<port>/` and lays the `artalized`
wheel and sdist out as a PEP 503 package index under `simple/`. The dry run's post-publish
verification then runs, each in a throwaway HOME and from a directory that is no checkout, with
only HTTP URLs on every install command (`scripts/verify-published-install.py` refuses a local
path):

1. `--phase install`: `uv tool install artalized` from the loopback index -- one isolated
   environment, and `artalized`, `ai`, `artalized-server` and `artalized-engine` each report the
   release version. The installation is kept for step 4.
2. `--phase install --tool-manager pipx`: the same with `pipx install artalized`, run through
   `uvx` when the host has no pipx.
3. `--phase installer`: the published `install.sh`, fetched from the loopback server and run twice
   with no uv on PATH -- it installs uv, installs artalized, registers no service, and the second
   run leaves the installation working.
4. `--phase upgrade`: a rehearsal build at the next patch version (never published anywhere) is
   added to the same index, and `uv tool upgrade artalized` moves all four commands to it.

The index under test is passed with uv's `--index` (searched before the default index) so
`artalized` only ever resolves from it; third-party dependencies come from PyPI. Nothing is
uploaded to PyPI or TestPyPI. A real tag run of a final release installs from PyPI
(`--phase install --index-url https://pypi.org/simple/`), once it lists the new files, and reads the tagged version from `artalized`,
`ai`, `artalized-server` and `artalized-engine`. It then runs the clean-machine check below against
the same index. A release candidate gets the same two checks from a loopback index, as described
below. The Quick start names no version, so on PyPI that check covers the version the index
resolves by default, which is the published one unless the release patches an older line. A real run without a tag has no index and runs
`--phase wheel-url` instead: `uv tool install` of the published wheel's release-asset URL.

TestPyPI is never used as an index for anything but `artalized`. It also holds stray and outdated
uploads of the platform's dependencies, anyone can upload there, and uv takes a package from the
first index that knows its name. A release candidate's wheel and sdist are therefore downloaded from
TestPyPI, checked against the sha256 it lists, and served alone from a loopback index for both
checks, so every dependency comes from PyPI.

### Clean-machine check of the README Quick start

`scripts/check-clean-machine-quickstart.py` proves the README Quick start works on a machine that
has never seen Artalized. It extracts the first shell block under `### Install` and the one under
`### Try it: review your latest change`, and runs them in that order, verbatim, in a fresh `debian:bookworm-slim` container (only curl, git, bubblewrap, python3 and uv; no
checkout is mounted or copied in), installing from a package index served over HTTP. A failing
step fails the check and is named in `clean-machine check FAILED at: <line>`. Like
`verify-published-install.py` it refuses a local path or `file://` index.

The container has no Claude login, so the review that the Quick start ends with stops at its AI step.
The check accepts exactly that failure, and then runs `ai --register noop:test`, a pipeline without an
AI step, in a second repository. That run has to succeed. Any other failure fails the check. To prove the AI step as well, run the first
run example by hand on a machine with a Claude login.

```bash
# The artifacts a dry run built, served as a loopback index.
python3 scripts/check-clean-machine-quickstart.py --dist-dir dist/X.Y.Z
# The version published on PyPI (the default), or on any other HTTP(S) index with --index-url.
python3 scripts/check-clean-machine-quickstart.py
```

With `--dist-dir` the built `artalized` wheel and sdist are laid out as the same PEP 503 index the
dry run's `LocalHttpSink` serves (`publish_sinks.write_simple_index`) and served on `127.0.0.1` by
a separate index-server container. The quick-start container joins that container's network
namespace, so the index is a loopback HTTP index from inside it, and the quick start's own server
on port 8765 never touches the host's port 8765. The block's `uv tool install` reaches
the index through uv's `UV_INDEX`, searched before PyPI, so `artalized` resolves from the index
under test alone while third-party dependencies come from PyPI.

A dry run ends with this check on the files it built, so a Quick start that does not work is found
before anything is uploaded; without docker it skips the check and says so. A real tag run runs it after
the install verification. It needs docker and network access, so a tag
run on a host without docker is refused before anything is built or published. The container runs with `--security-opt seccomp=unconfined`, `--security-opt apparmor=unconfined`
and `--security-opt systempaths=unconfined`, the set that lets bubblewrap create its namespaces
and mount a fresh `/proc` inside it (Docker masks `/proc` paths by default, which makes every
sandboxed node fail with `bwrap: Can't mount proc`; that is a container limit, not a host one).

## Where the distribution is published

The `artalized` wheel and sdist, with `install.sh`, are attached to a tagged
[GitHub Release](https://github.com/Artalized/artalized/releases) on the project's existing
`Artalized/artalized` origin repository, and the same wheel and sdist are published to public
PyPI -- which `uv tool install artalized` and `pipx install artalized` resolve against -- by the
tag-triggered release (REQ-PLATFORM-079). No component distribution
(`artalized-server`, `artalized-pipeline`, `artalized-cli`, `artalized-packs`) is a release
artifact: `scripts/release.py --build` builds only `platform-dist/` and refuses a dist directory
that holds one.

## Coordinated (lockstep) versioning

The root `VERSION` file is the single version source. `server/pyproject.toml`,
`cli/pyproject.toml`, `pipeline/pyproject.toml`, `packs-dist/pyproject.toml`,
`platform-dist/pyproject.toml`, every first-party
`packs/*/manifest.json` always carry the **same** version after
a release -- an operator states the platform version they run without inspecting each package
separately (AC-004). `scripts/release.py` is the only place that performs the bump; never hand-edit
the files independently, or they can drift. `python3 scripts/release.py --check` reports every file
that disagrees with `VERSION`.

```bash
# Refuses to run if the versioned files have already drifted out of sync with each other,
# and validates the version before writing anything.
python3 scripts/release.py --version X.Y.Z
```

## What a release may contain (the pack allowlist guard)

A release contains only the allowlisted packs (REQ-SECURITY-013). These layers keep it
that way, each failing the release rather than warning:

1. **Allowlist at build time.** The `artalized` distribution vendors only the packs named in
   `SHIPPABLE_PACKS` in `packs-dist/hatch_build.py` (`reference`, `noop`, `artalized`), an
   explicit allowlist of pack directory names that `platform-dist/hatch_build.py` reads. A pack is shipped because it is listed, never because it exists under `packs/`, so a
   new pack directory (a generated pack, say) stays out of the
   wheel and the sdist until a maintainer adds it deliberately. A listed name with no pack
   directory fails the build.
2. **Artifact inspection.** After `--build`, `release.inspect_artifacts` opens every built
   wheel and sdist and fails the release when any file belongs to a pack outside
   `SHIPPABLE_PACKS`.
3. **Tagged-tree refusal.** `release.check_tagged_tree` refuses a public release whose tagged
   tree still contains a private pack, so a release cannot be cut from a tree that would
   publish one through the source archive GitHub generates for the tag.
4. **Install verification from the built artifacts.** `scripts/verify-built-install.py` proves
   the built wheels behave as a platform, not only that they are clean:

   ```bash
   python3 scripts/verify-built-install.py --dist-dir dist/X.Y.Z --version X.Y.Z
   ```

   It installs the built `artalized` wheel as one isolated `uv tool` environment (no network, no
   repository checkout needed by the installed platform), starts `artalized-server` on a
   loopback port, lists the available packs through the public WebSocket API, asserts the
   listing equals `SHIPPABLE_PACKS` exactly (an extra or a missing pack fails and is named),
   then registers a throwaway project and runs the script-only `reference:example-merge`
   pipeline on its scripted mock workflow to completion. Everything stays on loopback.
Extending the allowlist is a one-line change to `SHIPPABLE_PACKS`; the inspection, the
verification script and this document then follow it, because each reads the same constant.

## Publishing a version

1. **Bump and build.** From a clean worktree on the release commit:

   ```bash
   python3 scripts/release.py --version X.Y.Z --build
   ```

   This rewrites every versioned `pyproject.toml` and first-party pack manifest, and builds the
   `artalized` wheel + sdist into `dist/X.Y.Z/` (gitignored -- never committed).

2. **Pre-publish smoke check.** `python3 scripts/release-platform.py --version X.Y.Z --dry-run`
   rehearses the install, `install.sh` and the upgrade against a loopback package index (see
   "The dry run rehearses the one-command install" above). Do not proceed to step 3 on a `FAIL`.
   Set the inputs of the overlap check, so that the rehearsal includes it.

   Then verify the built artifacts themselves, without any network:

   ```bash
   python3 scripts/verify-built-install.py --dist-dir dist/X.Y.Z --version X.Y.Z
   ```

   A `PASS` means the installed server lists exactly the `SHIPPABLE_PACKS` packs and a
   reference pipeline runs to completion (see "What a release may contain" above). Do not
   proceed to step 3 on a `FAIL`.

   The dry run also ran the README Quick start verbatim against the same artifacts, served as a
   loopback index in a fresh container (see "Clean-machine check of the README Quick start" above).
   When its closing message says that this check did not run, run it on a machine with docker:

   ```bash
   python3 scripts/check-clean-machine-quickstart.py --dist-dir dist/X.Y.Z
   ```

   Do not proceed to step 3 on a non-zero exit.

3. **Commit the version bump.**

   ```bash
   git add VERSION server/pyproject.toml cli/pyproject.toml pipeline/pyproject.toml \
     packs-dist/pyproject.toml platform-dist/pyproject.toml packs CHANGELOG.md
   git commit -m "chore(release): bump to vX.Y.Z"
   git push
   ```

4. **Publish.** `--print-gh-command` prints (never runs) the exact command for the assets just
   built. It first runs the overlap check on `HEAD` and those assets, and prints no command when an
   input is missing or the check does not pass:

   ```bash
   python3 scripts/release.py --version X.Y.Z --print-gh-command
   ```

   The output names the checked commit. Only the version bump and the changelog stamp may be
   committed on top of it before the release is created. The command first compares the assets with
   their checked SHA-256 values (`sha256sum --check`) and creates the release only when all match;
   after a rebuild, print it again.

   Review the printed command, then run it yourself. This is the one
   step that creates a real, permanent tag and release on the origin repository -- a deliberate
   action a maintainer takes, never something an automated run performs on its own.

5. **Post-publish verification.** Install the real published wheel by its release-asset URL to
   prove the public artifact works end to end:

   ```bash
   python3 scripts/verify-published-install.py --phase wheel-url \
     --source-base-url "https://github.com/Artalized/artalized/releases/download/vX.Y.Z/" \
     --version X.Y.Z
   ```

## Installing a released version (end user, no checkout)

```bash
uv tool install artalized        # or: pipx install artalized
curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh
uv tool upgrade artalized        # later: move everything to the newest version
```

Each installs the whole platform into one isolated environment. The client is not part of it. See
[doc/installation.md](installation.md#installing-a-released-version) for the Python floor and the
`install.sh` options. The `artalized` distribution vendors the allowlisted pack tree into that
environment, where both the engine and the server resolve it with no `--artalized-root` and no
repository present.

## Why the dev-only `[tool.uv.sources]` path override still exists

`server/pyproject.toml` and `cli/pyproject.toml` both still declare
`[tool.uv.sources] artalized-pipeline = { path = "../pipeline", editable = true }`. This is
**uv-only resolver metadata**: hatchling (the build backend) never reads `[tool.uv.sources]`
when producing a wheel, so it has no bearing on any built or published distribution -- it only
affects local `uv sync` / `uv run` dev resolution inside a checkout (server's cross-package
contract tests, and `cli`'s local dev loop against a sibling `pipeline/` checkout,
REQ-PLATFORM-029). Converting it to a uv workspace was tried and rejected (a workspace
shares one venv across every
member, which broke server's subprocess-spawned tests when a sibling component's `uv sync` pruned
its dependencies).
