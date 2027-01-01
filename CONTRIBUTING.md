# Contributing to Artalized

Thank you for your interest in Artalized. This guide covers how to build, test and submit a change.

## Where to ask

Questions, ideas and show-and-tell belong in
[GitHub Discussions](https://github.com/Artalized/artalized/discussions). Use issues for
reproducible bugs and concrete feature requests.

## Code of Conduct

Everyone taking part in this project is expected to follow the
[Code of Conduct](CODE_OF_CONDUCT.md).

## Reporting security issues

Never open a public issue for a vulnerability. Follow [SECURITY.md](SECURITY.md) and report it
privately.

## Licensing of contributions

Everything in this repository -- the server, pipeline engine, CLI, pack format, first-party packs,
demo and documentation -- is licensed under the Apache License 2.0 ([LICENSE](LICENSE)), and
contributions are accepted under that license with a DCO sign-off (below). No contributor license
agreement is asked for. The first-party Flutter client is developed in its own repository under the
same license and the same sign-off.

## Building

Prerequisites: Python 3.12.7+, [uv](https://docs.astral.sh/uv/) and bubblewrap (`bwrap`).

Each component has its own environment (the packs are built from `packs-dist/`). Run `uv sync` in the component you are changing:

```bash
cd server && uv sync
cd pipeline && uv sync
cd cli && uv sync
cd packs-dist && uv sync
cd mock && uv sync
```

See [doc/installation.md](doc/installation.md#getting-started) for running the server, and
[doc/test.md](doc/test.md) for the test strategy.

## Testing

Run the tests of every component you touch. CI may not run on your fork, so run them locally
before opening a pull request.

```bash
cd server && uv run pytest
cd pipeline && uv run pytest
cd cli && uv run pytest
cd tests/scripts && uv run pytest
```

Tests that invoke a real AI model cost money per run, so they are skipped unless you set
`ARTALIZED_RUN_REAL_MODEL_E2E=1` (see [doc/test.md](doc/test.md)).

## Submitting a change

Changes land only through a pull request from a fork, for maintainers too. The default branch,
`master`, is protected. Fork the public repository, create a branch in your fork and open the pull
request from there:

1. Make your change, with tests.
2. Write commit messages in conventional form: `<type>(<scope>): <description>`.
3. Sign off every commit (see
   [Developer Certificate of Origin](#developer-certificate-of-origin-dco)).
4. Fill in the pull request template when you open the pull request.

Maintainers merge with a rebase, so keep your commits clean and atomic.

## Developer Certificate of Origin (DCO)

Every commit must carry a `Signed-off-by: Your Name <you@example.com>` line, certifying the
[Developer Certificate of Origin 1.1](https://developercertificate.org). Add it with:

```bash
git commit -s
```

To fix commits that lack it:

```bash
git commit --amend -s              # latest commit
git rebase --signoff master        # every commit on your branch
```

CI runs `scripts/check-dco.py` on every commit a pull request adds and fails when a commit lacks a
sign-off whose email matches its author's. Merge commits and the dependabot and github-actions
bots are exempt. Run the same check before you push:

```bash
scripts/check-dco.py origin/master..HEAD
```

## Maintainers: enabling GitHub Discussions

Turn Discussions on:

```bash
gh api -X PATCH repos/Artalized/artalized -F has_discussions=true
```

Categories cannot be created through the API. In Settings > Discussions create them manually:

- `Q&A` (Question / Answer format)
- `Show and tell` (open-ended)
- `Pack sharing` (open-ended)

Verify:

```bash
gh api graphql -f query='{ repository(owner:"Artalized", name:"artalized") { hasDiscussionsEnabled discussionCategories(first:20){ nodes { name isAnswerable } } } }'
```
