# Development environment

How to work on Artalized itself. Running it as a user is covered in
[installation.md](installation.md).

Lint, format and type-check commands per component are in
[doc/test.md](test.md#static-analysis-gate-req-ci-002).

Development uses one **unified per-worktree venv** with the whole Artalized stack — CLI, engine, server, pack content, mock agent, and
catalog — each editable-installed from that worktree's own source. Local edits are picked up on the next
invocation, with no reinstall and no `uv run` prefix.

```bash
# 1. Create .venv and install the Artalized stack into it (idempotent). Also probes the
#    bubblewrap prerequisite, warns if it is missing, and installs a shell
#    hook that auto-activates .venv on cd.
./scripts/dev-setup.sh

# 2. Activate it — all seven console scripts are now on PATH
source .venv/bin/activate
ai --help
artalized --help
artalized-engine --help
```

Run `./scripts/dev-setup.sh` once per worktree, and again only when a package's own dependencies
change. Another tool may create the same
`.venv` first; the script removes nothing that is installed there.

**Start the server from the dev worktree you are working in.** That launch is what fixes which
framework build runs — the server executes this worktree's server source and shells out to this
worktree's `artalized-engine` (both live in the same activated venv). It is invisible to
connecting clients:

```bash
./scripts/start-server.sh          # or: python -m artalized_server
```

Each package keeps its own `pyproject.toml` and `uv.lock`, so an isolated per-package test run
is scoped to that package's directory — as CI does it:

```bash
cd server && uv sync && uv run pytest        # or: uv run --project server pytest
```

The repository root has no `pyproject.toml`, so `uv run pytest server/tests` from the root has
no project to resolve against. Repo-level release and packaging tests live in `tests/scripts/`.

## Installing a local checkout as a real deployment

The unified venv above is the day-to-day dev loop. Sometimes you instead want the console
scripts installed exactly as an end user would get them — via `uv tool install`, isolated from
any project venv, without touching this checkout's `pyproject.toml` files. `uv tool install` and
`--with` both accept local directory paths, so the same pattern from
[Installing a released version](installation.md#installing-a-released-version) works verbatim with paths in
place of release-asset URLs — no published artifacts, no loopback server, no version bump:

```bash
uv tool install --no-sources ./server --with ./pipeline --with ./packs-dist
uv tool install --no-sources ./pipeline --with ./packs-dist
uv tool install --no-sources ./cli --with ./pipeline --with ./packs-dist
```

`--no-sources` is required, not a refinement. Installing from a directory makes uv honor that
project's `[tool.uv.sources]` table, whose entries are dev-only overrides that resolve the
sibling packages **editable** against this checkout. An editable `artalized-packs` breaks the
install outright: the pack tree is vendored into the package directory at build time, so the
checkout copy carries no `packs/`, `artalized_packs.pack_source()` returns `None`, and the
server falls back to resolving its pack source from the current working directory — failing at
project load with `artalized-root has no packs/ directory: <wherever the server was launched>`.
With `--no-sources`, the paths passed on the command line supply the same packages as ordinary
built wheels, exactly as a release install would.

This puts `artalized-server`, `artalized-mcp-server`, `artalized-engine`, `artalized`, and `ai`
on `PATH` (`~/.local/bin` by default), each built into its own isolated tool venv from this
checkout's current source. That install is a snapshot: unlike the unified dev venv, it does not
pick up later edits to this checkout. Re-run the same three commands after changing code — uv
rebuilds each local path dependency on every run, the sibling `packs/` tree included, so
`--reinstall` is only needed to force an otherwise-unchanged tool venv to be rebuilt from
scratch. Remove with `uv tool uninstall artalized-cli artalized-pipeline artalized-server`.
