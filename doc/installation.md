# Installing and running Artalized

This page takes you from a clean machine to a first pipeline run, then holds the installation and
deployment reference: the published distribution, installing and verifying a release, running the
server, upgrading, and cutting a release. The same quick start is in the
[README](../README.md#quick-start), which is the short introduction; this page is the full
reference.

## Getting started

### Quick start

One command installs the whole platform -- the server, the pipeline engine and the CLI -- from
the one `artalized` package published on [PyPI](https://pypi.org/project/artalized/). To work on
Artalized itself, use the [checkout path](#from-a-checkout-fallback) below.

You need [uv](https://docs.astral.sh/uv/), git, bubblewrap and the `python3` of your distribution: no
checkout and no Flutter SDK.

```bash
# Install the platform (server, pipeline engine and CLI) as one package. uv fetches
# a Python for it when your system has none from 3.12.7 on, as on Debian 12 and Ubuntu 24.04.
uv tool install artalized
# Put the installed commands on PATH for this shell (`uv tool update-shell` makes it permanent).
export PATH="$HOME/.local/bin:$PATH"
# Check that it is there.
artalized --version
```

That is the whole installation. Start the server with `artalized-server`, from your home directory:
started inside a repository it picks its own port.

For a first run, follow the [tutorial](https://artalized.com/tutorial), which uses a practice repository,
or [review your latest change](../README.md#try-it-review-your-latest-change) in a repository of your own.
Pipelines with an AI step need a signed-in [Claude Code](https://code.claude.com/docs/en/overview) and
[the OAuth-session credential grant](configuration.md#the-oauth-session-credential-grant), or an
`ANTHROPIC_API_KEY` in the server's environment. To check an install without any AI, run
`ai --register noop:test` in a repository you have not registered yet.

Without uv, the installer installs uv first and then Artalized:

```bash
curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh
```

The installer ends by checking the extension sandbox and the system's `python3`, and warns, with the
install command for your distribution, when one is missing. See
[Sandbox prerequisite](#sandbox-prerequisite) and [System Python](#system-python). The server
runs in the foreground of the shell that started it; to start it at every login instead, see
[Running the server as a managed service](#running-the-server-as-a-managed-service). Details of
the one `artalized` package and the installer's options are under
[Installing a released version](#installing-a-released-version).

### Sandbox prerequisite

Every `script`, `agent` and `agent_router` node, plus any script a pack
contributes, runs inside a bubblewrap sandbox. A host without `bwrap`, or with a kernel that
denies unprivileged user namespaces, cannot run a pipeline. Installing the platform still
succeeds on such a host; the installer only warns.

```bash
sudo apt install bubblewrap      # Debian / Ubuntu
sudo dnf install bubblewrap      # Fedora / RHEL
sudo pacman -S bubblewrap        # Arch
```

If bubblewrap is installed and the sandbox is still unusable, the kernel is most likely denying
user namespaces: `sysctl kernel.unprivileged_userns_clone` must be 1 where it exists, and
`sysctl user.max_user_namespaces` must be non-zero.

Check the host at any time, with no server running, with `artalized doctor` (its `sandbox` line is
`PASS` or `FAIL` with the remedy for your distribution, see
[doctor](doctor.md#sandbox)) or `artalized-engine check-sandbox`. Hosts that cannot provide user
namespaces can set `ARTALIZED_SANDBOX=disabled` to run extensions unconfined, which is unsafe for
any workspace running untrusted packs; see
[configuration](configuration.md#extension-sandbox).

Artalized itself runs on Python 3.12.7 or newer; `uv` fetches one when the machine's own is older.

### System Python

Pipeline steps written in Python run on the `python3` in the system's own folders, such as
`/usr/bin/python3`, and not on the Python that `uv` fetched for Artalized. Most distributions include
one; a minimal image often does not, and such a step then fails with
`/usr/bin/env: 'python3': No such file or directory`. `artalized doctor` reports it on its
`system-python` line.

```bash
sudo apt install python3         # Debian / Ubuntu
sudo dnf install python3         # Fedora / RHEL
sudo pacman -S python            # Arch
```

### From a checkout (fallback)

Working from a checkout is the path for developing Artalized itself.

### Prerequisites

- **Python 3.12.7+** (the engine, server, mock and catalog need 3.11+; the CLI needs 3.12.7+).
- **[uv](https://docs.astral.sh/uv/)**.
- **bubblewrap** (`bwrap`) and a kernel permitting unprivileged user namespaces, as described
  under [Sandbox prerequisite](#sandbox-prerequisite). Verify the host from a checkout with
  `./scripts/check-sandbox.py`.

- **Flutter SDK**, only if you want to run the UI client from source.

### Start the server

```bash
./scripts/start-server.sh
```

`start-server.sh` runs the server from this worktree's unified dev venv, wiring the venv
automatically on first launch (see [Development environment](development.md)). It
also tees output to `.artalized/server.log`, truncated on every start.

The server picks an OS-assigned port on first start and records it — along with the state DB
and workspace paths — in `.artalized/dev.json`, which is how the CLI and UI discover it. Watch
the startup line for the URL:

```text
Artalized server running on ws://127.0.0.1:<port>
```

### Prepare a workspace and install packs

A *workspace* is a target project directory holding an `.artalized/` folder.

```bash
artalized-engine deploy <workspace>          # create or refresh .artalized/
artalized-engine install-packs <workspace>   # install packs declared in .artalized/dependencies.json
```

First-party packs (everything under `packs/`) resolve directly from the running platform and
are never copied into the workspace — declare them in `.artalized/dependencies.json` and do not
name them on `--packs`. Third-party packs are fetched into `.artalized/packs-fetched/`;
`.artalized/packs/` is the workspace's own authored namespace, which install and prune never
touch. A pack developed in its own repository can instead be *referenced*: a `packs` entry with a
`checkout` path is read in place from that local checkout and `install-packs` never fetches or
copies it (see [Referencing a pack by path](#referencing-a-pack-by-path)).

#### Declaring where a third-party pack comes from

A `packs` entry is either a bare name — a first-party pack, resolved from the platform —
or an object naming an *origin* the engine fetches from (or, with a `checkout` path, a pack
[referenced by path](#referencing-a-pack-by-path)). Nothing is looked up in a central index:
a pack is reachable only because the declaration says where it lives, so a pack developed and
released in its own repository installs without ever being vendored into the core tree.

```jsonc
{
  "packs": [
    "reference",                                  // first-party: resolved, never fetched
    {                                             // artifact origin: .tar.gz over HTTPS
      "name": "acme-qa",
      "origin": "https://example.com/acme-qa-1.2.0.tar.gz",
      "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    },
    {                                             // git origin: cloned at a pinned commit
      "name": "acme-deploy",
      "git": "https://example.com/acme/deploy-pack.git",
      "ref": "9f8e7d6c5b4a39281706f5e4d3c2b1a09f8e7d6c"
    }
  ]
}
```

Both origins are content-pinned and both speak HTTPS only. An artifact declares a mandatory
`sha256` over the fetched bytes, verified before anything is unpacked, so a swapped, truncated or
tampered archive fails closed. A git origin's `ref` must be a full 40-character commit SHA — the
commit is itself the content address, so no separate digest is declared. `http://` and `file://`
are refused (the first delivers a pack in cleartext, the second would turn an origin into a read
of an arbitrary host path), as is the scp-style `user@host:path` remote. A git origin is cloned
inside the extension sandbox under the pack-fetch deadline and the CPU and memory limits the operator set,
and the staged clone is measured against the same extracted-size limit an artifact's expansion
gets.

#### Released packs: git-ops and github-ops

git-ops and github-ops are not bundled with the platform. Each is developed in its own public
repository, [Artalized/git-ops](https://github.com/Artalized/git-ops) and
[Artalized/github-ops](https://github.com/Artalized/github-ops), and every tagged release attaches
`<pack>-<version>.tar.gz` plus `<pack>-<version>.declaration.json`: a ready-to-copy `packs` entry
(`name`, HTTPS `origin`, `sha256`, `publisher`, `signature`) signed with the Artalized publisher
key over that origin and digest. To use one, run these commands in your repository, with the server
running:

```bash
# 1. Register the repository with Artalized. Skip this line if you did that before, for example with
#    `ai --register`.
artalized project add

# 2. Trust the Artalized publisher key in this project.
cat > "$(artalized project root)/trusted-publishers.json" <<'EOF'
{
  "version": 1,
  "publishers": {
    "artalized": {
      "name": "Artalized",
      "public_key": "ed25519:3vWMoiJD/Myt62mpFIuiBxyAkkWevVcnigIIzdTEMuQ="
    }
  }
}
EOF

# 3. Install the release and register its pipelines.
artalized pack add https://github.com/Artalized/git-ops/releases/download/v0.1.0/git-ops-0.1.0.declaration.json
```

Its AI steps use this machine's Claude Code login without a further command, because Artalized signed
the release.

If the project already has a `trusted-publishers.json`, add the `artalized` entry to it by hand
instead of running step 2, which replaces the file.

Now `ai commit` runs `git-ops:commit`. `artalized pack add` checks the digest and the signature
before anything is unpacked and prints `signature of artalized verified`. A pack that it refuses is
not declared and not installed.

For a workspace that keeps its `.artalized` folder in the repository, for example in CI, write the
same trust file there, add the declaration to the `packs` list of `.artalized/dependencies.json`,
and run `artalized-engine install-packs <workspace>`. That prepares the files without a server, so it
registers nothing; it reports the verified signature:

```text
git-ops: publisher: Artalized (artalized), signature verified
```

Each released manifest declares the `supported_artalized_version` range it supports; an install on
a platform outside it is refused by the same gate every pack install passes.

#### Referencing a pack by path

A pack developed in its own repository can be used while it is edited, with no copy: add a
`packs` entry carrying `name`, `git` (the repository URL), `ref` (a full 40-character commit
SHA the workspace is tested against) and `checkout` (the local path of the repository root,
absolute or relative to the workspace). The `checkout` key is what marks the entry as referenced
rather than fetched.

```jsonc
{
  "packs": [
    {                                             // referenced: read in place, never copied
      "name": "acme-ops",
      "git": "https://github.com/acme/acme-ops.git",
      "ref": "9f8e7d6c5b4a39281706f5e4d3c2b1a09f8e7d6c",
      "checkout": "../acme-ops"
    }
  ]
}
```

The engine and the server read the pack straight from the checkout, so an edit there takes
effect on the next run. A missing checkout stops startup with the repository URL and the
`git clone` command; a checkout at another revision only warns. `scripts/checkout-referenced-packs.py`
checks every referenced repository out at its pinned revision (CI and `scripts/dev-setup.sh` both
run it). Precedence, the sandbox grant and the override variable are described in
[doc/design.md](design.md).

#### Register the project so its pipelines are runnable

`deploy` and `install-packs` above prepare the workspace **on disk**. They do not tell the
running server the project exists, and a pipeline the server has never seen cannot be run. Two
further things have to happen:

1. **Add the project**, by the workspace path — the same path passed to `deploy`.
2. **Install its packs through the server.** This is a distinct step from the engine's
   `install-packs`: the server walks each installed pack's own `pipelines/` directory and
   registers every pipeline it ships. Nothing enumerates them by name, so a pack that gains or
   drops a pipeline is reflected with no further action. Re-installing reconciles rather than
   duplicating — a pipeline the pack still ships keeps its registration identity, one it has
   dropped stops being listed, and a pipeline that fails validation is reported and skipped
   while the rest of its pack registers.

Pipelines a project owns directly (under `.artalized/pipelines/`, outside any pack) are
registered individually rather than by pack.

The UI client is one path. The CLI is the other: `artalized project add [<path>]` registers the
git toplevel of `<path>` (default: the current directory) with its configuration kept outside the
repository, under `~/.artalized/projects/<slug>-<hash>/`, and writes nothing into the repository.
It refuses a path that is not inside a git repository. Running `ai <name>` inside an unregistered
git repository offers the same registration on a terminal (it names the repository and the packs it
would install, and asks first), and installs the pack named by `<pack>:<pipeline>`; scripts and CI
pass `--register` to opt in, and otherwise get `error[no_project]`. See
[doc/configuration.md](configuration.md#registering-a-repository-from-the-cli). `demo/register.sh`
scripts the same WebSocket verbs (`add_project`, `install_packs`) for headless use.

### Run something

```bash
artalized run <pipeline>              # blocks until the run ends
artalized run <pipeline> --detach     # submits it and returns; re-attach later
artalized runs attach <run-id>        # block on a run that is already going
artalized runs status <run-id>        # inspect without blocking
artalized doctor                      # diagnose server, deployment, pack source, and agent auth (doc/doctor.md)
```

Running `artalized` with no subcommand prints the help, the same text as `artalized --help`.

A pipeline that commits into a repository requiring signed commits (`commit.gpgsign=true`) needs
its pack to hold the `git_signing` capability first, for example
`artalized pack grant --capability git_signing --pack git-ops`. See
[troubleshooting](troubleshoot.md#a-pipeline-stops-at-a-commit-in-a-repository-that-requires-signed-commits).

### The end-to-end demo

[demo/](../demo/README.md) is the canonical walkthrough and the primary manual testing surface,
documented in full in [doc/demo.md](demo.md). The demo runs without the
[UI client](#the-ui-client):

```bash
./demo/launch.sh --no-auth --no-flutter   # start the server and register the demo project
./demo/run-tests.sh --no-auth             # run the demo scenarios against that server
```

No-auth mode registers the project without the session token that the client writes to the keyring
at login. It binds loopback only and is for local use, never for production.

To use the client as well, run it from a checkout:

```bash
git clone https://github.com/Artalized/artalized-ui.git ../artalized-ui
cd ../artalized-ui
flutter run -d linux --release
```

On the same computer the client signs in without a Google account.

---

## Installation and deployment

### Deployment model

Artalized deploys as ordinary Python console scripts installed as isolated tools — no container
image, and no service registration is required to run it. Installing requires only Python and
`uv` (or `pipx`): no checkout, no manual virtualenv management. Registering the server as a
managed user service (systemd user unit / launchd / Task Scheduler) is available and optional —
see [Running the server as a managed service](#running-the-server-as-a-managed-service).

### The published distribution

A release publishes **one** Python distribution, `artalized`, as a wheel and an sdist. It holds
the server, the pipeline engine and the CLI, plus the first-party packs named on the build
allowlist (`reference`, `noop` and `artalized`), so the three can never be installed at
different versions. Its version is the **coordinated lockstep version** the first-party pack
manifests share, so one number describes the whole platform.

| Console script | What it is |
|---|---|
| `artalized-server` | The server |
| `artalized-mcp-server` | The MCP tool server agent nodes talk to |
| `artalized-engine` | The pipeline engine |
| `artalized` | The local admin CLI |
| `ai` | Shorthand for `artalized run` |

The component projects in the repository (`server/`, `pipeline/`, `cli/`, `packs-dist/`) exist
for development and independent testing; none of them is a release artifact. `artalized-mock-agent`
(dev and mock runs only) and `artalized-catalog` (run from a checkout) are not part of the
install.

Every tagged release publishes the wheel and the sdist to [PyPI](https://pypi.org/project/artalized/),
which `uv tool install artalized` and `pipx install artalized` resolve against, and attaches the
wheel, the sdist and `install.sh` to the tagged
[GitHub Release](https://github.com/Artalized/artalized/releases) on this repository. A release
candidate (`X.Y.ZrcN`) is published to TestPyPI only; it is not an install source for users.

### Installing a released version

Any one of these installs the whole platform into one isolated environment and puts
`artalized`, `ai`, `artalized-server` and `artalized-engine` on PATH:

```bash
uv tool install artalized        # uv 0.7 or newer
pipx install artalized           # when pipx runs on Python 3.12.7 or newer
curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh
```

The distribution needs Python 3.12.7 or newer, and its tests pass on 3.12 to 3.15. uv takes a Python
that fits, and downloads one when your system has none. A uv older than 0.7 can stop with
`No solution found when resolving dependencies` on a system with an older Python, such as Debian 12
and Ubuntu 24.04: update uv, or name the version with `uv tool install --python "~=3.12.7" artalized`.
`install.sh` always takes Python 3.12, and an upgrade keeps it.

`install.sh` installs uv first when it is missing, then runs `uv tool install --upgrade
artalized`, so running it again upgrades an existing installation and leaves it working. It
accepts:

| Option | Effect |
|---|---|
| `--register-service` | Also registers the server as a user service, through `artalized server install`. Without it nothing is registered. An already registered service that runs or has failed is restarted through `artalized server restart` so it runs the new version (see [Upgrades](#upgrades-and-the-registered-service)) |
| `--version X.Y.Z` (or `ARTALIZED_VERSION`) | Installs exactly that version instead of the latest |
| `ARTALIZED_INDEX_URL` | A package index holding `artalized`, searched before the default index; third-party dependencies still come from the default index |
| `ARTALIZED_UV_INSTALLER_URL` | Where to fetch the uv installer (default `https://astral.sh/uv/install.sh`) |

To pass options through the pipe, use `sh -s --`:

```bash
curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh -s -- --register-service
```

Installing this way gives a checkout-free machine the allowlisted first-party packs (`artalized`,
`noop`, `reference`) with nothing further to configure. Every other pack installs per workspace
through its `.artalized/dependencies.json` entry; for `git-ops` and `github-ops`, that entry is
the signed block their releases publish (see
[Released packs](#released-packs-git-ops-and-github-ops)).
`--artalized-root` and `ARTALIZED_PACK_SOURCE` remain available to override the shipped source
and point at a checkout's `packs/` instead.

### Verifying an installation

Run `artalized doctor` after installing. It checks the server, the extension sandbox, the
`.artalized/` deployment, the platform pack source and agent-node authentication, and prints a
remedy for every failure.
See [doc/doctor.md](doctor.md) for each check and verdict.

Maintainers verify the Quick start itself, in a fresh container with no checkout, installing from
a package index served over HTTP (PyPI, or the release dry run's loopback index), with
`scripts/check-clean-machine-quickstart.py`; see
[release.md](release.md#clean-machine-check-of-the-readme-quick-start).

### Running the server

```bash
artalized-server [flags]        # installed console script
python -m artalized_server       # equivalent
```

| Flag | Default | Notes |
|---|---|---|
| `--host` | `127.0.0.1` | Overrides `host` in `server.json` |
| `--port` | from `dev.json`, else `8765` | Transient; not written back |
| `--db` | `~/.artalized/state.db` | SQLite state; one server at a time, a second one on the same file refuses to start |
| `--config-dir` | walk up from cwd | Anchor for locating `.artalized/` |
| `--hitl-interval` | `1` second | HITL poll interval |
| `--owner-email`, `--owner-subject` | unset | Ownership for non-loopback callers |
| `--allowed-accounts-file` | unset | The accounts that may sign in besides the owner, one email per line |
| `--no-auth` | auth required | Refuses to bind a non-loopback host. Never use in production |
| `--artalized-root` | the shipped pack source | Overrides which `packs/` tree is used; falls back to cwd in a checkout |
| `--reload` | off | Development only |
| `--restart-on-upgrade` | off | Restart onto the installed version once it differs and no pipeline is running; the registered service passes it |

### Running the server as a managed service

By default the server only runs while `artalized-server` is running in a foreground terminal —
nothing auto-starts it. `artalized server install` registers it as an always-on user service
instead, so it starts at login/boot and restarts after a crash, up to 5 consecutive failed
starts, after which it stays stopped rather than looping forever. The service manager is chosen
automatically per platform (`systemd --user` on Linux, `launchd` on macOS, Task Scheduler on
Windows), with no manual unit or plist file to write:

```bash
artalized server install      # register the service and start it
artalized server status       # whether it's installed and running, after a failed start why, and whether a newer version is available
artalized server logs         # recent output; --lines N to change how many
artalized server uninstall    # remove the registered service
artalized server restart      # restart the server (prompts if pipelines are active; --yes to skip), or start the stopped registered service
```

A service that gave up after repeated failed starts is not restarted automatically: `artalized
server status` prints `Failed: ...` and `Last error: ...` (for a server installed without its
engine, the `ModuleNotFoundError` line). Fix the cause, then run `artalized server install` or
`artalized server restart` to clear the failure state and start the service again.

For the registered service, `artalized server restart` has the service manager replace the server
process (on systemd it reloads the unit first, so a changed environment drop-in takes effect), then
waits up to 30 seconds for the new process to answer and prints the old and the new pid. A server
started by hand is re-executed in place (same pid) and confirmed by its later start time. If no
restarted server answers in time, the command exits non-zero without printing a success message.

When no server answers and the registered service is stopped or has failed, `artalized server
restart` starts it, waits in the same way and prints the pid of the new process. It does not do so
while an upgrade of the server is in progress. A stopped service is started only when the command
addresses it: in a workspace whose `.artalized/dev.json` names another server, or with
`ARTALIZED_SERVER_URL` set to one, the command reports the connection error, and `artalized
--registered server restart` starts the service. Without a registered service it also reports the
connection error: start a server that you run by hand yourself.

Registration is optional — the plain `artalized-server` console-script invocation above keeps
working unregistered, whether or not the service is also registered.

#### The registered service runs like the foreground server

A systemd user unit or launchd agent starts the server without your login shell, so `~/.local/bin`
(where Claude Code installs `claude`) and credentials exported in a shell profile would be missing.
`artalized server install` therefore records them in the service definition:

- **PATH.** The PATH of the shell you run `install` in is written into the unit
  (`Environment="PATH=..."`) or plist (`EnvironmentVariables`), so an executable the foreground
  server resolves resolves identically after a reboot. Empty and relative entries are dropped.
  Re-run `install` from a shell with the PATH you want when it changes.
- **Credentials.** `artalized server install --credential GH_TOKEN` (repeatable) reads the value
  from the install shell, which must have it set, and writes it to `~/.artalized/service.env`, mode
  0600 (rewritten to 0600 when found wider). The unit, plist and task definition only reference
  that file; the install output names it. Credentials named on an earlier install stay in the file,
  and a changed value restarts the service. The engine's capability policy still decides which
  credentials reach a node.
- **Windows.** The Task Scheduler backend is unchanged: a logon task runs with your own
  environment.

`artalized server install` refuses, naming the reason, to register an executable that lives in a
temporary or cache environment: the uv cache (`UV_CACHE_DIR`, else the platform's `uv` cache, which
is where `uvx` runs from), a `pipx run` cache, or the system temporary directory. Install it
permanently first (`uv tool install artalized`).

`artalized doctor` reports, per declared executable and credential, whether the registered service
resolves it ([service-environment](doctor.md#service-environment)).

#### Upgrades and the registered service

Replacing the installed files does not replace the running process, and reinstalling an unchanged
service definition restarts nothing, so an upgrade is picked up as follows:

- `install.sh` (a repeat run) restarts an already registered service through `artalized server
  restart`, which prompts when pipelines are running. Piped to `sh`, where it cannot ask, it
  reports the restart as not done and leaves the server to the rule below. A service that you
  stopped stays stopped; one that failed is started on the new version.
- After `uv tool upgrade artalized`, which runs no artalized code, the registered server notices
  that the installed version differs from the one it started with and re-executes itself onto the
  new version once no pipeline is running (it checks every minute and never interrupts a run). The
  systemd unit and launchd agent start the server with `--restart-on-upgrade` for this.
- `artalized server status` prints a line when the running server is older than the installed
  package.

#### Newer versions in `artalized server status`

After the state of the service, `artalized server status` shows whether a newer server version is
available, which public API major it serves, and the commands that upgrade the server by hand:

```text
Server version 0.1.0 (uv-tool).
Newest server version: 0.2.0 (public API major 2).
The client cannot upgrade it: this server does not run as the registered service.
To upgrade it by hand:
  uv tool install --upgrade artalized
  artalized server restart
```

It works while the server is stopped. Without a registered service it describes the server of the
workspace you run it in. The check asks the package index the server was installed from and
artalized.com, waits a few seconds at most, and never changes the exit code: when it fails, the
output says `Update check unavailable` and why. [`update_check`](configuration.md#update-check-update_check)
switches it off.

The output also shows an upgrade that is in progress and how the last one ended. When an upgrade
failed and the previous version could not be put back either, it shows both errors and the commands
that repair the server.

#### Upgrading the server from the client

**Check for updates** in the client's settings shows the running and the newest version of the
client and of the server, and whether the newest two work together. It installs a newer client
first. After that the owner can upgrade the server from the same dialog when all of this holds:

- the server runs as the registered service;
- it was installed from a package index with uv, pipx or `install.sh`;
- the public API major of the new version is known, and the running client uses the same one.

Otherwise the dialog says why not and shows the commands to run by hand, the same ones that
`artalized server status` prints. A server released before this feature cannot answer the check;
upgrade it once by hand.

When runs are active, the dialog names them and asks for confirmation, because the restart
interrupts them. The upgrade then installs the new version, restarts the service and waits up to two
minutes for the new version to answer. The connection drops at the restart. On Windows the service
stops before the install, so the server is away for longer. The upgrade on Windows has only been
tested with stand-ins for the service manager, not yet on a Windows machine. Until the attempt has ended, the server
[starts no new run](server-websocket-api.md#runs-during-an-upgrade).

When the install fails or the new version does not answer in time, the previous version is
installed again and the service restarted on it. What stays after such a rollback:

- **State**: the state database is kept, with every recorded run and with any columns the new
  version added. No older copy is restored.
- **Installation**: it is fixed to the previous version, so `uv tool upgrade artalized` no longer
  moves it. A later upgrade from the dialog, or with the command that `artalized server status`
  prints, does.
- **Result**: the dialog and `artalized server status` show why the upgrade failed until the next
  attempt.

See [troubleshooting](troubleshoot.md#a-server-upgrade-from-the-client-failed) when an upgrade fails.

### Configuration files

| Path | Owner | Purpose |
|---|---|---|
| `.artalized/server.json` | Operator, hand-authored | `host`, `hitl_interval`, `allowed_accounts`, `allowed_origins`, `additional_google_client_ids`, `owner_email`, `owner_subject`, `no_auth`, `auth_mode`, `registration_policy`, `registration_allowlist`. Unknown keys are a hard error |
| `.artalized/dev.json` | Server-generated | Port, state DB path, workspace path, log path — the discovery surface for CLI and UI |
| `.artalized/config.json` | Project, committed | Model aliases, pipeline name aliases, `cli.default_run_mode` |
| `.artalized/llm_model_mapping.json` | Project, committed, optional | Per-alias override of the engine's platform default model ids |
| `.artalized/dependencies.json` | Project, committed | `packs` declarations: bare, origin-fetched or `checkout`-referenced |
| `~/.artalized/config.toml` | Per-user | `[server] url`, `[cli] default_run_mode` |

Model aliases live in two files that must be kept in sync; a missing engine mapping is fatal at
pipeline registration. Key environment variables are `ARTALIZED_AUTH_MODE`,
`ARTALIZED_SERVER_URL`, `ARTALIZED_PACK_SOURCE`, and the `ARTALIZED_SANDBOX*` family. See
[doc/configuration.md](configuration.md) for every setting and its precedence.

### The UI client

The Flutter client has the same license. It is developed in its own repository,
[Artalized/artalized-ui](https://github.com/Artalized/artalized-ui), and there is no ready-made download yet.
The platform does not need it: the server runs pipelines on its own, and the
`artalized` CLI registers projects, runs pipelines and follows their runs.

The client reports its own version and the public add-on API major on the login screen, so
client and server compatibility is checkable before signing in.

The Linux client finds a server on the same machine and signs in by itself, without a Google account,
unless that server has remote access on. For a server on another machine it signs in with Google.

The [client's README](https://github.com/Artalized/artalized-ui#build-it) has the steps to build it, to add
it to the menu of your desktop, and to set up the Google sign-in. It needs the Flutter SDK.

### Upgrading and rolling back

- **Platform**: one command moves the server, the engine and the CLI to the newest version
  together. Then restart the server:

  | Installed with | Upgrade | Go back to a version |
  |---|---|---|
  | uv or `install.sh` | `uv tool install --upgrade artalized` | `uv tool install --force artalized==X.Y.Z` |
  | pipx | `pipx install --force artalized` | `pipx install --force artalized==X.Y.Z` |
  | a checkout | update the checkout | check out the older revision |

  ```bash
  artalized server restart
  ```

  `artalized server restart` also starts a registered service that is stopped. Start a stopped server
  that you run by hand yourself. On Windows, stop the server before the install, because Windows
  cannot replace the files of a running program: `schtasks /end /tn ArtalizedServer` stops the
  registered service.

  When a newer version is available, `artalized server status` prints the upgrade command for your
  installation, with its package index, Python version and extra packages. The upgrade commands above
  also move an installation that is fixed to one version, which `uv tool upgrade artalized` does not.
  The owner can also [upgrade from the client](#upgrading-the-server-from-the-client).

  Confirm with `--version` on any of `artalized`, `ai`, `artalized-server` and `artalized-engine`;
  the lockstep version covers all of them. The server extends its state database itself when a new
  version starts, and going back keeps that database. `CHANGELOG.md` carries explicit `Manual:`
  lines for breaking changes.
- **Packs**: repoint the `dependencies.json` entry at the new archive and digest, then
  `artalized-engine install-packs <workspace> --packs <name>`. A breaking pack update is
  refused before any byte is written and names every affected node; `--allow-breaking-update`
  overrides it for that pack. Roll back by repointing the declaration and re-installing.
- **Workspace templates**: `artalized-engine deploy <workspace>` is idempotent and overwrites
  only generated files.

### Add-ons

Deploying a third-party add-on is a separate concern from deploying the platform: a pack, a
client application, and an operator-created admission converge independently. See
[doc/addon-deployment.md](addon-deployment.md), which is explicit about which steps work
today.

```bash
artalized addon install <name> --manifest <manifest.json> --output <profile.json>
```

### Cutting a release (maintainers)

```bash
python3 scripts/release-platform.py --version X.Y.Z --dry-run
python3 scripts/release-platform.py --version X.Y.Z
```

The composed operation runs preflight checks, builds every distribution, gates the single
irreversible publish step behind an explicit confirmation, and verifies the published install.
`--dry-run` proves the whole sequence against a loopback HTTP substitute with zero external
side effect. Full procedure: [doc/release.md](release.md).
