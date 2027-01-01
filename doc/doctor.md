# artalized doctor

`artalized doctor` diagnoses the misconfigurations that most often block a first run: an
unreachable or stale server, an unusable extension sandbox, a missing `python3`, a broken `.artalized/` deployment, a
platform pack source that cannot be found, and agent nodes that cannot authenticate. Each check prints one line, `PASS` or
`FAIL`, and every `FAIL` carries its remedy inline.

## Running it

```bash
artalized doctor [--artalized-root <path>] [--fix]
```

Run it from the workspace (or any directory below it). `--artalized-root` points the
`pack-source` check at a checkout containing a `packs/` directory. `--fix` repairs the
`project-ignore-mode` check only (see below); every other check ignores it, and without it
`doctor` never writes.

| Exit code | Constant | Meaning |
|---|---|---|
| 0 | `EXIT_OK` | Every check passed |
| 1 | `EXIT_RUNTIME` | At least one check failed |

Every check except `server-reachable` works with no server running. The output is human-readable
text only; there is no `--json` mode.

## Checks

Checks are reported in this order.

### server-reachable

Connects to the resolved server URL. PASS: the server answered. FAIL: names the port tried, where
that URL came from, and the connection error. Remedy: start the server (`artalized-server`, or
the demo launcher) or correct the resolved port or its source.

### server-port-match

Compares the resolved server URL's port with the port the running server recorded in
`.artalized/dev.json`. PASS: the ports match, or there is no `dev.json` to compare. FAIL: names
both ports; the correct value is the one in `dev.json`.

### sandbox

Probes the extension sandbox with the engine's own probe: bubblewrap is installed and can build an
unprivileged user namespace. Every `script`, `agent` and `agent_router` node runs
inside it, so without it a pipeline cannot run. PASS: the sandbox is usable; the second line names the
memory limit steps get: none, which is the default, or a limit on the real memory they use or on the
address space of each process
([memory limit](configuration.md#memory-limit)). It is judged for the running server, else for the
installed service, else for the command itself. When a step gets no control group it adds what to change
on the host, for example to run `artalized server install` again; the check still passes. FAIL: prints the
install command for your distribution (detected from `/etc/os-release`; all three of apt, dnf and
pacman when the distribution is unknown), the `sysctl` settings to check when bubblewrap is
installed but the kernel denies user namespaces (`kernel.unprivileged_userns_clone` must be 1 where
present, `user.max_user_namespaces` non-zero), and the `ARTALIZED_SANDBOX=disabled` escape hatch
that runs extensions unconfined (unsafe for any workspace running untrusted packs). It prints the
same text `install.sh` and `artalized-engine check-sandbox` print. Needs no server and no
workspace: with no server running and no server endpoint resolvable, doctor still runs and reports
the unreachable server as a FAIL beside the sandbox line. Re-run `artalized doctor` after installing
bubblewrap to see it turn to PASS.

### system-python

Looks up the `python3` that pipeline steps written in Python run on, in the system folders the sandbox
offers (`/usr/local/bin`, `/usr/bin` and the like). The Python that uv or pipx installed Artalized into
does not count, because the steps cannot reach it. PASS: names the `python3` found. FAIL: prints the
install command for your distribution. `install.sh` and `artalized-engine check-sandbox` print the same
text as a warning. Needs no server and no workspace.

### deployment-state

Classifies `.artalized/` as `missing`, `corrupt` (unreadable `VERSION`, `dependencies.json` or a
pack `manifest.json`), `outdated` (`VERSION` differs from the running Artalized) or `valid`.
PASS: `valid`. FAIL: names the state and the reason. Remedy: run the
`artalized-engine deploy` command it prints to (re)provision `.artalized/`. A project that keeps its
settings outside the repository gets that folder in the command, as `--config-root`.

### declared-packs

Checks that every pack declared in `.artalized/dependencies.json` resolves. A bare-name
declaration is a first-party pack resolved from the platform and is never installed. PASS: all
resolve, or none are declared. FAIL: a declaration cannot be read or resolved (the error is
shown), or packs are missing. Remedy for missing packs:
`artalized-engine install-packs <workspace> --packs <names>`. Presence only; version
compatibility is not checked.

### pack-build-identity

For each resolved pack whose `manifest.json` declares `supported_build_identity`, checks the
build of the generating tool deployed in the workspace against the pack, so a stale pack or a
drifted deployment is reported before a run is refused. It runs directly after `declared-packs`
and prints one line per pack and deployed manifest, the manifest being the one the pack's
pipelines name in `provenance.manifest`. A workspace with no declaring pack, or whose declaring
pack has no pipeline recording a provenance manifest, prints no line. PASS: names the pack, the
declared range and the deployed build. FAIL: the deployed build is outside the declared range,
or the deployed manifest is missing or unreadable (the reason and remedy are the engine's own
startup refusal, taken from its validation), or a pipeline's `provenance.build_identity` ends in
a commit that is not a prefix of the deployed manifest's `build_identity.source_commit`, even
when the build is inside the range (the line names both commits). The commit comparison is the
one rule doctor applies that the engine does not: the engine starts an in-range build at another
commit. Pipelines of a generated pack are exempt, as at startup. The check needs no running
server, never writes and is not repaired by `--fix`.

### pipeline-overlays

Runs directly after `declared-packs`, because an overlay depends on its pack resolving. Checks
every project overlay (REQ-PIPELINE-120) at `.artalized/overlays/<pack>/<pipeline>.yaml`,
located through the same overlays directory the engine reads (so a project-scope config root
outside the workspace is followed), against the pack pipeline it names. It calls the engine's own
overlay validation, loading the pipeline with the overlay step deferred, so doctor carries no
overlay rule of its own and names exactly what the engine's startup refusal would, with no server
and no run. Unlike that refusal, which stops at the first problem, doctor lists every failing
entry of a file.

PASS: one line naming how many overlay files were checked. A workspace with no overlay files
prints no line for this check at all. FAIL, one line per failing overlay file, each naming the
file and every failing entry: a node id the pipeline does not have, a field outside
`mcp_servers`, `instruction_files` and `tools`, an MCP server configured nowhere, `mcp_servers`
or `instruction_files` on a pipeline that runs ambient, a node entry on a node that invokes no AI
tool, an overlay that is not a valid mapping, an overlay whose pipeline fails to load (not
checkable, with the load error), and an overlay whose pack or pipeline no longer resolves in the
workspace (the engine silently never reads one; the finding says whether the pack is not
installed or the pack has no such pipeline). Remedy: edit the overlay to match the pipeline, or
delete it.

An MCP server resolves against the workspace `.mcp.json` and the invoking user's
`~/.claude.json`, exactly as the engine does. A server that runs as a different user (a
registered service) can see a different `~/.claude.json`; doctor reports what the invoking user's
configuration resolves.

### pack-source

Locates the platform pack source and names the layer that resolved it: the vendored copy shipped
with the install, an explicit `--artalized-root`, or a checkout found by walking up from the
installed code. PASS: names the layer and the resolved path. FAIL, not found: lists every
searched location. Remedy: reinstall the artalized distribution with
`uv tool install --reinstall artalized` (see
[installation.md](installation.md#installing-a-released-version)), or pass `--artalized-root` to `artalized doctor` and to
`artalized-engine install-packs`. FAIL, unusable: the given path has no readable `packs/`; point
`--artalized-root` at a directory that does.

### personal-pack-source

Resolves the personal pack source in the server's own order: the `ARTALIZED_PERSONAL_PACK_SOURCE`
environment variable, then `personal_pack_source` in the workspace's `.artalized/server.json`,
then `~/.artalized/packs/`. The line names the resolved directory, where it came from, and the
packs it holds. PASS: the source is usable, including when it is missing or empty. FAIL: a
personal pack is named like a first-party pack, or the source lies inside this workspace (either
would stop the server from starting; the message names both locations), or a personal pack has no
readable `manifest.json` (the server skips it). Remedy: rename the pack, move the source outside
every project, or add the manifest. See [configuration.md](configuration.md#personal-pack-source).

### personal-pack-shadowing

Reports each personal pack that this workspace's own pack hides. A project's authored, referenced
or installed pack of the same name wins for that project, whole-pack. PASS in every case, because
the shadowing is legal; when it exists the line names both the workspace's pack and the personal
pack it hides, so you can tell whether it is intended. Remove the workspace's pack to use the
personal one.

### server-version

Compares the version the running server recorded in `.artalized/dev.json` (with its pid, start
time and install location) against the server version installed on disk. PASS: no `dev.json`, the
recorded server is no longer running, the installed version cannot be determined, or the running
version is current. FAIL, stale: names both versions, the pid and the start time. FAIL, no
version recorded: the running server predates version recording. Remedy for both: run
`artalized server restart` (or stop and re-run `artalized-server` / the demo launcher).

### service-environment

Needs a registered service (`artalized server install`) whose definition records an environment
(systemd and launchd). For every executable and credential that the packs installed in this
workspace declare, it prints one line saying whether the registered service resolves it, against
the environment the service manager gives the server, not doctor's own shell:

- `service-executable-<name>`: each `capabilities.executables` entry of any node, plus `claude` for
  every `agent` node of a pipeline whose `binding_profile` is not `mock`, looked up on the PATH
  recorded in the service definition. FAIL: not found there. Remedy: run `artalized server
  install` from a shell where the executable resolves; an installation that predates PATH
  recording is reported the same way.
- `service-credential-<NAME>`: each `capabilities.credentials` entry, looked up among the names in
  the service's environment file (`~/.artalized/service.env`). A credential the engine can resolve on
  the host (`GH_TOKEN`) also passes when every pack that declares it holds the matching grant, read
  from the server's state database, and the command that supplies it (`gh`) is found on the PATH
  recorded in the service definition; see
  [the github_session grant](configuration.md#the-github_session-grant). FAIL: neither, or the grant
  is held but the command is not found. Remedy: for `GH_TOKEN`, run `artalized pack grant
  --capability github_session --pack <pack>`, or, when `gh` is not found, `artalized server install`
  from a shell where it resolves; for any credential, export it and run `artalized server install
  --credential NAME`.

PASS without further lines: no registered service, a platform whose service records no environment
(the Windows logon task runs with your own), or packs that declare nothing. Offline.

### auth-engine-oauth-session

Gate 1 of agent-node authentication: the engine-wide `sandbox_oauth_session` off switch, read from
the environment variable, `.artalized/server.local.json`, or the built-in default. PASS: granted,
naming the source. FAIL: denied or misconfigured. It is granted unless
somebody denied it. Remedy: unset the environment variable in the server's environment and remove
`"sandbox_oauth_session"` from `.artalized/server.local.json`, or set them to `granted`, and restart
the server.

### auth-pack-oauth-grant

Gate 2: the per-pack `oauth_session` capability grant, read from the server's state database
(opened read-only). PASS: no installed pack needs one (Artalized's own packs and the
project's own pipelines do not), an unqualified grant exists, or every pack from others is granted. FAIL:
a pack needs one and no grant is recorded, the database cannot be read, or the named packs are not granted. Remedy:
`artalized pack grant --capability oauth_session [--pack <name>]`, which needs the server running.

### auth-host-credential

Gate 3: the host Claude credential. It calls the same function the engine calls before it copies
the login into a node (`host_claude_session.ensure_host_session_fresh`), so the two cannot disagree.

- PASS, dedicated token: `CLAUDE_CODE_OAUTH_TOKEN` is set; the file is not read.
- PASS, fresh: the credentials file has more life left than the renewal window; the line names the
  minutes left and the window ("a node would not renew"). Doctor renews only inside the window,
  never outside it.
- PASS, renewed: the file was inside the window and the host `claude` CLI renewed it; the line
  reads "renewed on the host" with the minutes left.
- PASS, unrenewed: the file was inside the window, the host `claude` CLI ran and exited 0 but did
  not refresh, and the login has more than 5 minutes left. The CLI refreshes only within 5 minutes
  of expiry (`CLI_REFRESH_BUFFER_SECONDS`, measured on CLI 2.1.358), so the login is still valid and
  a node runs on the current token without renewing.
- PASS, no readable expiry: the file is present but carries no expiry, which the engine does not
  refuse.
- FAIL, missing: the credentials file does not exist.
- FAIL, not renewable: the renewal command or its lock failed, or the login is expired or within
  5 minutes of expiry and the CLI did not refresh it (for example the login was revoked).

`ARTALIZED_OAUTH_MIN_REMAINING_SECONDS` sets the renewal window (default 1800 seconds). Remedy for
a failure: run `claude` on the host and log in again, or run `claude setup-token` and set
`CLAUDE_CODE_OAUTH_TOKEN` for the server.

### project-ignore-mode

Compares the projects registered `local-exclude` (read from the server's state database,
opened read-only) with git's own view: `.artalized/` must still be ignored in each workspace.
PASS: no such project is registered, or every one still ignores `.artalized/`. FAIL, naming the
project: the `.artalized/` entry is missing from the exclude file git resolves, or the workspace
is missing or not a git repository. The missing-entry detail ends with
`Run `artalized doctor --fix` to restore it.`

`--fix` appends the missing entry (idempotent, other lines preserved) and re-verifies with
`git check-ignore`; a rule such as a negated pattern that still defeats it stays a FAIL. It never
touches `tracked` projects, which are not read for ignore state, and never repairs a missing
workspace. A database without the `ignore_mode` column reads as all `tracked`.

Scope: anonymity covers `.artalized/` only, not files a pack deploys such as `.claude/`.

### config-root

Resolves the project's configuration root: a registration with an external root first, then the
walk-up. The other commands ask the connected server for the registration; `doctor` runs offline,
so it reads it from the state database `dev.json` records, or else `~/.artalized/state.db`. PASS: no project is found for the location, or the root resolves cleanly (the
line names the root and where it came from). FAIL: the project is registered with an external
config root but an in-repo `.artalized/` also holds configuration. The message names both locations;
the registration is authoritative and the in-repo copy is ignored, so remove it or re-register. The
repository's own pipelines (`.artalized/pipelines/` with their `bindings/`, `contracts/` and
`scripts/`) are not ignored and do not count.

`project-ignore-mode` reads only `local-exclude` projects. An `external` project has no
in-repo `.artalized/` to ignore and is never read by that check, and `--fix` never touches it.

### agent-skill

Compares the generated assistant skill (REQ-CLI-032) with the live pipeline catalog. The check asks
the server for the catalog of the project that owns the working directory, computes its fingerprint
(a digest of the catalog facts and of the skill template text) and reads the `<!-- catalog-fingerprint: ... -->` line of `.claude/skills/artalized/SKILL.md`. PASS:
the two fingerprints match, the project has no skill (`artalized skill generate` writes one), the
working directory is not in a registered project, or the server is not reachable (the check is then
not compared; `server-reachable` reports the outage). FAIL, naming the file: the fingerprints differ
(the catalog changed and the file did not follow, the file was written from an earlier template, or the fingerprint comment was changed), or the file
carries no fingerprint. The same rule applies to the supervision skill `.claude/skills/artalized-supervise/SKILL.md`, whose fingerprint covers its own pipeline entry and its own template text. The check compares fingerprints; it does not diff the file's text. The remedy is `artalized skill generate`, which rewrites the file; the server also
rewrites it after every pack install, update and removal and every pipeline or project registration.
See [the assistant skill](configuration.md#assistant-skill-artalized-skill-generate).

## Known limitations

- `server-version` compares distribution versions. An editable checkout whose version stays
  `0.1.0` does not reveal source edits made after the server started.
- Environment-variable gates are evaluated in doctor's own shell. That shell's environment must
  match the server's for the verdict to apply to it.
- A server registered as a service writes no `dev.json`, so `server-version` is not covered there;
  `artalized server status` reports a registered server older than the installed package instead.
- `service-environment` reads the pipeline YAML of the packs installed in the workspace; a
  first-party pack that resolves from the platform install rather than the workspace is not
  scanned.

## Related documentation

- [Installation and deployment](installation.md#installation-and-deployment)
- [troubleshoot.md](troubleshoot.md)
