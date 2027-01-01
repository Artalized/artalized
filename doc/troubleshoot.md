# Troubleshooting

Common environment and tooling problems, with the symptom you will actually see
and the fix. For how the test suites are organized, see [test.md](test.md). Problems with building,
testing or driving the Flutter client are documented in the client repository's own
`doc/troubleshoot.md`.

---

## An agent node fails with a missing Claude login before it starts

### Symptom

A new run stops right away with `assistant login missing: AI step '<step>' has no Claude login to use, so
no step was started`. The engine checks this before the first step of every new run, wherever the run
was started: from the client, the command line or a schedule. The message ends with the command that
fixes it. After that command, `artalized runs continue <run>` starts the run again.

Artalized's own packs and the project's own pipelines need no approval for the login. A pack from others
is stopped earlier, before a run exists, with `pack_permissions_missing`: the client and the terminal
then ask the owner for [everything the pack needs](configuration.md#the-permissions-of-a-pack).

The check at the start leaves out a step that its `when:` condition already rules out and a step that
brings its own API key. It checks that a login exists and is allowed, not that it is still valid. So a
login that is no longer valid, and a grant withdrawn while the run was going, show up at the step:

A `claude`-backed `agent` or `agent_router` node fails immediately, before the CLI
produces any output. The error names the `oauth_session` pack capability, and
`sandbox.grant_oauth_session` when that switch is denied, and the failure is classified `assistant_login_missing`; the Agent Watchdog does not
retry it.

### Root cause

The node has no Claude session it can reach: no conveyed OAuth-session grant backed by a host
login, and none of the authenticating variables (`ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`,
`CLAUDE_CODE_OAUTH_TOKEN`, `CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX`) in its environment.
`ANTHROPIC_BASE_URL`, `ANTHROPIC_MODEL` and proxy variables alone do not authenticate. The engine
checks this before starting the CLI so the CLI never prompts for a login inside the run's own
directory.

### Fix

Either let a pack from others use the host login with `artalized pack grant --capability oauth_session --pack
<pack>`, or export one of the authenticating variables to the engine. If the error says the engine
setting is denied, also remove `ARTALIZED_SANDBOX_OAUTH_SESSION=denied` from the server's environment,
or `sandbox_oauth_session` from `.artalized/server.local.json`, and restart the server. See
[configuration: the OAuth-session credential grant](configuration.md#the-oauth-session-credential-grant).

### A near-expiry host login

An `oauth_session` node does not fail because the host login is close to expiry. Before it copies the
login, the engine renews it on the host with the host's own `claude` CLI, under a lock so concurrent
nodes renew once. The copy placed in the node carries no refresh token, so a node never renews or
rotates the host login itself. The renewal window is `ARTALIZED_OAUTH_MIN_REMAINING_SECONDS`
(default 1800 seconds); `artalized doctor` checks `auth-host-credential` with the same function.
While the node runs, the engine keeps renewing in that window and rewrites the copy whenever the
host login changes, so a node waiting on a human does not fail on a rotated token.

The `claude` CLI refreshes a login only within 5 minutes of its expiry (measured on CLI 2.1.358).
Artalized runs `claude plugin list` for that, which spends no tokens. When the login is still not
refreshed, it sends one minimal request on the `haiku` model, which cannot go out without a refresh.
A login with more than 5 minutes left that the CLI declines to refresh is still valid: the node runs
on a copy of the current token, and `artalized doctor` reports it as passing.

If the host login itself is invalid (revoked, or the refresh failed), or is expired or within 5
minutes of expiry and the CLI did not refresh it, the node fails with `assistant_login_missing`
and a message that the host Claude login is not renewable. Run `claude` on the host and log in
again, or run `claude setup-token` and export `CLAUDE_CODE_OAUTH_TOKEN` to the engine.

If the per-user renewal lock directory `/tmp/artalized-host-session-<uid>` is a symlink, owned by
another user or cannot be created, the node fails with a message naming the lock; it carries no
`assistant_login_missing` marker because the login is not at fault. Fix or remove that directory.

---

## `error[no_project]` inside a git repository

### Symptom

`ai <name>` or `artalized run <name>` in a git repository prints
`error[no_project]: no Artalized project at <cwd>` and exits non-zero.

### Root cause

The repository is not registered with the server, so there is no project to resolve the pipeline
name against. On a terminal `ai` offers to register it and you declined or answered anything other
than `y`; without a terminal (scripts, CI) it never registers on its own.

### Fix

Register the repository once with `artalized project add` from inside it, or pass the opt-in flag
for a scripted first run: `ai --register <name>`. Neither writes anything into the repository; the
configuration is kept under `~/.artalized/projects/`. See
[Registering a repository from the CLI](configuration.md#registering-a-repository-from-the-cli).

---

## `pipeline_unresolved` when triggering a registered pipeline

### Symptom

`trigger_pipeline`, or a schedule or `auto_start` start, fails with `pipeline_unresolved`, or a run that should
start does not and the log says `started no run`.

### Root cause

The registration's pipeline file does not resolve when the run starts: the pack was removed or is not installed,
the project directory was recreated, or the workspace selects a pack build that lacks the pipeline. The check runs
at each start, so a file that returns is found without a restart.

### Fix

List the project's registrations with `artalized project pipelines` and read `registration.state` and its
`message`. `unresolved` means no file: restore it or install the pack. `waiting_build` names the build that waits.
`status` is only the last run, so a `failed` pipeline whose `registration.state` is `ready` runs again.

---

## `invocation_context_unresolved` from a linked worktree

### Symptom

A run started from a git worktree that lives outside the registered repository's directory is
refused with `error[invocation_context_unresolved]: invocation cwd '<path>' is under no registered
workspace root`.

### Root cause

The server accepts an outside worktree only when its own `git worktree list` of the registered
repository names it. It never trusts the worktree or repository root the client reports. The
refusal means the path is not listed (a plain directory, a worktree of an unregistered repository,
or a worktree that was removed or pruned), or `git worktree list` itself failed.

### Fix

Run `git worktree list` in the registered repository and confirm the path appears. Create the
worktree with `git worktree add` from the registered repository, or register the repository the
worktree belongs to with `artalized project add`.

---

## A commit is refused by a hook: `refused by hook '<name>' (exit code <n>)`

### Symptom

The git-ops commit node fails with
`ERROR: commit for group <idx> ('<message>') refused by hook '<name>' (exit code <n>).`

### Root cause

The commit node retries once past a hook that only reformats files. When the retry still fails, the
diagnostic names the hook that refused and its exit code: the failing hook ids when the project uses
the pre-commit framework, otherwise the git `pre-commit` or `commit-msg` hook. When no hook is
installed the message reports a generic commit failure without a hook name.

### Fix

Run the named hook yourself in the repository to see its output and fix what it reports. A hook
that fetches an environment on first install needs the network, which the commit node requests
with `capabilities.network: true` and which operator policy can withhold. Its cache lives under
`<config_root>/home/` for a project registered from the CLI, see
[Extension sandbox](configuration.md#extension-sandbox).

---

## First-use failures: run `artalized doctor`

### Symptom

The server is unreachable or stale, packs cannot be found, or agent nodes fail to authenticate
after a fresh install or upgrade.

### Fix

Run `artalized doctor`. It reports one PASS or FAIL line per check with the remedy inline.
[doctor.md](doctor.md) documents every check and verdict.

---

## A pipeline stops at a commit in a repository that requires signed commits

### Symptom

A pipeline that commits inside your repository stops partway when the repository signs commits
(`commit.gpgsign=true`). A pipeline that updates an integration branch is an example: it
rebases the branch and can leave an unfinished rebase in its reconcile
worktree. The failing node's message names the signing setting in effect and a grant command. The
same workflow run as a skill in your own terminal session commits normally.

### Root cause

A sandboxed node cannot reach your signing key or agent. The `git_signing` capability is
deny-by-default, so for a pack that has not been granted it, git's signing programs point at a
refusal shim and any commit that needs a signature fails at the signing step. A skill session
runs as you on the host, so it is not affected. See
[The git_signing grant](configuration.md#the-git_signing-grant) for the mechanism.

### Fix

Grant the capability once for the pack that owns the pipeline, then confirm it:

```bash
artalized pack grant --capability git_signing --pack git-ops
artalized pack grants
```

The grant conveys only the public half of your signing key and binds the one agent socket your
repository's `gpg.format` selects (`SSH_AUTH_SOCK` for `ssh`, the gpg-agent socket for `openpgp`),
so that agent must be running when the pipeline starts. `x509` signing is not supported. Do not
turn signing off in the repository to get past this: a pipeline's exercises may do that in their throwaway fixture repository only, so that they compare unsigned
commits.

---

## A tool works in the terminal and not in a pipeline

### Symptom

A step fails with exit code 127 and a message such as `npm: not found` or
`env: 'node': No such file or directory`, although the same command works in your terminal. A
project's `.venv/bin/python` can fail in the same way.

### Root cause

Steps run in a sandbox that shows only the programs installed for the whole system. A tool in your
home folder, for example from nvm, rustup or `uv`, is not there until you approve its folder for the
project. A `.venv` made with a Python that `uv` manages links into the home folder too.

### Fix

1. Read the start of the step's failure message. For a `script` step it names the tool, the folder it is
   in and the command that approves what the tool needs, for example:

   ```bash
   artalized project tools approve --project /home/me/src/web /home/me/.nvm/versions/node/v22.11.0
   ```

   If the message gives a reason why the command will not help, follow that reason instead.
2. Every step of the project can read everything in an approved folder, so look at what is in it. Then
   run the command on the server's machine.
3. Run the pipeline again. No server restart is needed.

When the message names no command, find the folder yourself with
[Which folder to approve](configuration.md#which-folder-to-approve). This happens when:

- **The step is an `agent` step, or a `script` step with `outputs:`.** These never get the hint.
- **The server does not find the tool either.** A registered service uses the
  [`PATH` that was recorded](installation.md#the-registered-service-runs-like-the-foreground-server)
  when it was installed. A tool in a folder that was added to your `PATH` later gets no hint. Run
  `artalized server install` again from a terminal where the tool works, or approve the folder
  directly: an approval does not depend on the recorded `PATH`.
- **The tool is not installed on the server's machine.** Install it there first.

When the folder is approved and the tool is still not found, run `artalized project tools list`. It
marks a folder that is missing, replaced by a link or now refused. When the step runs another version
than your terminal does, the system's one comes first; see
[Order on the `PATH`](configuration.md#order-on-the-path).

---

## A step ends without a clear error, or never ends

### Symptom

One of these:

- A step fails with "was ended because memory ran out on the host".
- A step fails with exit code 137 or -9 and no message of its own.
- A step fails with "was terminated for exceeding its cpu limit", or `memory` or `wall_clock`.
- A step keeps running long after you expected it to end.

### Root cause

- **"memory ran out on the host"**: the machine, or a service or container around the server, had no
  memory left. The kernel ended the step so that the server and the other runs could continue.
- **Exit code 137 or -9**: something killed the process. That can be the kernel for the same reason, on a
  host where a step gets no control group of its own, or `systemd-oomd`. Artalized cannot tell which.
- **"exceeding its ... limit"**: a limit was configured for the server that runs the steps. Steps have no
  limits by default.
- **A step that keeps running**: without a configured limit nothing ends a step that hangs.

### Fix

1. For memory, run fewer steps at the same time, or give the machine more memory. To check whether the
   kernel ended the process, run `journalctl -k | grep -i "out of memory"`; for `systemd-oomd`, run
   `journalctl -u systemd-oomd`. `artalized doctor` says how to give each step a control group.
2. For a limit, raise or remove `ARTALIZED_SANDBOX_CPU_SECONDS`, `ARTALIZED_SANDBOX_MEMORY_MB` or
   `ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS` in the environment of the server and restart it. See
   [Extension sandbox](configuration.md#extension-sandbox).
3. For a step that hangs, look at how long it has been running, then cancel its run with
   `artalized runs cancel <run-id>`. To end such a run without watching it, start it with
   `artalized run --timeout <seconds>`, or set `ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS` for every step.

---

## A server upgrade from the client failed

### Symptom

After an upgrade from **Check for updates**, the client reports a failure or cannot reconnect.
`artalized server status` works without a running server and shows how the attempt ended, for example:

```text
Last upgrade: 0.1.0 to 0.2.0 failed, and putting 0.1.0 back failed too (2026-12-24T10:15:00+00:00).
  Upgrade error: version 0.2.0 did not answer within 120 seconds
  Rollback error: the install command ended with exit code 2: ...
To repair the server by hand:
  uv tool install --upgrade artalized
  artalized server restart
```

### Root cause

The line after `Last upgrade` tells which case it is:

- **`failed, 0.1.0 was put back`**: the new version could not be installed or did not answer in time.
  The previous version runs again and nothing needs repair.
- **`failed, and putting 0.1.0 back failed too`**: the installation or the service may be broken. The
  rollback error is often the same as the upgrade error, for example a package index that cannot be
  reached.
- **`did not start, nothing was installed`**: the attempt ended before the install.
- **No line about this attempt**: the upgrade process itself was ended, for example by a reboot. The
  server refuses new runs until the time limit of the step it was in has passed, which is at most
  about ten minutes.

### Fix

1. Read the upgrade error. When the new version did not answer, `artalized server logs` shows why it
   did not start.
2. Remove the cause, such as a full disk or an index that cannot be reached.
3. When the previous version was put back, or nothing was installed, try again from the client.
   Otherwise run the commands that `artalized server status` prints, in order.
4. When the new version itself does not start, go back to the previous one and restart:

   ```bash
   uv tool install --force artalized==0.1.0     # or: pipx install --force artalized==0.1.0
   artalized server restart
   ```

   Add the options that the printed upgrade command has, such as `--index` or `--python`. On Windows,
   run `schtasks /end /tn ArtalizedServer` first.

The state database is kept in every case. See
[Upgrading the server from the client](installation.md#upgrading-the-server-from-the-client).

---

## Related documentation

- [doctor.md](doctor.md) — what `artalized doctor` checks and how to fix each failure
- [test.md](test.md) — test layers, e2e setups, and how they relate
- [demo/README.md](../demo/README.md) — demo project layout and the e2e runner
