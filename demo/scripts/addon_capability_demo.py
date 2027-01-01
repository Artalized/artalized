#!/usr/bin/env python3
# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Demo client for governed add-on authentication, authorization and capability use.

Drives the full add-on lifecycle against a running Artalized server and prints
the server's responses so an operator can observe each gate. The run is grouped
into stages, each a function below:

Admission (steps 1-3):

1. An unregistered identity announcing itself as an add-on is refused at connect.
2. An operator admits the identity to the add-on allowlist.
3. A registered add-on with no grant connects, and every scoped verb is denied --
   the pack-capability verbs among them.

Scoped grant (step 4):

4. A read grant on one workspace admits that workspace and nothing else.

Pack-qualified grant (step 4a):

4a. A `trigger` grant qualified to one pack (REQ-SERVER-033) reaches a
    pipeline installed from that pack and nothing else -- a same-workspace
    pipeline installed from a different pack is denied `pack_not_covered`,
    naming both the pack the grant covers and the pack the target belongs to.

Unqualified grant, unaffected (step 4b):

4b. A *plain* `trigger` grant -- the same request as 4a with no `pack` field
    at all -- reaches a pipeline from the `reference` pack and a pipeline
    from the `noop` pack alike. This is AC-1's backward-compatibility
    guarantee: the qualifier only ever narrows what a grant covers, and a
    grant that never carries one keeps exactly the meaning it had before the
    qualifier existed.

Pack capabilities (steps 5-6) -- the reason the ecosystem exists:

5. The add-on reads a *pack-provided* capability over `pack.query`. The request
   is the one refused in step 3, re-sent unchanged: the grant, not the
   connection, is what unlocked it.
6. `pack.subscribe` streams the same graph -- an initial snapshot, then a pushed
   `pack.update` when the workspace's git refs change.

Confinement (steps 7-9):

7. Revoking the grant denies the very next request on the same open connection.
8. Platform-governance verbs stay denied even with every capability granted.
9. A granted workspace is a filesystem boundary: a traversing path is refused.

Attribution and withdrawal (steps 10-12):

10. The audit trail names the identity, the verb, the workspace and the outcome.
11. Withdrawing the identity terminates its live session instead of releasing it.
12. A withdrawn identity cannot reconnect at all -- not even as a first-party
    user -- until an operator re-registers or releases it.

The public-contract onboarding path (steps 13-14):

13. Registering with a manifest stores it as a request that grants nothing, and
    issues a credential shown exactly once.
14. The credential authenticates non-interactively (no identity-provider
    account behind it), and revoking it terminates its sessions and refuses its
    next presentation while the registration stays intact.

Pack prerequisites (steps 15-16):

15. A manifest declares the *pack* capabilities the add-on calls, and the
    registration reply reports on them. The declaration creates no grant, and a
    brand-new identity holds none, so no workspace is in scope to check yet.
16. Once the operator scopes it, the same check re-run on demand names the pack
    serving each dependency -- and says plainly which one nothing serves.

Every gate above is derived from the *identity* the server verified, so this
demo REQUIRES two distinct verified identities: one owner and one add-on. It
cannot run against a ``--no-auth`` server. No-auth mode binds one shared
anonymous session carrying no email claim, which can never be classified as an
add-on, so every gate would stay silently disengaged. The client checks for that
before running a single step and refuses to start rather than narrate refusals
the server is not performing.

The capability stage additionally needs the ``reference`` pack installed in the
demo workspace and that workspace to be a real git repository. ``demo/setup.sh``
provides both: it installs the pack (``install-packs --packs reference,noop``)
and seeds a branch topology, so no extra step stands between a fresh workspace
and a complete run.

Two supported ways to obtain the identities:

- Development and sign-off: start the server with the dev credential path,
  ``python -m artalized_server --dev-identities demo/addon-identities.json``,
  and pass the fixture tokens (``demo-owner-token`` / ``demo-addon-token``).
- Production-shaped: pass two real ID tokens from the identity provider.

Usage:
    python demo/scripts/addon_capability_demo.py \\
        [--url ws://127.0.0.1:8765] \\
        [--owner-session-token <token> | --owner-id-token <token>] \\
        --addon-id-token <token> \\
        --addon-identity <identity> \\
        [--project <project-id>]
"""

import argparse
import asyncio
import contextlib
import json
import subprocess
import sys
from typing import NoReturn

import websockets

GLOBAL_SCOPE = "*"

# The pack whose client-facing capabilities this demo drives, and the two
# capabilities it declares. Both are shipped by this repository's `reference`
# pack and installed into the demo workspace by `demo/setup.sh`.
REFERENCE_PACK = "reference"
BRANCH_GRAPH_QUERY = "branch-graph"
BRANCH_GRAPH_SUBSCRIBE = "branch-graph-live"

# A pack capability no installed pack declares, so the dependency stage can show
# the unserved half of the report next to the served one. Deliberately a
# plausible name rather than a nonsense one: it reads like a prerequisite an
# operator has yet to install a pack for, which is exactly the situation.
UNSERVED_CAPABILITY = "release-notes"

# Branch the subscription stage creates to change the workspace's git refs, so
# the `git.refs` watch behind `branch-graph-live` fires for a real reason. It is
# deleted before the subscription opens and again once it has been observed, so
# a run leaves the workspace exactly as it found it and is repeatable.
LIVE_UPDATE_BRANCH = "demo/addon-live-update"

# Git invocations this demo makes against the demo workspace are read-mostly and
# local, so a short ceiling is enough to turn a hung git into a named failure.
GIT_TIMEOUT_SECONDS = 30


class DemoAbort(Exception):
    """The server's actual reply contradicts what the step claims to show.

    Every step of this demo exists to exhibit one server behaviour, so a step
    whose observable did not happen has demonstrated nothing. Printing a heading
    and then whatever arrived is worse than useless -- a run in a configuration
    where the gates cannot engage reads exactly like a passing one. Raising
    instead aborts the run, names the reply that was expected and the one that
    came back, and exits non-zero.
    """


async def _send(ws, message: dict) -> None:
    await ws.send(json.dumps(message))


async def _recv(ws, timeout: float) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))


async def _request(ws, message: dict, timeout: float) -> dict:
    await _send(ws, message)
    return await _recv(ws, timeout)


def _fail(step: str, expected: str, reply: dict, hint: str = "") -> NoReturn:
    """Abort the run, naming the step, the expectation and what arrived.

    Annotated ``NoReturn`` rather than ``None`` because callers rely on it: a
    step function whose last statement is a ``_fail`` call still honours its own
    return annotation only if this never returns.
    """
    detail = f"\n  Likely cause: {hint}" if hint else ""
    raise DemoAbort(
        f"step {step} did not demonstrate what it claims.\n"
        f"  Expected: {expected}\n"
        f"  Received: {reply}{detail}"
    )


def _expect_reply_type(reply: dict, expected_type: str, step: str) -> dict:
    if reply.get("type") != expected_type:
        _fail(step, f"a {expected_type!r} reply", reply)
    return reply


def _expect_auth_error(reply: dict, code: str, step: str) -> dict:
    """Require a connect-time refusal carrying *code*."""
    if reply.get("type") != "auth_error" or reply.get("code") != code:
        _fail(
            step,
            f"auth_error with code={code!r}",
            reply,
            "the add-on identity is not in the state this step assumes, or the "
            "server is not classifying connections by identity at all",
        )
    return reply


def _expect_principal(reply: dict, expected: str, step: str) -> dict:
    """Require the connection to have been classified as *expected*."""
    if reply.get("type") != "auth_ok" or reply.get("principal") != expected:
        _fail(
            step,
            f"auth_ok with principal={expected!r}",
            reply,
            "the identity presented is not the one registered as an add-on, or "
            "the server did not classify this connection -- no add-on gate can "
            "engage and the rest of this demo would demonstrate nothing",
        )
    return reply


def _expect_denial(reply: dict, reason: str, step: str) -> dict:
    """Require a structured authorization refusal carrying *reason*."""
    if reply.get("code") != "not_authorized" or reply.get("reason") != reason:
        _fail(
            step,
            f"error with code='not_authorized' reason={reason!r}",
            reply,
            "the request was not evaluated as an add-on request -- the "
            "connection is not confined, so this refusal is not being performed",
        )
    return reply


def _expect_error_code(reply: dict, code: str, step: str) -> dict:
    if reply.get("code") != code:
        _fail(step, f"error with code={code!r}", reply)
    return reply


def _show(reply: dict, indent: str = "   ") -> dict:
    print(f"{indent}{reply}")
    return reply


def _branch_graph_query(project_id: str) -> dict:
    """The `pack.query` request this demo sends, built in exactly one place.

    Step 3 sends it while the add-on holds nothing and step 5 sends it after the
    grant. Both stages call this function rather than spelling the message out
    twice, so "the identical call" is a property of the code and not a claim the
    narration makes about two literals that could drift apart.
    """
    return {
        "type": "pack.query",
        "project_id": project_id,
        "pack": REFERENCE_PACK,
        "capability": BRANCH_GRAPH_QUERY,
    }


def _branch_graph_subscription(project_id: str) -> dict:
    """The `pack.subscribe` request for the watch-driven twin of the query above."""
    return {
        "type": "pack.subscribe",
        "project_id": project_id,
        "pack": REFERENCE_PACK,
        "capability": BRANCH_GRAPH_SUBSCRIBE,
    }


def _expect_pack_query_result(reply: dict, project_id: str, step: str) -> dict:
    """Require a `pack.query.result` addressed to the capability that was asked for."""
    addressed = (
        reply.get("type") == "pack.query.result"
        and reply.get("project_id") == project_id
        and reply.get("pack") == REFERENCE_PACK
        and reply.get("capability") == BRANCH_GRAPH_QUERY
    )
    if not addressed:
        _fail(
            step,
            f"a 'pack.query.result' for {REFERENCE_PACK}/{BRANCH_GRAPH_QUERY} "
            f"in project {project_id!r}",
            reply,
            "the reference pack is not installed in this workspace (demo/setup.sh "
            "installs it with `install-packs --packs reference,noop`), or the "
            "add-on's grant does not cover this workspace",
        )
    return reply


def _expect_branch_graph(frame: dict, step: str) -> list[dict]:
    """Require the pack's own result shape and return its branch records.

    The platform passes a handler's result through untouched, so asserting the
    shape here is what makes the run evidence that the *pack's* logic ran rather
    than that some frame with the right type came back.
    """
    result = frame.get("result")
    branches = result.get("branches") if isinstance(result, dict) else None
    if not isinstance(branches, list) or any(
        not isinstance(branch, dict) or "name" not in branch for branch in branches
    ):
        _fail(
            step,
            "a result carrying the pack handler's 'branches' list of named records",
            frame,
            "the frame did not carry the reference handler's own output, so the "
            "pack's capability is not what produced it",
        )
    return branches


def _print_branch_graph(branches: list[dict], indent: str = "     ") -> None:
    for branch in branches:
        print(
            f"{indent}{branch.get('name', ''):<26} "
            f"{branch.get('commit', ''):<10} {branch.get('subject', '')}"
        )


def _run_git(workspace: str, *arguments: str) -> subprocess.CompletedProcess:
    """Run one git command in the demo workspace, never raising on a git refusal.

    A git that *refuses* comes back as a non-zero ``CompletedProcess`` for the
    caller to turn into its own named abort. A git that cannot be run at all --
    a workspace path that does not exist on this host (a containerised or remote
    server, or a project row pointing at a moved workspace), or an invocation
    that hangs past the ceiling -- is converted to ``DemoAbort`` here, so those
    cases reach the operator as this file's one failure convention rather than
    as a raw traceback out of ``main()``.
    """
    try:
        completed = subprocess.run(
            ["git", *arguments],
            cwd=workspace,
            capture_output=True,
            text=True,
            check=False,
            timeout=GIT_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        raise DemoAbort(
            f"`git {' '.join(arguments)}` in the demo workspace {workspace!r} did not "
            f"finish within {GIT_TIMEOUT_SECONDS} seconds, so the branch state this "
            "step reads could not be established.\n"
            "  A local read-only git call this slow usually means a stale index lock "
            "or an unresponsive filesystem under the workspace."
        ) from None
    except (FileNotFoundError, NotADirectoryError) as exc:
        raise DemoAbort(
            f"the demo workspace {workspace!r} could not be entered to run "
            f"`git {' '.join(arguments)}`, so there is no repository to check the "
            "pack's branch graph against.\n"
            f"  The system said: {exc}\n"
            "  Re-run demo/setup.sh, or point the demo at a server whose workspace "
            "path exists on this host."
        ) from None
    return completed


def _workspace_branches(workspace: str) -> list[str]:
    """The workspace's own local branch names -- what `git branch` lists.

    Read with `for-each-ref` rather than `git branch` so the output carries names
    alone, with no checked-out marker or column padding to strip before it can be
    compared with what the capability served.
    """
    completed = _run_git(
        workspace, "for-each-ref", "--format=%(refname:short)", "refs/heads"
    )
    if completed.returncode != 0:
        raise DemoAbort(
            f"the demo workspace {workspace!r} is not a readable git repository, so "
            "the branch graph the capability returns cannot be checked against "
            "anything.\n"
            f"  git said: {completed.stderr.strip()}\n"
            "  Re-run demo/setup.sh, which seeds the workspace as a real repository."
        )
    return sorted(line.strip() for line in completed.stdout.splitlines() if line.strip())


def _create_branch(workspace: str, branch: str) -> None:
    completed = _run_git(workspace, "branch", branch)
    if completed.returncode != 0:
        raise DemoAbort(
            f"could not create branch {branch!r} in the demo workspace {workspace!r}, "
            "so the workspace change this step's update reacts to never happened.\n"
            f"  git said: {completed.stderr.strip()}"
        )


def _drop_branch(workspace: str, branch: str) -> None:
    """Delete *branch* if present, tolerating its absence.

    Called before the subscription opens and again once the update has been
    observed: the first call makes the run repeatable from wherever a previous
    one stopped, the second leaves the workspace as it was found.
    """
    _run_git(workspace, "branch", "-D", branch)


async def _restore_and_close_watcher(watcher, workspace: str, *, report: bool) -> None:
    """End the subscription stage: restore the workspace, then close the socket.

    Restore first. Cancellation delivered during the update wait -- the longest
    window in the stage, and the one an impatient operator interrupts -- unwinds
    through here, and a teardown that closed the socket first would leave the
    branch behind in a workspace the demo promises to leave untouched.

    The drop runs off the loop like every other git call in the stage. This
    teardown also runs on the ordinary success path, where steps 7-14 continue
    on the very ``owner`` and ``addon`` connections a git blocking the loop past
    the keepalive budget would get dropped. Only when cancellation prevents the
    ``await`` from completing does the blocking call stand in for it, so the
    restore still happens on the one path that cannot wait for a thread.

    The close is owned by a ``finally``, so a drop that fails cannot skip it and
    leave the watcher's server-side add-on session lingering. With *report*
    false -- a step abort is already on its way to the operator -- a teardown
    failure is swallowed rather than raised, so the named step failure is what
    the run reports instead of a git message from the unwinding.
    """
    try:
        try:
            await asyncio.to_thread(_drop_branch, workspace, LIVE_UPDATE_BRANCH)
        except asyncio.CancelledError:
            with contextlib.suppress(DemoAbort):
                _drop_branch(workspace, LIVE_UPDATE_BRANCH)
            raise
    except DemoAbort:
        if report:
            raise
    finally:
        await watcher.close()


def _update_carries(frame: dict, project_id: str, branch: str) -> bool:
    """Is *frame* a pushed update for this subscription whose graph has *branch*?"""
    addressed = (
        frame.get("type") == "pack.update"
        and frame.get("project_id") == project_id
        and frame.get("pack") == REFERENCE_PACK
        and frame.get("capability") == BRANCH_GRAPH_SUBSCRIBE
    )
    if not addressed:
        return False
    result = frame.get("result")
    branches = result.get("branches") if isinstance(result, dict) else None
    if not isinstance(branches, list):
        return False
    return any(
        isinstance(record, dict) and record.get("name") == branch
        for record in branches
    )


async def _authenticate(ws, timeout: float, *, session_token=None, id_token=None,
                        addon_token=None, client_kind=None) -> dict:
    """Authenticate a connection, returning the server's reply unchecked.

    The reply is returned rather than asserted because one step of the demo is
    precisely an expected authentication *failure*.
    """
    if session_token:
        message = {"type": "resume", "session_token": session_token}
    elif id_token:
        message = {"type": "auth", "id_token": id_token}
    elif addon_token:
        message = {"type": "auth", "addon_token": addon_token}
    else:
        message = {"type": "resume", "session_token": ""}
    if client_kind:
        message["client_kind"] = client_kind
    return await _request(ws, message, timeout)


async def _resolve_workspace_path(ws, project_id: str, timeout: float):
    """Return the workspace path of *project_id*, or ``None`` when unreadable."""
    reply = await _request(ws, {"type": "list_projects"}, timeout)
    for project in reply.get("projects", []):
        if project.get("id") == project_id:
            return project.get("workspace_path")
    return None


async def _connection_state(ws, timeout: float) -> str:
    """Describe what the connection can still do, without assuming it is open."""
    try:
        reply = await _request(ws, {"type": "server.info"}, timeout)
    except (websockets.ConnectionClosed, asyncio.TimeoutError):
        return "closed by the server"
    return f"still open, replied {reply.get('type')!r}"


async def _await_pack_update(
    ws, project_id: str, branch: str, timeout: float, step: str
) -> dict:
    """Read pushed frames until one carries *branch*, or fail naming the last frame.

    The deadline spans the whole wait rather than each individual read, because
    the interesting failure is "no update ever arrived", not "this particular
    read was slow". Frames that are not the awaited update are skipped rather
    than rejected: a subscription is a live channel and the platform is free to
    push other traffic down it.

    A server that closes the subscription mid-wait -- grants revoked by a
    concurrent operator, the identity withdrawn, the server restarting -- ends
    the wait the same way a silent watch does, so that case aborts by name here
    instead of raising ``ConnectionClosed`` past ``main()``.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last: dict = {"received": "no frame at all"}
    while loop.time() < deadline:
        try:
            frame = await _recv(ws, deadline - loop.time())
        except asyncio.TimeoutError:
            break
        except websockets.ConnectionClosed:
            last = {"received": "the server closed the subscription connection"}
            break
        last = frame
        if _update_carries(frame, project_id, branch):
            return frame
    _fail(
        step,
        f"a pushed 'pack.update' whose graph carries branch {branch!r}",
        last,
        "the workspace's git refs changed but no matching update was pushed: the "
        "capability's watch is not firing, or the push was filtered out by the "
        "add-on's grant",
    )


async def _preflight(owner, timeout: float) -> None:
    """Refuse to run against a server on which no add-on gate can engage.

    Read before any step, so a misconfigured run fails naming its real cause
    rather than printing sixteen headings above replies that contradict them.
    """
    info = await _request(owner, {"type": "server.info"}, timeout)
    if info.get("no_auth"):
        raise DemoAbort(
            "this server is running in no-auth mode (`server.info` reports "
            "no_auth: true).\n"
            "  No-auth binds one shared anonymous session with no email claim, so no "
            "connection\n"
            "  on it can ever be classified as an add-on and not one gate this demo "
            "exhibits\n"
            "  would engage. Restart the server with two verified identities available, "
            "e.g.\n"
            "    python -m artalized_server --dev-identities demo/addon-identities.json"
        )
    if info.get("dev_identities"):
        print(
            "   note: identities come from a local dev fixture (`server.info` reports "
            "dev_identities: true)"
        )


async def _resolve_demo_project(owner, requested: str | None, timeout: float) -> str:
    """Return the project the add-on will be scoped to.

    Defaults to the first registered project so the documented command line is
    runnable as written, without an operator first hunting for a project id.
    """
    reply = await _request(owner, {"type": "list_projects"}, timeout)
    projects = reply.get("projects", [])
    if requested is not None:
        if not any(project.get("id") == requested for project in projects):
            raise DemoAbort(
                f"project {requested!r} is not registered on this server. "
                f"Known projects: {[project.get('id') for project in projects]}"
            )
        return requested
    if not projects:
        raise DemoAbort(
            "no projects are registered on this server, so there is no workspace to "
            "scope the add-on to. Register one first (`demo/init.sh`) or pass --project."
        )
    return projects[0]["id"]


async def _reset_addon_identity(owner, identity: str, timeout: float) -> None:
    """Return *identity* to the unregistered state step 1 assumes.

    Step 1 shows an *unregistered* identity being refused, so a leftover row
    from an earlier run -- active or withdrawn -- would make the first step fail
    on state rather than on behaviour. Clearing it makes the demo re-runnable
    from wherever the previous run stopped, using only the same public verbs the
    demo goes on to exercise.
    """
    reply = await _request(owner, {"type": "list_addons"}, timeout)
    rows = [row for row in reply.get("addons", []) if row.get("identity") == identity]
    if not rows:
        return
    if rows[0].get("withdrawn_at") is None:
        await _request(owner, {"type": "addon_unregister", "identity": identity}, timeout)
    await _request(owner, {"type": "addon_release", "identity": identity}, timeout)
    print(f"   (cleared a leftover registry row for {identity})")


async def _connect_owner(args, timeout: float):
    ws = await websockets.connect(args.url)
    reply = await _authenticate(
        ws,
        timeout,
        session_token=args.owner_session_token,
        id_token=args.owner_id_token,
    )
    if reply.get("type") != "auth_ok":
        print(f"Owner authentication failed: {reply}", file=sys.stderr)
        await ws.close()
        sys.exit(1)
    print(f"Owner authenticated as {reply.get('user_id')} (principal={reply.get('principal')})")
    return ws


async def _connect_addon(args, timeout: float, *, declare: bool = True):
    """Open an add-on connection, optionally without announcing `client_kind`.

    Omitting the declaration is the interesting case for the withdrawal step:
    it is how a withdrawn add-on would try to return as an ordinary user.
    """
    ws = await websockets.connect(args.url)
    reply = await _authenticate(
        ws,
        timeout,
        id_token=args.addon_id_token,
        client_kind="addon" if declare else None,
    )
    return ws, reply


async def _run_flow(args) -> None:
    timeout = float(args.timeout)
    identity = args.addon_identity
    owner = await _connect_owner(args, timeout)
    try:
        await _preflight(owner, timeout)
        project = await _resolve_demo_project(owner, args.project, timeout)
        print(f"Add-on will be scoped to project {project}")
        await _reset_addon_identity(owner, identity, timeout)

        addon = await _demonstrate_admission(args, owner, identity, project, timeout)
        await _demonstrate_scoped_grant(owner, addon, identity, project, timeout)
        await _demonstrate_pack_qualified_grant(owner, addon, identity, project, timeout)
        await _demonstrate_pack_capabilities(args, owner, addon, project, timeout)
        await _demonstrate_confinement(owner, addon, identity, project, timeout)
        await _demonstrate_attribution_and_withdrawal(args, owner, addon, identity, timeout)
        await _demonstrate_credential_path(args, owner, timeout)
        await _demonstrate_pack_dependencies(owner, project, timeout)
        print("\nAll steps demonstrated the behaviour they describe.")
    finally:
        await owner.close()


async def _demonstrate_admission(args, owner, identity: str, project: str, timeout: float):
    """Steps 1-3: refused connect, allowlisting, and deny-by-default once admitted.

    Returns the add-on connection the later stages keep using, so that the
    revocation step can act on a connection that was opened before any grant
    existed and never re-authenticated since.
    """
    print("\n== 1. An unregistered identity announcing itself as an add-on is refused ==")
    ws, reply = await _connect_addon(args, timeout)
    _expect_auth_error(_show(reply), "addon_not_allowlisted", "1")
    await ws.close()

    print("\n== 2. Admit the identity to the add-on allowlist ==")
    _expect_reply_type(
        _show(await _request(
            owner,
            {"type": "addon_register", "identity": identity, "label": "Demo Add-on"},
            timeout,
        )),
        "addon_registered",
        "2",
    )
    _show(await _request(owner, {"type": "list_addons"}, timeout))

    print("\n== 3. A registered add-on with no grant connects and can do nothing ==")
    addon, reply = await _connect_addon(args, timeout)
    _expect_principal(_show(reply), "addon", "3")
    _expect_denial(
        _show(await _request(addon, {"type": "list_projects"}, timeout)),
        "capability_not_granted",
        "3",
    )
    # A pack capability is served through the platform's own grant model rather
    # than through anything capability-specific, so an ungranted add-on is
    # refused it exactly as it is refused a platform verb. Step 5 re-sends this
    # very request once the grant exists.
    print("   a pack-provided capability is governed by the same grant:")
    _expect_denial(
        _show(await _request(addon, _branch_graph_query(project), timeout)),
        "capability_not_granted",
        "3",
    )
    _expect_reply_type(
        await _request(addon, {"type": "server.info"}, timeout),
        "server.info",
        "3",
    )
    print("   server.info (needs no grant): allowed")
    return addon


async def _demonstrate_scoped_grant(
    owner, addon, identity: str, project: str, timeout: float
) -> None:
    """Step 4: a read grant admits one workspace, and only reads within it."""
    print(f"\n== 4. Grant read on {project} only ==")
    _expect_reply_type(
        _show(await _request(
            owner,
            {
                "type": "addon_grant_add",
                "identity": identity,
                "capability": "read",
                "scope": project,
            },
            timeout,
        )),
        "addon_grant_added",
        "4",
    )
    _show(await _request(
        owner, {"type": "list_addon_grants", "identity": identity}, timeout
    ))
    print("\n   in-scope read (allowed):")
    _expect_reply_type(
        _show(await _request(
            addon, {"type": "list_pipelines", "project_id": project}, timeout
        )),
        "pipelines_list",
        "4",
    )
    print("\n   out-of-scope read (denied):")
    _expect_denial(
        _show(await _request(
            addon, {"type": "list_pipelines", "project_id": "some-other-project"}, timeout
        )),
        "capability_not_granted",
        "4",
    )
    print("\n   trigger with only a read grant (denied):")
    _expect_denial(
        _show(await _request(
            addon, {"type": "trigger_pipeline", "pipeline_id": "any"}, timeout
        )),
        "capability_not_granted",
        "4",
    )


async def _pipeline_id_for_pack(
    owner, project: str, yaml_pack: str, timeout: float, step: str
) -> str:
    """Resolve one registered pipeline whose YAML declares ``pack: yaml_pack``.

    ``yaml_pack`` is the namespaced display value (``artalized/reference``) --
    what `list_pipelines` reports, derived from the YAML `pack:` field for the
    UI badge. It identifies which install this pipeline came from for the
    purpose of picking a demo target; it is not the value a grant is qualified
    to (see `_demonstrate_pack_qualified_grant` below).
    """
    reply = await _request(owner, {"type": "list_pipelines", "project_id": project}, timeout)
    for pipeline in reply.get("pipelines", []):
        if pipeline.get("pack") == yaml_pack:
            return pipeline["id"]
    _fail(step, f"a registered pipeline from pack {yaml_pack!r}", reply)


async def _demonstrate_pack_qualified_grant(
    owner, addon, identity: str, project: str, timeout: float
) -> None:
    """Step 4a-4b: a pack qualifier narrows a grant; its absence leaves one unaffected.

    REQ-SERVER-033. The demo workspace has both the `reference` and `noop`
    packs installed (`demo/setup.sh`), so this grants `trigger` qualified to
    `reference` and shows it admits a `reference`-pack pipeline while denying
    a `noop`-pack one with the `pack_not_covered` reason -- the pack the grant
    covers and the pack the target belongs to are named right there in the
    denial, so an operator can tell it apart from a missing capability or a
    wrong workspace. Step 4b then re-grants `trigger` on the same project with
    no `pack` field at all and shows it reaches both pipelines: AC-1's
    backward-compatibility guarantee that an unqualified grant keeps exactly
    the meaning it had before the qualifier existed.

    The qualifier passed to `addon_grant_add` is the *bare* pack identifier
    (``reference``) -- the same vocabulary `install-packs` and `pack.query`
    already address by -- not the namespaced `artalized/reference` value the
    pipeline YAML declares for the UI provenance badge. `trigger_pipeline`
    carries no `pack` field on the wire at all: the pack checked is the one
    the target pipeline was *installed from* (server-side provenance), never
    one the caller could name on the request.
    """
    print(f"\n== 4a. Grant trigger on {project}, qualified to the 'reference' pack ==")
    reference_pipeline = await _pipeline_id_for_pack(
        owner, project, "artalized/reference", timeout, "4a"
    )
    noop_pipeline = await _pipeline_id_for_pack(owner, project, "artalized/noop", timeout, "4a")
    _expect_reply_type(
        _show(await _request(
            owner,
            {
                "type": "addon_grant_add",
                "identity": identity,
                "capability": "trigger",
                "scope": project,
                "pack": "reference",
            },
            timeout,
        )),
        "addon_grant_added",
        "4a",
    )
    _show(await _request(
        owner, {"type": "list_addon_grants", "identity": identity}, timeout
    ))
    print("\n   trigger on the reference-pack pipeline (allowed):")
    reply = _show(await _request(
        addon, {"type": "trigger_pipeline", "pipeline_id": reference_pipeline}, timeout
    ))
    if reply.get("code") == "not_authorized":
        _fail("4a", "the reference-pack pipeline to trigger", reply)
    print("\n   trigger on the noop-pack pipeline (denied -- wrong pack):")
    _expect_denial(
        _show(await _request(
            addon, {"type": "trigger_pipeline", "pipeline_id": noop_pipeline}, timeout
        )),
        "pack_not_covered",
        "4a",
    )
    # Clean up: revoke the qualified grant so later steps' plain `trigger`
    # denial checks are not satisfied by a leftover grant on the same pipeline.
    _show(await _request(
        owner,
        {
            "type": "addon_grant_revoke",
            "identity": identity,
            "capability": "trigger",
            "scope": project,
            "pack": "reference",
        },
        timeout,
    ))

    print(f"\n== 4b. Grant trigger on {project}, with no pack qualifier ==")
    _expect_reply_type(
        _show(await _request(
            owner,
            {
                "type": "addon_grant_add",
                "identity": identity,
                "capability": "trigger",
                "scope": project,
            },
            timeout,
        )),
        "addon_grant_added",
        "4b",
    )
    print("\n   trigger on the reference-pack pipeline (allowed):")
    reply = _show(await _request(
        addon, {"type": "trigger_pipeline", "pipeline_id": reference_pipeline}, timeout
    ))
    if reply.get("code") == "not_authorized":
        _fail("4b", "the reference-pack pipeline to trigger", reply)
    print("\n   trigger on the noop-pack pipeline (allowed -- unqualified reaches every pack):")
    reply = _show(await _request(
        addon, {"type": "trigger_pipeline", "pipeline_id": noop_pipeline}, timeout
    ))
    if reply.get("code") == "not_authorized":
        _fail("4b", "the noop-pack pipeline to trigger", reply)
    # Clean up: revoke the unqualified grant so later steps' `trigger` denial
    # checks (step 4's read-only grant, step 7's kill switch) are not
    # satisfied by a leftover grant from this step.
    _show(await _request(
        owner,
        {
            "type": "addon_grant_revoke",
            "identity": identity,
            "capability": "trigger",
            "scope": project,
        },
        timeout,
    ))


async def _demonstrate_pack_capabilities(
    args, owner, addon, project: str, timeout: float
) -> None:
    """Steps 5-6: the governed add-on reads a pack-provided capability, live.

    This is the whole point of the open add-on ecosystem in one place: a
    third-party client, admitted by an operator and confined to one workspace,
    invoking logic the *pack* ships rather than anything the platform
    implements. Nothing here is capability-specific on the platform side -- the
    same grant that admitted `list_pipelines` in step 4 is what admits this.

    The workspace path is resolved over the owner connection, not the add-on's:
    `list_projects` carries no workspace handle, so it resolves to the global
    scope and the add-on's workspace-scoped grant rightly does not cover it.
    """
    workspace = await _resolve_workspace_path(owner, project, timeout)
    if workspace is None:
        raise DemoAbort(
            f"the owner connection could not resolve a workspace path for project "
            f"{project!r}, so there is no repository to check the pack's branch "
            "graph against"
        )

    print("\n== 5. The granted add-on reads a pack-provided capability over pack.query ==")
    print("   the request step 3 refused, re-sent unchanged -- only the grant differs:")
    reply = _expect_pack_query_result(
        await _request(addon, _branch_graph_query(project), timeout), project, "5"
    )
    branches = _expect_branch_graph(reply, "5")
    print(f"   the branch graph {REFERENCE_PACK}/{BRANCH_GRAPH_QUERY} returned:")
    _print_branch_graph(branches)
    served = sorted(branch["name"] for branch in branches)
    # Every git call from here on runs off the event loop. Three websockets are
    # live by this point and a git slow enough to matter (cold cache, network
    # filesystem) would otherwise block the loop past the keepalive budget, so
    # the server would drop the owner and add-on connections and a later step
    # would fail with a transport error instead of the assertion it exists to
    # make.
    actual = await asyncio.to_thread(_workspace_branches, workspace)
    if served != actual:
        _fail(
            "5",
            f"the served graph to list the workspace's own branches {actual}",
            {"served": served},
            "the capability did not read the workspace it was addressed to, so the "
            "graph is not this repository's",
        )
    print(f"   these are the branches `git branch` lists in {workspace}")

    print("\n== 6. A subscription streams the same graph as the workspace's refs change ==")
    # A subscription is a push channel, so it gets a connection of its own: an
    # update arriving mid-step on the request/response connection would be read
    # as some later request's reply.
    await asyncio.to_thread(_drop_branch, workspace, LIVE_UPDATE_BRANCH)
    watcher, reply = await _connect_addon(args, timeout)
    try:
        # Inside the try: a de-allowlisted or withdrawn identity aborts here,
        # and the socket it opened must still be closed or its server-side
        # add-on session lingers and buries the abort under transport noise.
        _expect_principal(reply, "addon", "6")
        _expect_reply_type(
            _show(await _request(
                watcher, _branch_graph_subscription(project), timeout
            )),
            "pack.subscribed",
            "6",
        )
        snapshot = await _recv(watcher, timeout)
        _expect_reply_type(snapshot, "pack.update", "6")
        snapshot_branches = _expect_branch_graph(snapshot, "6")
        print("   the initial snapshot, produced by the very call pack.query makes:")
        _print_branch_graph(snapshot_branches)
        if any(branch["name"] == LIVE_UPDATE_BRANCH for branch in snapshot_branches):
            _fail(
                "6",
                f"a snapshot taken before {LIVE_UPDATE_BRANCH!r} exists",
                snapshot,
                "the branch this step creates was already present, so a pushed "
                "update carrying it would prove nothing",
            )

        print(f"   creating branch {LIVE_UPDATE_BRANCH!r} in the workspace:")
        await asyncio.to_thread(_create_branch, workspace, LIVE_UPDATE_BRANCH)
        update = await _await_pack_update(
            watcher, project, LIVE_UPDATE_BRANCH, timeout, "6"
        )
        print("   ...pushes a fresh graph, unrequested:")
        _print_branch_graph(_expect_branch_graph(update, "6"))
        _expect_reply_type(
            _show(await _request(watcher, {
                "type": "pack.unsubscribe",
                "project_id": project,
                "pack": REFERENCE_PACK,
                "capability": BRANCH_GRAPH_SUBSCRIBE,
            }, timeout)),
            "pack.unsubscribed",
            "6",
        )
    except BaseException:
        # A named step abort (or an operator's cancellation) is already on its
        # way out: tear down without letting a teardown failure replace it.
        await _restore_and_close_watcher(watcher, workspace, report=False)
        raise
    else:
        await _restore_and_close_watcher(watcher, workspace, report=True)


async def _demonstrate_confinement(
    owner, addon, identity: str, project: str, timeout: float
) -> None:
    """Steps 7-9: revocation bites immediately, and reach stays bounded either way."""
    print("\n== 7. Kill switch: revoke everything, same connection stays open ==")
    _expect_reply_type(
        _show(await _request(
            owner, {"type": "addon_grant_revoke", "identity": identity}, timeout
        )),
        "addon_grant_revoked",
        "7",
    )
    print("   the very next request on the unchanged connection and token:")
    _expect_denial(
        _show(await _request(
            addon, {"type": "list_pipelines", "project_id": project}, timeout
        )),
        "capability_not_granted",
        "7",
    )

    print("\n== 8. Platform governance stays denied even with every capability ==")
    for capability in ("read", "trigger", "write"):
        await _request(
            owner,
            {
                "type": "addon_grant_add",
                "identity": identity,
                "capability": capability,
                "scope": GLOBAL_SCOPE,
            },
            timeout,
        )
    _expect_denial(
        _show(await _request(addon, {"type": "audit_list"}, timeout)),
        "owner_only_verb",
        "8",
    )

    print("\n== 9. A granted workspace is a filesystem boundary, not just a scope ==")
    workspace = await _resolve_workspace_path(addon, project, timeout)
    if workspace is None:
        raise DemoAbort(
            "the add-on holds read on every workspace but could not read the "
            f"workspace path of project {project!r}, so the boundary this step "
            "demonstrates cannot be pointed at anything"
        )
    print("   contained read (reaches the handler):")
    _show(await _request(addon, {
        "type": "pipeline.read",
        "workspace": workspace,
        "pipeline_config": ".artalized/pipelines/development.yaml",
    }, timeout))
    print("   traversing read (refused before touching the filesystem):")
    _expect_error_code(
        _show(await _request(addon, {
            "type": "pipeline.read",
            "workspace": workspace,
            "pipeline_config": "../../etc/passwd",
        }, timeout)),
        "path_outside_workspace",
        "9",
    )


async def _demonstrate_attribution_and_withdrawal(
    args, owner, addon, identity: str, timeout: float
) -> None:
    """Steps 10-12: every decision is attributable, and withdrawal is final."""
    print("\n== 10. The audit trail attributes every decision to the identity ==")
    audit = await _request(owner, {"type": "audit_list"}, timeout)
    events = [
        event
        for event in audit.get("entries", [])
        if str(event.get("event_type", "")).startswith("addon.")
    ]
    if not events:
        _fail(
            "10",
            "at least one addon.* audit row for the requests above",
            audit,
            "no request was evaluated as an add-on request, so no add-on "
            "decision was recorded",
        )
    for event in events[-8:]:
        print(
            f"  {event.get('event_type')}  identity={event.get('caller_identity')}  "
            f"verb={event.get('code')}  workspace={event.get('requested_resource')}  "
            f"reason={event.get('reason')}"
        )

    print("\n== 11. Withdraw the add-on: grants dropped, live session terminated ==")
    _expect_reply_type(
        _show(await _request(
            owner, {"type": "addon_unregister", "identity": identity}, timeout
        )),
        "addon_unregistered",
        "11",
    )
    # Withdrawal must never widen the add-on's reach: the still-open socket
    # is closed rather than released into unconfined first-party access.
    state = await _connection_state(addon, timeout)
    print(f"   the add-on's open connection: {state}")
    if state != "closed by the server":
        _fail(
            "11",
            "the add-on's open connection to have been closed by the server",
            {"connection": state},
            "withdrawal did not terminate the live session, which would leave "
            "the add-on holding access it had while registered",
        )
    await addon.close()

    print("\n== 12. The withdrawn identity cannot come back as a first-party user ==")
    # The escalation this closes: the add-on identity is necessarily on the
    # account allowlist, so a forgotten withdrawal would let it reconnect
    # seconds later with every verb on every workspace.
    withdrawn, reply = await _connect_addon(args, timeout, declare=False)
    print("   reconnect without declaring `client_kind`:")
    _expect_auth_error(_show(reply), "addon_withdrawn", "12")
    await withdrawn.close()
    print("   ...until an operator explicitly releases it:")
    _expect_reply_type(
        _show(await _request(
            owner, {"type": "addon_release", "identity": identity}, timeout
        )),
        "addon_released",
        "12",
    )
    released, reply = await _connect_addon(args, timeout, declare=False)
    print(f"   the same identity now connects as: {reply.get('principal')}")
    _expect_principal(reply, "user", "12")
    await released.close()


async def _demonstrate_credential_path(args, owner, timeout: float) -> None:
    """Steps 13-14: manifest registration and the registration-issued credential.

    Uses its own headless identity rather than the fixture add-on identity: the
    credential path exists precisely so an add-on needs no identity-provider
    account, so the demo presents nothing but the token registration returned.
    """
    identity = "demo-headless-addon"
    manifest = {
        "manifest_version": 1,
        "addon": identity,
        "name": "Demo Headless Add-on",
        "version": "0.1.0",
        "api_major": 1,
        "capabilities": [{"capability": "read", "scope": GLOBAL_SCOPE}],
    }
    await _request(owner, {"type": "addon_unregister", "identity": identity}, timeout)
    await _request(owner, {"type": "addon_release", "identity": identity}, timeout)

    print("\n== 13. Registration stores a manifest and issues a credential ==")
    registered = _expect_reply_type(
        await _request(
            owner,
            {
                "type": "addon_register",
                "identity": identity,
                "label": "Demo Headless Add-on",
                "manifest": manifest,
            },
            timeout,
        ),
        "addon_registered",
        "13",
    )
    credential = registered.get("credential")
    if not credential:
        _fail("13", "an issued credential in the addon_registered reply", registered)
    print("   registration returned a credential (shown once; only a digest is stored)")
    print("   the manifest is a request, not a grant -- declared vs granted:")
    grants_view = _show(await _request(
        owner, {"type": "list_addon_grants", "identity": identity}, timeout
    ))
    if grants_view.get("grants") != [] or not grants_view.get("declared_not_granted"):
        _fail(
            "13",
            "zero grants next to the declared-but-not-granted manifest entries",
            grants_view,
            "storing a manifest must never create a grant",
        )

    print("\n== 14. The credential authenticates non-interactively; revoking bites next request ==")
    addon = await websockets.connect(args.url)
    reply = await _authenticate(addon, timeout, addon_token=credential)
    _expect_principal(_show(reply), "addon", "14")
    _expect_denial(
        _show(await _request(addon, {"type": "list_projects"}, timeout)),
        "capability_not_granted",
        "14",
    )
    _expect_reply_type(
        _show(await _request(
            owner, {"type": "addon_credential_revoke", "identity": identity}, timeout
        )),
        "addon_credential_revoked",
        "14",
    )
    state = await _connection_state(addon, timeout)
    print(f"   the credential-authenticated connection: {state}")
    if state != "closed by the server":
        _fail(
            "14",
            "the credential session to have been terminated by the revocation",
            {"connection": state},
        )
    await addon.close()
    retry = await websockets.connect(args.url)
    reply = await _authenticate(retry, timeout, addon_token=credential)
    _expect_auth_error(_show(reply), "invalid_addon_credential", "14")
    await retry.close()
    await _request(owner, {"type": "addon_unregister", "identity": identity}, timeout)
    await _request(owner, {"type": "addon_release", "identity": identity}, timeout)


def _dependency_outcome(report: dict, capability: str) -> dict | None:
    """Return the single-workspace outcome for *capability* in *report*."""
    for entry in report.get("dependencies", []):
        if entry.get("capability") != capability:
            continue
        workspaces = entry.get("workspaces") or []
        return workspaces[0] if workspaces else None
    return None


async def _demonstrate_pack_dependencies(owner, project: str, timeout: float) -> None:
    """Steps 15-16: a declared pack prerequisite, reported and never granted.

    An add-on is inert without a pack serving what it calls, and the operator is
    the one who can install that pack. These steps show the platform answering
    "will this add-on work here?" -- first at registration, where a brand-new
    identity holds no grant and so no workspace is in scope yet, then on demand
    once the operator has scoped it.
    """
    identity = "demo-pack-dependency-addon"
    manifest = {
        "manifest_version": 1,
        "addon": identity,
        "name": "Demo Pack-Dependent Add-on",
        "version": "0.1.0",
        "api_major": 1,
        "capabilities": [{"capability": "read", "scope": project}],
        "pack_dependencies": [
            {"capability": BRANCH_GRAPH_QUERY, "kind": "query"},
            {"capability": UNSERVED_CAPABILITY},
        ],
    }
    await _request(owner, {"type": "addon_unregister", "identity": identity}, timeout)
    await _request(owner, {"type": "addon_release", "identity": identity}, timeout)

    print("\n== 15. A manifest declares the pack capabilities the add-on calls ==")
    registered = _expect_reply_type(
        await _request(
            owner,
            {
                "type": "addon_register",
                "identity": identity,
                "label": "Demo Pack-Dependent Add-on",
                "manifest": manifest,
            },
            timeout,
        ),
        "addon_registered",
        "15",
    )
    report = registered.get("pack_dependency_report")
    if report is None:
        _fail("15", "a pack_dependency_report on the registration reply", registered)
    print("   the registration reply reports on the declaration:")
    _show(report)
    if report.get("workspaces"):
        _fail(
            "15",
            "zero workspaces evaluated for an add-on that holds no grant yet",
            report,
            "scope comes from the identity's grants, and it has none",
        )
    print("   no workspace was evaluated: the add-on holds no grant naming one yet")
    print("   -- and declaring a dependency did not create one:")
    grants_view = _show(await _request(
        owner, {"type": "list_addon_grants", "identity": identity}, timeout
    ))
    if grants_view.get("grants") != []:
        _fail(
            "15",
            "zero grants after registering a manifest declaring pack dependencies",
            grants_view,
            "a pack dependency is a prerequisite reported on, never a grant",
        )

    print("\n== 16. Once scoped, the report names the pack serving each dependency ==")
    _expect_reply_type(
        await _request(
            owner,
            {
                "type": "addon_grant_add",
                "identity": identity,
                "capability": "read",
                "scope": project,
            },
            timeout,
        ),
        "addon_grant_added",
        "16",
    )
    rechecked = _expect_reply_type(
        await _request(
            owner,
            {"type": "list_addon_pack_dependencies", "identity": identity},
            timeout,
        ),
        "addon_pack_dependencies",
        "16",
    )
    report = rechecked.get("pack_dependency_report") or {}
    print(f"   re-checked against {project} and the packs installed in it:")
    _show(report)
    served = _dependency_outcome(report, BRANCH_GRAPH_QUERY)
    unserved = _dependency_outcome(report, UNSERVED_CAPABILITY)
    if served is None or served.get("served_by") != REFERENCE_PACK:
        _fail(
            "16",
            f"{BRANCH_GRAPH_QUERY} reported as served by the {REFERENCE_PACK} pack",
            report,
            f"is the {REFERENCE_PACK} pack installed in the demo workspace? "
            "`demo/setup.sh` installs it",
        )
    if unserved is None or unserved.get("served_by") is not None:
        _fail(
            "16",
            f"{UNSERVED_CAPABILITY} reported as served by no installed pack",
            report,
        )
    print(
        f"   {BRANCH_GRAPH_QUERY}: served by pack {served['served_by']} -- "
        f"{UNSERVED_CAPABILITY}: no installed pack serves it"
    )
    print("   the unserved half is the operator's cue to install a pack that does")
    await _request(owner, {"type": "addon_unregister", "identity": identity}, timeout)
    await _request(owner, {"type": "addon_release", "identity": identity}, timeout)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Governed add-on authentication, authorization and capability demo client"
    )
    parser.add_argument("--url", default="ws://127.0.0.1:8765")
    parser.add_argument("--owner-id-token", dest="owner_id_token", default=None)
    parser.add_argument("--owner-session-token", dest="owner_session_token", default=None)
    parser.add_argument(
        "--addon-id-token",
        dest="addon_id_token",
        required=True,
        help="ID token the add-on authenticates with. Must resolve to a different "
             "identity than the owner connection.",
    )
    parser.add_argument(
        "--addon-identity",
        required=True,
        help="Identity the add-on authenticates as (its verified email)",
    )
    parser.add_argument(
        "--project",
        default=None,
        help="Project id the add-on is scoped to. Defaults to the first registered project.",
    )
    parser.add_argument("--timeout", default=10.0, type=float)
    return parser.parse_args(argv)


def main() -> None:
    try:
        asyncio.run(_run_flow(_parse_args()))
    except DemoAbort as exc:
        print(f"\nDEMO ABORTED: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
