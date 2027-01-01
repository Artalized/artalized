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

"""The demo's add-on capability path, executed against a real running server.

``demo/scripts/addon_capability_demo.py`` is the platform's standing regression
gate for the claim the open add-on ecosystem exists to support: a governed
add-on reading a *pack-provided* capability over a live authenticated
connection. These tests run the demo client's own stage function -- not a
re-implementation of it -- against a real in-process server serving this
repository's real ``reference`` pack out of a real git repository, with the
server's own watch poller running. When this test and the demo disagree, one of
them is broken and the run says which.

The gate's second promise is that it *fails* when the behaviour is absent, so
the misconfigurations an operator actually hits -- no grant, no pack, a watch
that never fires -- are each driven here and asserted to abort by name rather
than to narrate a passing-looking run.
"""

import argparse
import asyncio
import importlib
import importlib.util
import json
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import pytest
import websockets
import websockets.protocol

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capabilities import Capability
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

REPO_ROOT = Path(__file__).resolve().parents[3]
DEMO_SCRIPT = REPO_ROOT / "demo" / "scripts" / "addon_capability_demo.py"

OWNER_EMAIL = "owner@example.com"
ADDON_EMAIL = "atlas@addons.example"
OWNER_TOKEN = "demo-owner-token"
ADDON_TOKEN = "demo-addon-token"

# The demo waits on a pushed update produced by the server's own 1 Hz watch
# poller, so the budget here spans several poll cycles plus a handler
# subprocess. Generous on purpose: a tight bound would make an unrelated slow
# machine look like a broken watch.
DEMO_TIMEOUT_SECONDS = 20.0


def _load_demo_module():
    """Import the shipped demo client by path.

    ``demo/scripts`` is not a package and is not on the path, so the module is
    loaded from its file. Loading the real script is the whole point: a copy of
    its logic here would pass while the script an operator runs was broken.
    """
    spec = importlib.util.spec_from_file_location("addon_capability_demo", DEMO_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


demo = _load_demo_module()


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == ADDON_TOKEN:
            return VerifiedIdentity(user_sub="addon-sub", email=ADDON_EMAIL)
        if id_token == OWNER_TOKEN:
            return VerifiedIdentity(user_sub="owner-sub", email=OWNER_EMAIL)
        raise TokenVerificationError(f"invalid token: {id_token!r}")


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


@dataclass
class _Fixture:
    api: WebSocketAPI
    project_id: str
    workspace: Path
    url: str


def _git(repo: Path, *arguments: str) -> None:
    subprocess.run(["git", *arguments], cwd=str(repo), check=True, capture_output=True, text=True)


def _install_reference_pack(workspace: Path) -> None:
    """Install this repository's real `reference` pack, through the engine's deploy path."""
    if str(REPO_ROOT / "pipeline") not in sys.path:
        sys.path.insert(0, str(REPO_ROOT / "pipeline"))
    deploy = importlib.import_module("artalized_pipeline.deploy")
    deploy.deploy_pack(REPO_ROOT, "reference", workspace)


def _seed_repository(workspace: Path) -> None:
    """Seed a branch topology, as `demo/setup.sh` seeds the demo workspace."""
    (workspace / ".artalized").mkdir(parents=True)
    _git(workspace, "init", "--initial-branch=main")
    _git(workspace, "config", "user.email", "test@example.com")
    _git(workspace, "config", "user.name", "Test")
    (workspace / "README.md").write_text("demo sandbox\n")
    _git(workspace, "add", ".")
    _git(workspace, "commit", "-m", "chore: demo workspace base")
    for branch in ("develop", "feature/login", "hotfix/crash"):
        _git(workspace, "branch", branch)


@pytest.fixture
async def fixture(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    session_store = SessionStore(tmp_path / "sessions.db")
    session_store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    # RunMonitorStore is not tracked for teardown: it opens a connection per call
    # under a `with` block and holds no handle to close, unlike the two stores
    # below which own a long-lived connection each.
    api = WebSocketAPI(
        registry,
        store,
        runner,
        ProjectRegistry(store),
        _NoopDeployer(),
        RunMonitorStore(db_path=tmp_path / "state.db"),
        artalized_root=tmp_path,
        verifier=_FakeVerifier(),
        session_store=session_store,
    )
    # The watch poller is deliberately left running: the demo waits for an
    # unrequested push, which is exactly the behaviour the background loop
    # provides in production. Driving the check by hand here would verify a
    # path no operator runs.
    await api.start(host="127.0.0.1", port=0)

    workspace = tmp_path / "workspace"
    _seed_repository(workspace)
    _install_reference_pack(workspace)
    project = ProjectRegistry(store).register("Artalized Demo", str(workspace))
    api._store.register_addon_identity(ADDON_EMAIL, "Demo Add-on")

    port = api._server.sockets[0].getsockname()[1]
    yield _Fixture(
        api=api,
        project_id=project.id,
        workspace=workspace,
        url=f"ws://127.0.0.1:{port}",
    )
    await api.stop()
    session_store.close()
    store.close()


def _grant_read(fixture: _Fixture, scope: str) -> None:
    fixture.api._store.grant_addon_capability(ADDON_EMAIL, Capability.READ, scope)


def _demo_args(fixture: _Fixture) -> argparse.Namespace:
    """The parsed command line the documented invocation produces."""
    return argparse.Namespace(
        url=fixture.url,
        owner_id_token=OWNER_TOKEN,
        owner_session_token=None,
        addon_id_token=ADDON_TOKEN,
        addon_identity=ADDON_EMAIL,
        project=None,
        timeout=DEMO_TIMEOUT_SECONDS,
    )


@asynccontextmanager
async def _connections(fixture: _Fixture):
    """An owner and an add-on connection, opened the way the demo opens them.

    A context manager rather than a plain factory so a failing assertion in the
    test body still closes both sockets. Left to trailing `await ws.close()`
    calls, a failure would leave two live sessions for `api.stop()` to tear down
    in teardown, and the task-destroyed and ResourceWarning noise that produces
    buries the assertion the run is trying to report.
    """
    args = _demo_args(fixture)
    owner = await demo._connect_owner(args, DEMO_TIMEOUT_SECONDS)
    addon, reply = await demo._connect_addon(args, DEMO_TIMEOUT_SECONDS)
    try:
        assert reply["principal"] == "addon"
        yield args, owner, addon
    finally:
        await addon.close()
        await owner.close()


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


def _workspace_branches(workspace: Path) -> set[str]:
    completed = subprocess.run(
        ["git", "for-each-ref", "--format=%(refname:short)", "refs/heads"],
        cwd=str(workspace),
        capture_output=True,
        text=True,
        check=True,
    )
    return {line.strip() for line in completed.stdout.splitlines() if line.strip()}


# ---------------------------------------------------------------------------
# The path the requirement exists to make runnable
# ---------------------------------------------------------------------------


class TestTheCapabilityStage:
    async def test_a_granted_addon_reads_and_streams_the_packs_capability(
        self, fixture, capsys
    ) -> None:
        """The whole path: query, printed graph, subscription, live update."""
        _grant_read(fixture, fixture.project_id)
        async with _connections(fixture) as (args, owner, addon):
            await demo._demonstrate_pack_capabilities(
                args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
            )

            printed = capsys.readouterr().out

        # The served graph was printed, and it is this repository's graph.
        for branch in _workspace_branches(fixture.workspace):
            assert branch in printed
        # The pushed update carried the branch created after the snapshot. Read
        # only what was printed after the pushed-graph heading: the branch name
        # also appears in the earlier "creating branch" narration, so asserting
        # against the whole capture would pass on a subscription that pushed
        # nothing at all.
        _, _, pushed = printed.partition("...pushes a fresh graph, unrequested:")
        assert pushed, "the pushed-graph heading was never printed"
        assert demo.LIVE_UPDATE_BRANCH in pushed

    async def test_it_leaves_the_workspace_exactly_as_it_found_it(self, fixture) -> None:
        """A regression gate that mutates the workspace is not re-runnable."""
        _grant_read(fixture, fixture.project_id)
        before = _workspace_branches(fixture.workspace)
        async with _connections(fixture) as (args, owner, addon):
            await demo._demonstrate_pack_capabilities(
                args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
            )

        assert _workspace_branches(fixture.workspace) == before

    async def test_it_runs_twice_over_a_branch_a_previous_run_abandoned(self, fixture) -> None:
        """A run interrupted mid-subscription must not poison the next one."""
        _grant_read(fixture, fixture.project_id)
        _git(fixture.workspace, "branch", demo.LIVE_UPDATE_BRANCH)
        async with _connections(fixture) as (args, owner, addon):
            await demo._demonstrate_pack_capabilities(
                args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
            )

        assert demo.LIVE_UPDATE_BRANCH not in _workspace_branches(fixture.workspace)


class TestTheSubscriptionStageTearsItselfDown:
    """Step 6's teardown, which has three jobs and must do all of them.

    The branch is dropped, the watcher's own socket is closed, and neither is
    allowed to cost the stage the loop it shares with the still-open owner and
    add-on connections.
    """

    async def _run_stage(self, fixture, monkeypatch) -> tuple:
        """Drive the stage, handing back the watcher socket it opened.

        The recorder is installed *inside* `_connections`, after that helper has
        opened the stage's owner and add-on connections through the real
        `_connect_addon`. Patched any earlier it would also capture the add-on
        socket -- which `_connections` closes itself -- and a close assertion
        would then read a socket this stage's teardown never touches and pass
        against a teardown that closes nothing.
        """
        opened = []
        connect_addon = demo._connect_addon

        async def _record(*arguments, **keywords):
            connection, reply = await connect_addon(*arguments, **keywords)
            opened.append(connection)
            return connection, reply

        raised = None
        async with _connections(fixture) as (args, owner, addon):
            monkeypatch.setattr(demo, "_connect_addon", _record)
            try:
                await demo._demonstrate_pack_capabilities(
                    args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
                )
            except demo.DemoAbort as abort:
                raised = abort

        assert len(opened) == 1, "the stage did not open exactly one watcher socket"
        return opened[0], raised

    async def test_a_failing_restore_still_closes_the_watcher_socket(
        self, fixture, monkeypatch
    ) -> None:
        """A git that cannot run must not cost the stage its socket close.

        `_run_git` turns a hung or unrunnable git into `DemoAbort`, and the
        restore is the first thing the teardown does. Left unguarded, that abort
        would skip the close and leave the watcher's server-side add-on session
        lingering -- a leak the run reports as transport noise several steps
        later, nowhere near its cause.
        """
        _grant_read(fixture, fixture.project_id)
        real_drop = demo._drop_branch
        calls = []

        def _fail_the_restore(workspace: str, branch: str) -> None:
            calls.append(branch)
            if len(calls) > 1:
                raise demo.DemoAbort("git could not run")
            real_drop(workspace, branch)

        monkeypatch.setattr(demo, "_drop_branch", _fail_the_restore)
        watcher, raised = await self._run_stage(fixture, monkeypatch)

        assert len(calls) == 2, "the teardown never attempted the restore"
        assert watcher.state is websockets.protocol.State.CLOSED

    async def test_a_failing_restore_does_not_replace_the_step_abort(
        self, fixture, monkeypatch
    ) -> None:
        """AC-004: the operator is shown the step that failed, not the teardown.

        A restore that raises out of the teardown while a step abort is
        propagating would swap a named step-6 failure for a git message, so the
        operator debugs the wrong thing.
        """
        _grant_read(fixture, fixture.project_id)
        real_drop = demo._drop_branch
        calls = []

        def _fail_the_restore(workspace: str, branch: str) -> None:
            calls.append(branch)
            if len(calls) > 1:
                raise demo.DemoAbort("git could not run")
            real_drop(workspace, branch)

        async def _abort_the_wait(*arguments, **keywords):
            raise demo.DemoAbort("step 6: the update never arrived")

        monkeypatch.setattr(demo, "_drop_branch", _fail_the_restore)
        monkeypatch.setattr(demo, "_await_pack_update", _abort_the_wait)
        watcher, raised = await self._run_stage(fixture, monkeypatch)

        assert raised is not None, "the step abort never reached the caller"
        assert "step 6" in str(raised)
        assert "git could not run" not in str(raised)
        # ...and the socket is still closed on this path too.
        assert watcher.state is websockets.protocol.State.CLOSED

    async def test_the_restore_runs_off_the_event_loop(self, fixture, monkeypatch) -> None:
        """The teardown also runs on the success path, where the loop still matters.

        Steps 7-14 continue on the owner and add-on connections this stage
        leaves open, so a restore left on the loop can stall them past the
        websockets keepalive budget and get them dropped by the server -- the
        exact reason every other git call in the stage runs through
        `asyncio.to_thread`.
        """
        _grant_read(fixture, fixture.project_id)
        real_drop = demo._drop_branch
        threads = []

        def _record_thread(workspace: str, branch: str) -> None:
            threads.append(threading.current_thread())
            real_drop(workspace, branch)

        monkeypatch.setattr(demo, "_drop_branch", _record_thread)
        async with _connections(fixture) as (args, owner, addon):
            await demo._demonstrate_pack_capabilities(
                args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
            )

        assert len(threads) == 2, "the stage did not drop the branch twice"
        assert threading.main_thread() not in threads


class TestTheGrantIsWhatUnlocksIt:
    async def test_one_unchanged_request_is_refused_then_served(self, fixture) -> None:
        """The demo's own request object, sent twice on one connection.

        Nothing about the connection changes between the two sends -- same
        socket, same token, same message -- so the grant is the only thing that
        can account for the different outcome.
        """
        async with _connections(fixture) as (args, owner, addon):
            request = demo._branch_graph_query(fixture.project_id)

            refused = await _send_recv(addon, dict(request))
            _grant_read(fixture, fixture.project_id)
            served = await _send_recv(addon, dict(request))

            assert refused["code"] == "not_authorized"
            assert refused["reason"] == "capability_not_granted"
            assert served["type"] == "pack.query.result"
            assert {b["name"] for b in served["result"]["branches"]} == _workspace_branches(
                fixture.workspace
            )

    async def test_a_grant_on_another_workspace_does_not_unlock_it(self, fixture) -> None:
        _grant_read(fixture, "some-other-project")
        async with _connections(fixture) as (args, owner, addon):
            refused = await _send_recv(addon, demo._branch_graph_query(fixture.project_id))

            assert refused["reason"] == "capability_not_granted"


# ---------------------------------------------------------------------------
# The gate fails loudly, or it is not a gate
# ---------------------------------------------------------------------------


class TestItFailsLoudly:
    async def test_an_ungranted_addon_aborts_the_stage_naming_the_step(self, fixture) -> None:
        async with _connections(fixture) as (args, owner, addon):
            with pytest.raises(demo.DemoAbort) as raised:
                await demo._demonstrate_pack_capabilities(
                    args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
                )

            message = str(raised.value)
            assert "step 5" in message
            assert "pack.query.result" in message
            assert "capability_not_granted" in message

    async def test_a_missing_pack_aborts_rather_than_narrating(self, fixture) -> None:
        _grant_read(fixture, fixture.project_id)
        declaration = (
            fixture.workspace / ".artalized" / "packs-fetched" / "reference" / "capabilities.json"
        )
        declaration.unlink()
        async with _connections(fixture) as (args, owner, addon):
            with pytest.raises(demo.DemoAbort) as raised:
                await demo._demonstrate_pack_capabilities(
                    args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
                )

            assert "step 5" in str(raised.value)

    async def test_a_served_graph_that_is_not_the_workspaces_aborts(
        self, fixture, tmp_path, monkeypatch
    ) -> None:
        """AC-001's central claim, driven in the negative.

        Step 5 only demonstrates that the pack read the workspace it was
        addressed to because it compares the served graph against that
        workspace's own refs. Without a test that makes the two disagree, that
        comparison could be deleted and every other test here would still pass
        while the run silently stopped checking anything.

        The disagreement is produced the way a real one occurs -- the graph is
        served from one repository and checked against another -- rather than by
        stubbing the comparison itself.
        """
        _grant_read(fixture, fixture.project_id)
        elsewhere = tmp_path / "elsewhere"
        _seed_repository(elsewhere)
        _git(elsewhere, "branch", "only/here")

        async def _resolve_elsewhere(ws, project_id: str, timeout: float) -> str:
            return str(elsewhere)

        monkeypatch.setattr(demo, "_resolve_workspace_path", _resolve_elsewhere)

        async with _connections(fixture) as (args, owner, addon):
            with pytest.raises(demo.DemoAbort) as raised:
                await demo._demonstrate_pack_capabilities(
                    args, owner, addon, fixture.project_id, DEMO_TIMEOUT_SECONDS
                )

        message = str(raised.value)
        assert "step 5" in message
        # Both lists are named: the refs that were expected, and what was served.
        assert "only/here" in message
        assert "'served'" in message

    async def test_a_workspace_that_is_not_a_repository_aborts(self, tmp_path) -> None:
        with pytest.raises(demo.DemoAbort) as raised:
            demo._workspace_branches(str(tmp_path))

        assert "not a readable git repository" in str(raised.value)

    async def test_an_update_that_never_arrives_aborts_naming_the_branch(self, fixture) -> None:
        """The watch not firing is the failure this wait exists to surface."""
        _grant_read(fixture, fixture.project_id)
        async with _connections(fixture) as (args, owner, addon):
            watcher, _ = await demo._connect_addon(args, DEMO_TIMEOUT_SECONDS)
            try:
                with pytest.raises(demo.DemoAbort) as raised:
                    await demo._await_pack_update(
                        watcher, fixture.project_id, "never/created", 0.3, "6"
                    )

                message = str(raised.value)
                assert "never/created" in message
                assert "step 6" in message
            finally:
                await watcher.close()

    async def test_a_server_closed_subscription_aborts_naming_the_step(self, fixture) -> None:
        """A revoked or restarted server ends the wait by name, not by traceback.

        `_await_pack_update` is the only place the demo blocks on an unrequested
        push, so it is the place a connection dropped mid-wait surfaces. Left
        uncaught, `ConnectionClosed` escapes `main()` and the operator sees a
        stack trace where every other failure in this file prints a named step.
        """
        _grant_read(fixture, fixture.project_id)
        async with _connections(fixture) as (args, owner, addon):
            watcher, _ = await demo._connect_addon(args, DEMO_TIMEOUT_SECONDS)
            await watcher.close()

            with pytest.raises(demo.DemoAbort) as raised:
                await demo._await_pack_update(
                    watcher, fixture.project_id, "never/created", 5.0, "6"
                )

            message = str(raised.value)
            assert "step 6" in message
            assert "closed the subscription" in message


# ---------------------------------------------------------------------------
# The frame predicates the wait is built on
# ---------------------------------------------------------------------------


def _update(**overrides) -> dict:
    frame = {
        "type": "pack.update",
        "project_id": "p1",
        "pack": demo.REFERENCE_PACK,
        "capability": demo.BRANCH_GRAPH_SUBSCRIBE,
        "result": {"branches": [{"name": "main"}, {"name": "topic"}]},
    }
    frame.update(overrides)
    return frame


class TestUpdateRecognition:
    def test_it_accepts_an_addressed_update_carrying_the_branch(self) -> None:
        assert demo._update_carries(_update(), "p1", "topic") is True

    @pytest.mark.parametrize(
        "frame, reason",
        [
            (_update(type="pack.subscribed"), "a different frame type"),
            (_update(project_id="p2"), "another workspace"),
            (_update(pack="other"), "another pack"),
            (_update(capability=demo.BRANCH_GRAPH_QUERY), "the query capability"),
            (_update(result={"branches": []}), "an empty graph"),
            (_update(result={}), "no branches key"),
            (_update(result="branches"), "a non-object result"),
            (_update(result={"branches": ["topic"]}), "unstructured branch entries"),
        ],
    )
    def test_it_rejects(self, frame: dict, reason: str) -> None:
        assert demo._update_carries(frame, "p1", "topic") is False, reason


class TestResultShapeAssertions:
    def test_it_returns_the_branch_records_of_a_well_formed_result(self) -> None:
        assert demo._expect_branch_graph(_update(), "6") == [{"name": "main"}, {"name": "topic"}]

    @pytest.mark.parametrize(
        "frame",
        [
            _update(result={}),
            _update(result={"branches": "main"}),
            _update(result={"branches": [{"commit": "abc"}]}),
            {"type": "error", "code": "handler_failed"},
        ],
    )
    def test_it_rejects_anything_that_is_not_the_handlers_output(self, frame: dict) -> None:
        with pytest.raises(demo.DemoAbort):
            demo._expect_branch_graph(frame, "6")

    def test_it_rejects_a_result_addressed_to_another_capability(self) -> None:
        reply = {
            "type": "pack.query.result",
            "project_id": "p1",
            "pack": demo.REFERENCE_PACK,
            "capability": "something-else",
            "result": {"branches": []},
        }

        with pytest.raises(demo.DemoAbort):
            demo._expect_pack_query_result(reply, "p1", "5")


class TestThePackDependencyStage:
    """Sections 15-16 against a real server with the real `reference` pack."""

    async def test_registration_reports_the_declaration_and_grants_nothing(
        self, fixture, capsys
    ) -> None:
        args = _demo_args(fixture)
        owner = await demo._connect_owner(args, DEMO_TIMEOUT_SECONDS)
        try:
            await demo._demonstrate_pack_dependencies(
                owner, fixture.project_id, DEMO_TIMEOUT_SECONDS
            )
        finally:
            await owner.close()

        printed = capsys.readouterr().out
        assert "no workspace was evaluated" in printed
        assert f"served by pack {demo.REFERENCE_PACK}" in printed
        assert "no installed pack serves it" in printed

    async def test_the_reference_pack_really_serves_the_declared_dependency(self, fixture) -> None:
        """The served half is the pack's own declaration, not a fixture."""
        identity = "demo-pack-dependency-addon"
        fixture.api._store.register_addon_identity(identity, "Demo")
        fixture.api._store.grant_addon_capability(identity, Capability.READ, fixture.project_id)
        args = _demo_args(fixture)
        owner = await demo._connect_owner(args, DEMO_TIMEOUT_SECONDS)
        try:
            await _send_recv(
                owner,
                {
                    "type": "addon_register",
                    "identity": identity,
                    "manifest": {
                        "manifest_version": 1,
                        "addon": identity,
                        "name": "Demo",
                        "version": "0.1.0",
                        "api_major": 1,
                        "capabilities": [],
                        "pack_dependencies": [
                            {"capability": demo.BRANCH_GRAPH_QUERY, "kind": "query"},
                            {
                                "capability": demo.BRANCH_GRAPH_SUBSCRIBE,
                                "kind": "subscribe",
                            },
                            {"capability": demo.UNSERVED_CAPABILITY},
                        ],
                    },
                },
            )
            response = await _send_recv(
                owner,
                {
                    "type": "list_addon_pack_dependencies",
                    "identity": identity,
                },
            )
        finally:
            await owner.close()

        report = response["pack_dependency_report"]
        served = {
            entry["capability"]: entry["workspaces"][0]["served_by"]
            for entry in report["dependencies"]
        }
        assert served == {
            demo.BRANCH_GRAPH_QUERY: demo.REFERENCE_PACK,
            demo.BRANCH_GRAPH_SUBSCRIBE: demo.REFERENCE_PACK,
            demo.UNSERVED_CAPABILITY: None,
        }


class TestTheRequestBuilders:
    def test_the_query_addresses_the_reference_packs_query_capability(self) -> None:
        assert demo._branch_graph_query("p1") == {
            "type": "pack.query",
            "project_id": "p1",
            "pack": "reference",
            "capability": "branch-graph",
        }

    def test_the_subscription_addresses_its_watch_driven_twin(self) -> None:
        assert demo._branch_graph_subscription("p1") == {
            "type": "pack.subscribe",
            "project_id": "p1",
            "pack": "reference",
            "capability": "branch-graph-live",
        }

    def test_the_subscription_carries_no_parameters(self) -> None:
        """A subscribe capability is parameterless; sending params is refused."""
        assert "params" not in demo._branch_graph_subscription("p1")


async def test_websockets_is_the_only_dependency_the_demo_needs() -> None:
    """The demo is runnable from a plain checkout, not only from the dev venv."""
    assert websockets is not None
    assert not hasattr(demo, "requests")
    assert asyncio.iscoroutinefunction(demo._demonstrate_pack_capabilities)
