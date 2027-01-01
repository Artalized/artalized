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

import asyncio
import json
import sqlite3
from pathlib import Path

import pytest
import websockets

from artalized_server.auth import TokenVerificationError, VerifiedIdentity
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.state import PipelineStatus


class _FakeVerifier:
    """Test verifier: 'good' tokens succeed, anything else raises."""

    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="test-user", email="test@example.com")
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


class _FakeDeployer:
    """Minimal deployer for server-level tests that avoid real subprocess calls."""

    def is_git_repo(self, path: Path) -> bool:
        return (path / ".git").exists()

    def git_init(self, path: Path) -> None:
        (path / ".git").mkdir(exist_ok=True)

    def base_deploy(self, path: Path) -> None:
        artalized = path / ".artalized"
        artalized.mkdir(exist_ok=True)
        (artalized / "schemas").mkdir(exist_ok=True)
        (artalized / "scripts").mkdir(exist_ok=True)
        (artalized / "VERSION").write_text("0.1.0\n")
        (artalized / "schemas" / "pipeline.schema.json").write_text("{}")
        (artalized / "scripts" / "check-version.sh").write_text("#!/bin/sh\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        for name in pack_names:
            pack_dir = path / ".artalized" / "packs" / name
            pack_dir.mkdir(parents=True, exist_ok=True)
            (pack_dir / "manifest.json").write_text(
                json.dumps({"name": name, "supported_artalized_version": "0.1.0"})
            )
        return list(pack_names)

    def install_declared_packs(self, path: Path) -> list[str]:
        # No-op in server-level tests: dependency resolution is covered by
        # test_api.py; these tests focus on server lifecycle and registration
        # flows where declared-pack install is a transparent no-op.
        return []


@pytest.fixture
async def server(tmp_path):
    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        verifier=_FakeVerifier(),
    )
    await s.start()
    yield s
    await s.stop()


def _port(server: Server) -> int:
    return server._api._server.sockets[0].getsockname()[1]


async def _connect(server: Server):
    """Open a WS connection to the server AND complete the auth handshake."""
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(server)}")
    await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
    resp = json.loads(await ws.recv())
    assert resp["type"] == "auth_ok", f"Auth handshake failed: {resp}"
    return ws


async def _connect_unauthed(server: Server):
    return await websockets.connect(f"ws://127.0.0.1:{_port(server)}")


def _seed_node_run(
    server: Server,
    *,
    run_id: str,
    node_run_id: str,
    node_id: str,
    short_id: str | None = None,
    variable_scope: str | None = None,
) -> None:
    """Insert a minimal `node_runs` row so the HITL broadcast can resolve
    `node_run_id → node_id`. In production the engine writes this row before
    the HITL script inserts the hitl_items row; tests have to do it by hand.

    REQ-PIPELINE-029: pass ``short_id`` to model a node that declared a
    ``uuid:`` sibling in YAML (``node_id`` is the UUID storage key,
    ``short_id`` is the author-facing alias keying the DAG snapshot).

    REQ-PIPELINE-030: pass ``variable_scope`` to model which side of the
    subpipeline boundary the row is on — the bare run id for the invoking
    pipeline's own node, ``<run_id>/<invocation_key>`` for a subpipeline's.
    """
    import sqlite3

    with sqlite3.connect(str(server._run_monitor._db_path)) as conn:
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, variable_scope) "
            "VALUES (?, ?, ?, ?, 'running', '2026-01-01T00:00:00Z', ?)",
            (node_run_id, run_id, node_id, short_id, variable_scope),
        )
        conn.commit()


async def test_headless_execution(server):
    """TC-001: Server starts and executes a pipeline without any UI session attached."""
    record = server._registry.register("/ws", "pipeline.yaml")

    await server._runner.run(record.id)

    result = server._registry.get(record.id)
    assert result.status == PipelineStatus.COMPLETED


async def test_server_starts_without_client(server):
    """TC-001 / TC-004: Server is up and running with no WebSocket client connected."""
    assert server._poller.running
    assert server._api._server is not None


async def test_no_client_execution(server):
    """TC-004: Pipeline completes when no UI client is ever connected."""
    record = server._registry.register("/ws", "pipeline.yaml")
    assert len(server._api._clients) == 0

    await server._runner.run(record.id)

    result = server._registry.get(record.id)
    assert result.status == PipelineStatus.COMPLETED


async def test_execution_continues_after_client_disconnect(server):
    """TC-004: Server continues executing after the only client disconnects."""
    ws = await _connect(server)
    await asyncio.sleep(0.05)
    await ws.close()
    await asyncio.sleep(0.05)

    record = server._registry.register("/ws", "pipeline.yaml")
    await server._runner.run(record.id)

    result = server._registry.get(record.id)
    assert result.status == PipelineStatus.COMPLETED


async def test_hitl_item_pushed_to_connected_client(server):
    """TC-001 / TC-003: HitL item surfaced to connected WebSocket client via server push.

    The push carries the minimal envelope (run_id, node_id, node_run_id,
    node_label, created_at) without the full prompt body (AC-001). The
    `node_id` is the stable DAG node identifier resolved from the
    corresponding `node_runs` row so UI clients can key pending items by
    the same id they receive in `runs.dag`.
    """
    from artalized_server.state import HitLItem

    record = server._registry.register("/ws", "pipeline.yaml")
    # Seed a node_runs row so the broadcast can resolve node_run_id → node_id.
    # In production this row is written by the engine before the HITL script
    # inserts the hitl_items row.
    _seed_node_run(server, run_id="run-push", node_run_id="nr-push", node_id="dag-deploy")
    item = HitLItem.new(
        record.id,
        "Deploy to production?",
        run_id="run-push",
        node_run_id="nr-push",
        node_label="deploy gate",
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        # Manually trigger a poll cycle
        await server._poller._poll_once()
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert msg["type"] == "hitl.pending"
    assert msg["run_id"] == "run-push"
    assert msg["node_id"] == "dag-deploy"
    assert msg["node_run_id"] == "nr-push"
    assert msg["node_label"] == "deploy gate"
    assert "created_at" in msg
    assert "content" not in msg


async def test_hitl_pending_uses_short_id_when_storage_key_is_uuid(server):
    """REQ-UI-044 FB-001: hitl.pending must carry the short id, not the
    engine storage key, so the UI's lookup against the `runs.dag` snapshot
    (which keys nodes by short id) matches. For REQ-PIPELINE-029 nodes the
    storage key is a UUID that the snapshot never sees.
    """
    from artalized_server.state import HitLItem

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(
        server,
        run_id="run-uuid",
        node_run_id="nr-uuid",
        node_id="0f421129-3d96-464c-acbe-07f7910833ae",
        short_id="hitl_source_branch",
    )
    item = HitLItem.new(
        record.id,
        "Pick the source branch?",
        run_id="run-uuid",
        node_run_id="nr-uuid",
        node_label="Source Branch",
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert msg["type"] == "hitl.pending"
    # The wire payload must carry the short id (matches the DAG snapshot),
    # not the UUID storage key.
    assert msg["node_id"] == "hitl_source_branch"
    assert msg["short_id"] == "hitl_source_branch"
    assert msg["node_run_id"] == "nr-uuid"


async def test_hitl_pending_broadcast_carries_the_raising_rows_variable_scope(server):
    """REQ-PIPELINE-030 AC-010 / bug-022: the LIVE `hitl.pending` broadcast
    carries the boundary discriminator, exactly as `node_run_state_changed`
    and `node.output_chunk` do.

    `hitl.pending` is keyed by DAG node id and broadcast for every pending item
    of the run, a subpipeline's included. A node id may name a row on either
    side of the boundary, so without this tag a node-id-keyed consumer has
    nothing to reject the other side with.
    """
    from artalized_server.state import HitLItem

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(
        server,
        run_id="run-scope",
        node_run_id="nr-scope-sub",
        node_id="check",
        variable_scope="run-scope/sub",
    )
    item = HitLItem.new(
        record.id,
        "Approve the inner check?",
        run_id="run-scope",
        node_run_id="nr-scope-sub",
        node_label="check",
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert msg["type"] == "hitl.pending"
    assert msg["node_id"] == "check"
    assert msg["variable_scope"] == "run-scope/sub"


async def test_runs_subscribe_replays_outstanding_hitl_items(server):
    """REQ-UI-044 FB-001: when a client subscribes to a run scope, the server
    must replay any HITL items already in the `pending` state. Without this
    replay, a client that opens the monitor *after* the HitlPoller has
    already broadcast `hitl.pending` for the live pause sees the node as
    `hitl_needed` in the DAG snapshot but never receives the node_run_id,
    so the inline input area can't render and submission is impossible.
    """
    from artalized_server.state import HitLItem

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(
        server,
        run_id="run-replay",
        node_run_id="nr-replay",
        node_id="0f421129-3d96-464c-acbe-07f7910833ae",
        short_id="hitl_source_branch",
    )
    item = HitLItem.new(
        record.id,
        "Pick the source branch?",
        run_id="run-replay",
        node_run_id="nr-replay",
        node_label="Source Branch",
    )
    # Persist as `pending` BEFORE the client connects, then drain the
    # poller-driven broadcast so only the replay-on-subscribe push remains
    # for the assertion below.
    await asyncio.to_thread(server._store.save_hitl_item, item)
    await server._poller._poll_once()

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await ws.send(
            json.dumps(
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": "run-replay",
                }
            )
        )
        ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))
        assert ack["type"] == "runs_subscribed"
        assert ack["scope"] == "run"

        # A run-scope subscribe also replays current run/node state
        # (REQ-CLI-012) before the HITL replay; skip those to assert on the
        # hitl.pending frame under test here.
        replay = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))
        while replay["type"] != "hitl.pending":
            replay = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))
        assert replay["type"] == "hitl.pending"
        assert replay["run_id"] == "run-replay"
        assert replay["node_id"] == "hitl_source_branch"
        assert replay["short_id"] == "hitl_source_branch"
        assert replay["node_run_id"] == "nr-replay"


async def test_full_hitl_round_trip(server):
    """TC-003 / TC-004: Push, hitl.get, hitl.respond.accept, node-run state transition."""
    from artalized_server.state import HitLItem, HitLStatus

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(server, run_id="run-rt", node_run_id="nr-rt", node_id="dag-approve")
    item = HitLItem.new(
        record.id,
        "Approve the deployment?",
        run_id="run-rt",
        node_run_id="nr-rt",
        node_label="approve",
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        push = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

        assert push["type"] == "hitl.pending"
        assert push["run_id"] == "run-rt"
        assert push["node_id"] == "dag-approve"

        # Fetch the full prompt via hitl.get
        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get",
                    "run_id": push["run_id"],
                    "node_run_id": push["node_run_id"],
                }
            )
        )
        chunk = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))
        assert chunk["type"] == "hitl.get_chunk"
        assert chunk["content"] == "Approve the deployment?"
        assert chunk["final"] is True

        # Submit the finalising accept (REQ-SERVER-021)
        await ws.send(
            json.dumps(
                {
                    "type": "hitl.respond.accept",
                    "run_id": push["run_id"],
                    "node_run_id": push["node_run_id"],
                    "turn_index": chunk["turn_index"],
                }
            )
        )
        ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert ack["type"] == "hitl.respond.accept_ok"

    stored = await asyncio.to_thread(server._store.get_hitl_item_by_node_run, "run-rt", "nr-rt")
    assert stored.status == HitLStatus.RESOLVED


# ----------------------------------------------------------------------
# REQ-SERVER-009: HITL rich prompt content extension
# ----------------------------------------------------------------------


async def test_hitl_get_chunk_attaches_content_blocks_on_final_chunk_only(server):
    """AC-001: content_blocks attaches once, on the final chunk of the turn."""
    from artalized_server.state import HitLItem

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(server, run_id="run-blocks", node_run_id="nr-blocks", node_id="dag-blocks")
    # Long enough to force two chunks at the 1024-byte chunk boundary.
    long_content = "x" * 1500
    blocks = [{"type": "text", "text": "structured prompt"}]
    item = HitLItem.new(
        record.id,
        long_content,
        run_id="run-blocks",
        node_run_id="nr-blocks",
        node_label="blocks",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)  # hitl.pending push

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get",
                    "run_id": "run-blocks",
                    "node_run_id": "nr-blocks",
                }
            )
        )
        first = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))
        second = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert first["final"] is False
    assert "content_blocks" not in first
    assert second["final"] is True
    assert second["content_blocks"] == blocks


async def test_hitl_get_chunk_omits_content_blocks_for_text_only_item(server):
    """Backward compatibility: a v1 text-only turn carries no content_blocks field."""
    from artalized_server.state import HitLItem

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(server, run_id="run-textonly", node_run_id="nr-textonly", node_id="dag-textonly")
    item = HitLItem.new(
        record.id,
        "Approve the deployment?",
        run_id="run-textonly",
        node_run_id="nr-textonly",
        node_label="approve",
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get",
                    "run_id": "run-textonly",
                    "node_run_id": "nr-textonly",
                }
            )
        )
        chunk = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert chunk["final"] is True
    assert "content_blocks" not in chunk


async def test_hitl_respond_accept_with_valid_selected_choice_resolves_item(server):
    """AC-002: a selected_choice matching an offered option is accepted."""
    from artalized_server.state import HitLItem, HitLStatus

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(server, run_id="run-choice", node_run_id="nr-choice", node_id="dag-choice")
    blocks = [
        {
            "type": "choice",
            "options": [
                {"label": "Mountains", "value": "mountains"},
                {"label": "Beach", "value": "beach"},
            ],
        }
    ]
    item = HitLItem.new(
        record.id,
        "Where to go?",
        run_id="run-choice",
        node_run_id="nr-choice",
        node_label="destination",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.respond.accept",
                    "run_id": "run-choice",
                    "node_run_id": "nr-choice",
                    "turn_index": 0,
                    "selected_choice": "beach",
                }
            )
        )
        ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert ack["type"] == "hitl.respond.accept_ok"
    stored = await asyncio.to_thread(
        server._store.get_hitl_item_by_node_run, "run-choice", "nr-choice"
    )
    assert stored.status == HitLStatus.RESOLVED
    assert stored.response == "beach"


async def test_hitl_respond_accept_with_invalid_selected_choice_returns_error(server):
    """AC-002: a selected_choice outside the offered options is refused, item stays open."""
    from artalized_server.state import HitLItem, HitLStatus

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(
        server, run_id="run-badchoice", node_run_id="nr-badchoice", node_id="dag-badchoice"
    )
    blocks = [{"type": "choice", "options": [{"label": "Mountains", "value": "mountains"}]}]
    item = HitLItem.new(
        record.id,
        "Where to go?",
        run_id="run-badchoice",
        node_run_id="nr-badchoice",
        node_label="destination",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.respond.accept",
                    "run_id": "run-badchoice",
                    "node_run_id": "nr-badchoice",
                    "turn_index": 0,
                    "selected_choice": "beach",
                }
            )
        )
        err = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert err["type"] == "error"
    assert err["code"] == "invalid_choice"
    assert err["field"] == "selected_choice"
    stored = await asyncio.to_thread(
        server._store.get_hitl_item_by_node_run, "run-badchoice", "nr-badchoice"
    )
    assert stored.status == HitLStatus.PENDING


async def test_hitl_respond_message_with_valid_selected_choice_persists_it(server):
    """AC-002: selected_choice on respond.message is appended to the persisted reply."""
    from artalized_server.state import HitLItem, ThreadType

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(
        server, run_id="run-msgchoice", node_run_id="nr-msgchoice", node_id="dag-msgchoice"
    )
    blocks = [{"type": "choice", "options": ["yes", "no"]}]
    item = HitLItem.new(
        record.id,
        "Confirm?",
        run_id="run-msgchoice",
        node_run_id="nr-msgchoice",
        node_label="confirm",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.respond.message",
                    "run_id": "run-msgchoice",
                    "node_run_id": "nr-msgchoice",
                    "turn_index": 0,
                    "response": "I'll go with",
                    "selected_choice": "yes",
                }
            )
        )
        ok = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert ok["type"] == "hitl.respond.message_ok"
    messages = await asyncio.to_thread(
        server._store.list_node_messages, record.id, "confirm", ThreadType.AGENT
    )
    assert messages[-1].content == "I'll go with\nyes"


async def test_hitl_respond_message_with_invalid_selected_choice_returns_error(server):
    """AC-002: a selected_choice outside the offered options is refused, no message persisted."""
    from artalized_server.state import HitLItem, ThreadType

    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(
        server, run_id="run-msgbadchoice", node_run_id="nr-msgbadchoice", node_id="dag-msgbadchoice"
    )
    blocks = [{"type": "choice", "options": ["yes", "no"]}]
    item = HitLItem.new(
        record.id,
        "Confirm?",
        run_id="run-msgbadchoice",
        node_run_id="nr-msgbadchoice",
        node_label="confirm",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.respond.message",
                    "run_id": "run-msgbadchoice",
                    "node_run_id": "nr-msgbadchoice",
                    "turn_index": 0,
                    "response": "I'll go with",
                    "selected_choice": "maybe",
                }
            )
        )
        err = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert err["type"] == "error"
    assert err["code"] == "invalid_choice"
    assert err["field"] == "selected_choice"
    messages = await asyncio.to_thread(
        server._store.list_node_messages, record.id, "confirm", ThreadType.AGENT
    )
    assert messages == []


async def test_hitl_get_file_ref_block_resolves_existing_workspace_artifact(server, tmp_path):
    """AC-003: a file_ref pointing to an existing workspace file resolves successfully."""
    from artalized_server.state import HitLItem

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "notes.txt").write_text("hello")

    record = server._registry.register(str(workspace), "pipeline.yaml")
    _seed_node_run(server, run_id="run-fileref", node_run_id="nr-fileref", node_id="dag-fileref")
    blocks = [{"type": "file_ref", "path": "notes.txt"}]
    item = HitLItem.new(
        record.id,
        "Review the notes",
        run_id="run-fileref",
        node_run_id="nr-fileref",
        node_label="review",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get",
                    "run_id": "run-fileref",
                    "node_run_id": "nr-fileref",
                }
            )
        )
        chunk = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert chunk["type"] == "hitl.get_chunk"
    assert chunk["content_blocks"] == blocks


async def test_hitl_get_file_ref_block_missing_artifact_returns_error(server, tmp_path):
    """AC-003: a file_ref pointing to a missing path returns artifact_not_found."""
    from artalized_server.state import HitLItem

    workspace = tmp_path / "workspace2"
    workspace.mkdir()

    record = server._registry.register(str(workspace), "pipeline.yaml")
    _seed_node_run(
        server, run_id="run-missingref", node_run_id="nr-missingref", node_id="dag-missingref"
    )
    blocks = [{"type": "file_ref", "path": "missing.txt"}]
    item = HitLItem.new(
        record.id,
        "Review the notes",
        run_id="run-missingref",
        node_run_id="nr-missingref",
        node_label="review",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get",
                    "run_id": "run-missingref",
                    "node_run_id": "nr-missingref",
                }
            )
        )
        err = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert err["type"] == "error"
    assert err["code"] == "artifact_not_found"


async def test_hitl_get_image_block_within_cap_serves_normally(server, monkeypatch):
    """AC-004: an image block within the configured cap is served normally."""
    import base64

    from artalized_server.state import HitLItem

    monkeypatch.setenv("ARTALIZED_HITL_IMAGE_MAX_BYTES", "100")
    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(server, run_id="run-img-ok", node_run_id="nr-img-ok", node_id="dag-img-ok")
    payload = base64.b64encode(b"x" * 10).decode()
    blocks = [{"type": "image", "mime_type": "image/png", "data": payload}]
    item = HitLItem.new(
        record.id,
        "Review the screenshot",
        run_id="run-img-ok",
        node_run_id="nr-img-ok",
        node_label="review",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get",
                    "run_id": "run-img-ok",
                    "node_run_id": "nr-img-ok",
                }
            )
        )
        chunk = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert chunk["type"] == "hitl.get_chunk"
    assert chunk["content_blocks"] == blocks


async def test_hitl_get_image_block_over_cap_returns_error(server, monkeypatch):
    """AC-004: an oversized image block returns content_block_too_large instead of the payload."""
    import base64

    from artalized_server.state import HitLItem

    monkeypatch.setenv("ARTALIZED_HITL_IMAGE_MAX_BYTES", "5")
    record = server._registry.register("/ws", "pipeline.yaml")
    _seed_node_run(server, run_id="run-img-big", node_run_id="nr-img-big", node_id="dag-img-big")
    payload = base64.b64encode(b"x" * 50).decode()
    blocks = [{"type": "image", "mime_type": "image/png", "data": payload}]
    item = HitLItem.new(
        record.id,
        "Review the screenshot",
        run_id="run-img-big",
        node_run_id="nr-img-big",
        node_label="review",
        content_blocks=blocks,
    )
    await asyncio.to_thread(server._store.save_hitl_item, item)

    async with await _connect(server) as ws:
        await asyncio.sleep(0.05)
        await server._poller._poll_once()
        await asyncio.wait_for(ws.recv(), timeout=1.0)

        await ws.send(
            json.dumps(
                {
                    "type": "hitl.get",
                    "run_id": "run-img-big",
                    "node_run_id": "nr-img-big",
                }
            )
        )
        err = json.loads(await asyncio.wait_for(ws.recv(), timeout=1.0))

    assert err["type"] == "error"
    assert err["code"] == "content_block_too_large"


async def test_auto_start_pipeline_reactivates_after_restart(tmp_path):
    """REQ-PIPELINE-015 AC-005: a pipeline whose YAML declares auto_start: true
    re-activates after a server restart, with no client and no manual trigger."""
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws-auto"
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    yaml_path = pipeline_dir / "dev.yaml"
    yaml_path.write_text(
        "pipeline:\n"
        "  id: t\n"
        ""
        "  auto_start: true\n"
        "  nodes:\n"
        "    build:\n"
        "      type: workflow\n"
        "      contract: x\n"
    )

    first = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await first.start()
    try:
        record = first._registry.register(str(workspace), ".artalized/pipelines/dev.yaml")
        pipeline_id = record.id
    finally:
        await first.stop()

    second = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await second.start()
    try:
        # The reactivation task is scheduled inside Server.start(); yield to
        # let the create_task'd run() execute and complete.
        for _ in range(20):
            if second._registry.get(pipeline_id).status == PipelineStatus.COMPLETED:
                break
            await asyncio.sleep(0.05)
        status = second._registry.get(pipeline_id).status
    finally:
        await second.stop()

    assert status == PipelineStatus.COMPLETED, (
        f"expected auto_start pipeline to re-activate after restart; got {status}"
    )


async def test_trigger_pipeline_broadcasts_running_to_project_subscriber(tmp_path):
    """REQ-SERVER-016 AC-005: end-to-end trigger flow against a real server.

    A project-scope subscriber receives at least one `run_state_changed`
    event with `status: "running"` BEFORE any terminal-state event arrives,
    proving the run-lifecycle writes are wired to the broadcast path. Also
    asserts exactly one runs row materialised with the expected lifecycle.
    """
    import threading

    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws-integration"
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    yaml_path = pipeline_dir / "dev.yaml"
    yaml_path.write_text(
        "pipeline:\n"
        "  id: t\n"
        ""
        "  nodes:\n"
        "    trigger:\n"
        "      type: start\n"
        "      run_lane: main\n"
        "    build:\n"
        "      type: workflow\n"
        "      contract: x\n"
        "      input:\n"
        '        started: "${nodes.trigger.output}"\n'
    )

    # Slow pipeline_fn: holds the run in `running` long enough for the
    # 1-second poll loop to broadcast the running state before the runner
    # transitions to `completed`. 2.5s is generous; the loop ticks every
    # second so this guarantees at least one observed running broadcast.
    fn_done = threading.Event()

    def slow_pipeline_fn(*args, **kwargs):
        import time as _time

        _time.sleep(2.5)
        fn_done.set()

    server = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=slow_pipeline_fn,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        # Seed a project pointing at the workspace so the project-scope
        # subscription will match the triggered run via the
        # workspace_path JOIN in list_project_run_states.
        project = await asyncio.to_thread(
            server._project_registry.register,
            "integration-project",
            str(workspace),
        )
        record = await asyncio.to_thread(
            server._registry.register,
            str(workspace),
            ".artalized/pipelines/dev.yaml",
        )

        events: list[dict] = []
        async with await _connect(server) as ws:
            await _send_recv(
                ws,
                {
                    "type": "runs.subscribe",
                    "scope": "project",
                    "scope_id": project.id,
                },
            )
            await ws.send(
                json.dumps(
                    {
                        "type": "trigger_pipeline",
                        "pipeline_id": record.id,
                    }
                )
            )

            # Collect messages until we see a terminal-state event or
            # the pipeline_fn completes. The server's poll loop runs every
            # second, so we expect at least one running broadcast within
            # the slow_pipeline_fn's lifetime.
            saw_running = False
            saw_terminal = False
            running_arrived_first = False
            deadline = asyncio.get_event_loop().time() + 8.0
            while not saw_terminal and asyncio.get_event_loop().time() < deadline:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                msg = json.loads(raw)
                events.append(msg)
                if msg.get("type") == "run_state_changed":
                    if msg.get("status") == "running":
                        if not saw_terminal:
                            running_arrived_first = True
                            saw_running = True
                    elif msg.get("status") in ("completed", "failed", "cancelled"):
                        saw_terminal = True

        assert saw_running, f"never observed running event; got: {events}"
        assert running_arrived_first, (
            f"running event did not arrive before terminal event; got: {events}"
        )

        # Exactly one runs row materialised, with the expected lifecycle.
        states = await asyncio.to_thread(server._run_monitor.list_pipeline_run_states, record.id)
        assert len(states) == 1, f"expected exactly one run row; got {states}"
        final = states[0]
        # By the end of the test the runner has transitioned to completed.
        # (The 8s deadline gives the runner room to finish after the slow fn.)
        assert final["status"] in ("running", "completed"), final
    finally:
        await server.stop()


async def test_server_startup_recovers_orphaned_non_terminal_runs(tmp_path):
    """REQ-SERVER-016 AC-008: rows left non-terminal by a previous server
    lifetime are transitioned to `failed` with failure_reason='server_restart'
    before the WebSocket API opens, so the first poll-loop pass surfaces the
    recovery to subscribers that connect after restart.
    """
    db_path = tmp_path / "state.db"

    # Seed the DB with non-terminal rows (simulating a previous server crash).
    seed_store = _build_test_run_monitor(db_path)
    branch = seed_store.get_or_create_branch("pipe-orphan", "main")
    seed_store.save_dag_snapshot("pipe-orphan", [], [])
    pending = seed_store.create_run("pipe-orphan", branch["id"], "api", "snap")
    running = seed_store.create_run("pipe-orphan", branch["id"], "api", "snap")
    seed_store.transition_run(running["id"], "running")
    completed = seed_store.create_run("pipe-orphan", branch["id"], "api", "snap")
    seed_store.transition_run(completed["id"], "running")
    seed_store.transition_run(completed["id"], "completed")

    # Boot the real server pointing at the seeded DB.
    server = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        for run_id in (pending["id"], running["id"]):
            row = server._run_monitor.get_run_raw(run_id)
            assert row["status"] == "failed"
            assert row["failure_reason"] == "server_restart"
            assert row["end_timestamp"] is not None
        # Completed row is untouched.
        completed_row = server._run_monitor.get_run_raw(completed["id"])
        assert completed_row["status"] == "completed"
        assert completed_row["failure_reason"] is None
    finally:
        await server.stop()


def _build_test_run_monitor(db_path):
    """Construct a RunMonitorStore for direct DB seeding from tests."""
    from artalized_server.run_monitor import RunMonitorStore

    return RunMonitorStore(db_path)


async def test_server_startup_recovers_orphaned_pipeline_registry_status(tmp_path):
    """REQ-SERVER-017 AC-001: extend the AC-008 startup sweep to the pipelines
    registry so the available-tile status converges with the rescued runs.

    Without this, killing the server while a pipeline is paused (or while the
    engine subprocess dies without cleanup) leaves pipelines.status='running'
    forever while the runs table is already failed/server_restart — the UI
    available-tile keeps showing "currently running" with an empty
    running-pipelines list.
    """
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws-orphan-pipeline"
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    (pipeline_dir / "dev.yaml").write_text(
        "pipeline:\n  id: t\n  nodes:\n    build:\n      type: workflow\n      contract: x\n"
    )

    # Seed a registered pipeline whose status was left as 'running' by a
    # previous server lifetime (the realistic crash signature).
    from artalized_server.state import PipelineRecord, PipelineStatus
    from artalized_server.store import SQLiteStateStore

    seed_store = SQLiteStateStore(db_path)
    seed_store.open()
    record = PipelineRecord.new(str(workspace), ".artalized/pipelines/dev.yaml")
    record.status = PipelineStatus.RUNNING
    record.pid = 99999
    seed_store.save_pipeline(record)
    # Also seed a retrying pipeline — same recovery path applies.
    retrying = PipelineRecord.new(str(workspace), ".artalized/pipelines/retrying.yaml")
    retrying.status = PipelineStatus.RETRYING
    seed_store.save_pipeline(retrying)
    # And one terminal pipeline that must be left alone.
    completed = PipelineRecord.new(str(workspace), ".artalized/pipelines/done.yaml")
    completed.status = PipelineStatus.COMPLETED
    seed_store.save_pipeline(completed)
    seed_store.close()

    server = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        rescued = server._store.get_pipeline(record.id)
        assert rescued is not None
        assert rescued.status == PipelineStatus.FAILED
        assert rescued.pid is None
        assert rescued.last_error == "server_restart"

        rescued_retrying = server._store.get_pipeline(retrying.id)
        assert rescued_retrying is not None
        assert rescued_retrying.status == PipelineStatus.FAILED

        # Terminal pipelines are not touched.
        untouched = server._store.get_pipeline(completed.id)
        assert untouched is not None
        assert untouched.status == PipelineStatus.COMPLETED
        assert untouched.last_error is None

        # Idempotent: running the sweep again leaves the result stable.
        affected_again = server._store.recover_orphaned_pipelines()
        assert affected_again == 0
    finally:
        await server.stop()


async def test_kill_server_restart_reconciles_both_tables(tmp_path):
    """REQ-SERVER-017 AC-005: start → trigger → kill-server → restart-server
    leaves no running rows in either the `pipelines` or `runs` table, and
    UI-shaped queries (`list_pipelines` + `_list_active_runs`) agree.
    """
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws-kill-restart"
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    (pipeline_dir / "dev.yaml").write_text(
        "pipeline:\n  id: t\n  nodes:\n    build:\n      type: workflow\n      contract: x\n"
    )

    # --- Simulate "first server lifetime" ---
    # Open the store and seed the state that a crashed server would leave:
    # a pipeline stuck in 'running' and a runs row also stuck in 'running'.
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.state import PipelineRecord, PipelineStatus
    from artalized_server.store import SQLiteStateStore

    seed_store = SQLiteStateStore(db_path)
    seed_store.open()
    record = PipelineRecord.new(str(workspace), ".artalized/pipelines/dev.yaml")
    record.status = PipelineStatus.RUNNING
    record.pid = 99999
    seed_store.save_pipeline(record)
    seed_store.close()

    run_monitor = RunMonitorStore(db_path)
    branch = run_monitor.get_or_create_branch(record.id, "main")
    snap_id = run_monitor.save_dag_snapshot(record.id, [], [])
    run = run_monitor.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snap_id,
    )
    # Transition to 'running' — the server would do this at trigger time.
    run_monitor.transition_run(run["id"], "running")

    # --- Simulate "restart" ---
    server = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        # (a) No pipelines.status='running' rows remain.
        all_pipelines = server._registry.list()
        running_pipelines = [p for p in all_pipelines if p.status == PipelineStatus.RUNNING]
        assert running_pipelines == [], (
            f"expected no running pipelines after restart; got {running_pipelines}"
        )

        # (b) No runs.status='running' rows remain.
        import sqlite3

        with sqlite3.connect(str(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            running_runs = conn.execute(
                "SELECT id, status FROM runs WHERE status = 'running'"
            ).fetchall()
        assert list(running_runs) == [], (
            f"expected no running runs after restart; got {[dict(r) for r in running_runs]}"
        )

        # (c) UI-shaped queries agree: _list_active_runs returns empty.
        running_list = server._api._list_active_runs()
        assert running_list == [], (
            f"_list_active_runs should be empty after restart; got {running_list}"
        )

        # The rescued pipeline row carries the 'server_restart' marker so the
        # UI can distinguish a crash-induced failure from a normal one.
        rescued = server._store.get_pipeline(record.id)
        assert rescued is not None
        assert rescued.status == PipelineStatus.FAILED
        assert rescued.last_error == "server_restart"

    finally:
        await server.stop()


async def test_manual_start_pipeline_does_not_reactivate_after_restart(tmp_path):
    """REQ-PIPELINE-015 AC-005: a pipeline with auto_start: false (or absent)
    must NOT re-activate after a server restart."""
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws-manual"
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    (pipeline_dir / "dev.yaml").write_text(
        "pipeline:\n  id: t\n  nodes:\n    build:\n      type: workflow\n      contract: x\n"
    )

    first = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await first.start()
    try:
        record = first._registry.register(str(workspace), ".artalized/pipelines/dev.yaml")
        pipeline_id = record.id
    finally:
        await first.stop()

    second = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await second.start()
    try:
        # Wait briefly to give any (incorrect) reactivation a chance to run.
        await asyncio.sleep(0.2)
        status = second._registry.get(pipeline_id).status
    finally:
        await second.stop()

    assert status == PipelineStatus.REGISTERED, (
        f"expected manual-start pipeline to remain idle after restart; got {status}"
    )


async def test_projects_persist_across_restart(tmp_path):
    """TC-010 / AC-008: projects registered before a restart appear after it."""
    db_path = tmp_path / "state.db"
    workspace_a = tmp_path / "ws-a"
    workspace_b = tmp_path / "ws-b"
    workspace_a.mkdir()
    workspace_b.mkdir()

    first = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await first.start()
    try:
        async with await _connect(first) as ws:
            resp_a = await _send_recv(
                ws,
                {
                    "type": "add_project",
                    "name": "alpha",
                    "workspace_path": str(workspace_a),
                },
            )
            assert resp_a["type"] == "project_added"
            resp_b = await _send_recv(
                ws,
                {
                    "type": "add_project",
                    "name": "beta",
                    "workspace_path": str(workspace_b),
                },
            )
            assert resp_b["type"] == "project_added"
    finally:
        await first.stop()

    second = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await second.start()
    try:
        async with await _connect(second) as ws:
            listing = await _send_recv(ws, {"type": "list_projects"})
    finally:
        await second.stop()

    assert listing["type"] == "projects_list"
    names = {entry["name"] for entry in _registered_projects(listing)}
    paths = {entry["workspace_path"] for entry in _registered_projects(listing)}
    assert names == {"alpha", "beta"}
    assert paths == {str(workspace_a), str(workspace_b)}


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


def _registered_projects(listing: dict) -> list[dict]:
    """The listed projects other than the always-present home project."""
    return [entry for entry in listing["projects"] if not entry["home"]]


# --- Dev workspace auto-provisioning -----------------------------------------


async def test_list_projects_auto_provisions_dev_workspace_with_pipelines(tmp_path):
    """list_projects auto-registers the dev workspace project and its pipeline YAMLs."""
    workspace = tmp_path / "demo-ws"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    pipelines_dir = artalized / "pipelines"
    pipelines_dir.mkdir(parents=True)
    (pipelines_dir / "development.yaml").write_text("pipeline:\n  id: dev\n")
    (pipelines_dir / "hitl-dialogue.yaml").write_text("pipeline:\n  id: hitl\n")
    pack_pipelines = artalized / "packs" / "reference" / "pipelines"
    pack_pipelines.mkdir(parents=True)
    (pack_pipelines / "example-start.yaml").write_text("pipeline:\n  id: ex-start\n")

    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        verifier=_FakeVerifier(),
        dev_workspace_path=workspace,
    )
    await s.start()
    try:
        async with await _connect(s) as ws:
            listing = await _send_recv(ws, {"type": "list_projects"})

        assert listing["type"] == "projects_list"
        assert len(_registered_projects(listing)) == 1
        project = _registered_projects(listing)[0]
        assert project["name"] == "Artalized Demo"
        assert project["workspace_path"] == str(workspace)

        pipelines = await asyncio.to_thread(s._api._registry.list_by_workspace, str(workspace))
        configs = {p.pipeline_config for p in pipelines}
        assert ".artalized/pipelines/development.yaml" in configs
        assert ".artalized/pipelines/hitl-dialogue.yaml" in configs
        assert "reference:pipelines/example-start.yaml" in configs
    finally:
        await s.stop()


async def test_list_projects_auto_provisions_platform_resolved_pack_pipelines(
    tmp_path, monkeypatch
):
    """REQ-PLATFORM-031: a first-party pack is never installed, and still counts.

    Walking `.artalized/packs/` alone would silently halve the dev shortcut's
    coverage the moment the packs it used to find stopped being copied in.
    """
    workspace = tmp_path / "demo-ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    (workspace / ".artalized" / "pipelines" / "development.yaml").write_text(
        "pipeline:\n  id: dev\n"
    )
    pack_source = tmp_path / "platform" / "packs"
    (pack_source / "reference" / "pipelines").mkdir(parents=True)
    (pack_source / "reference" / "pipelines" / "example-start.yaml").write_text(
        "pipeline:\n  id: ex-start\n"
    )
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))

    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        verifier=_FakeVerifier(),
        dev_workspace_path=workspace,
    )
    await s.start()
    try:
        async with await _connect(s) as ws:
            await _send_recv(ws, {"type": "list_projects"})

        pipelines = await asyncio.to_thread(s._api._registry.list_by_workspace, str(workspace))
        configs = {p.pipeline_config for p in pipelines}
        assert not (workspace / ".artalized" / "packs").exists()
        assert configs == {
            ".artalized/pipelines/development.yaml",
            "reference:pipelines/example-start.yaml",
        }
    finally:
        await s.stop()


async def test_list_projects_auto_provision_idempotent(tmp_path):
    """list_projects auto-provisioning is idempotent across multiple calls."""
    workspace = tmp_path / "demo-ws"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    (artalized / "pipelines").mkdir(parents=True)
    (artalized / "pipelines" / "dev.yaml").write_text("pipeline:\n  id: dev\n")

    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        verifier=_FakeVerifier(),
        dev_workspace_path=workspace,
    )
    await s.start()
    try:
        async with await _connect(s) as ws:
            listing1 = await _send_recv(ws, {"type": "list_projects"})
            listing2 = await _send_recv(ws, {"type": "list_projects"})

        assert len(_registered_projects(listing1)) == 1
        assert len(_registered_projects(listing2)) == 1

        pipelines = await asyncio.to_thread(s._api._registry.list_by_workspace, str(workspace))
        assert len(pipelines) == 1
    finally:
        await s.stop()


async def test_list_projects_auto_provision_skips_missing_workspace(tmp_path):
    """Auto-provisioning does nothing when the dev workspace directory is absent."""
    workspace = tmp_path / "nonexistent"

    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        verifier=_FakeVerifier(),
        dev_workspace_path=workspace,
    )
    await s.start()
    try:
        async with await _connect(s) as ws:
            listing = await _send_recv(ws, {"type": "list_projects"})
    finally:
        await s.stop()

    assert listing["type"] == "projects_list"
    assert _registered_projects(listing) == []


async def test_list_projects_no_auto_provision_without_dev_workspace(tmp_path):
    """Without dev_workspace_path, list_projects returns only explicitly added projects."""
    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        verifier=_FakeVerifier(),
    )
    await s.start()
    try:
        async with await _connect(s) as ws:
            listing = await _send_recv(ws, {"type": "list_projects"})
    finally:
        await s.stop()

    assert listing["type"] == "projects_list"
    assert _registered_projects(listing) == []


# --- Allowed-accounts startup log and enforcement (REQ-SERVER-006) -----------


async def test_server_allowed_accounts_rejects_unlisted_email(tmp_path):
    """Account not in allowlist receives auth_error; no session created."""
    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        allowed_accounts=frozenset({"other@example.com"}),
    )
    await s.start()
    try:
        async with await websockets.connect(f"ws://127.0.0.1:{_port(s)}") as ws:
            await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
            resp = json.loads(await ws.recv())
        assert resp["type"] == "auth_error"
        assert resp["error"] == "account not authorised"
    finally:
        await s.stop()


async def test_server_allowed_accounts_permits_listed_email(tmp_path):
    """Account present in allowlist is admitted normally."""
    s = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        allowed_accounts=frozenset({"test@example.com"}),
    )
    await s.start()
    try:
        async with await _connect(s) as ws:
            resp = await _send_recv(ws, {"type": "list_pipelines"})
        assert resp["type"] == "pipelines_list"
    finally:
        await s.stop()


def test_load_allowed_accounts_parses_file(tmp_path):
    """_load_allowed_accounts skips blanks and # comments."""
    from artalized_server.__main__ import _load_allowed_accounts

    accounts_file = tmp_path / "accounts.txt"
    accounts_file.write_text(
        "# Artalized allowed accounts\n"
        "alice@example.com\n"
        "\n"
        "bob@example.com\n"
        "  # inline comment\n"
        "carol@example.com\n"
    )
    result = _load_allowed_accounts(accounts_file)
    assert result == frozenset({"alice@example.com", "bob@example.com", "carol@example.com"})


def test_load_allowed_accounts_raises_on_missing_file(tmp_path):
    from artalized_server.__main__ import _load_allowed_accounts

    with pytest.raises(SystemExit, match="Cannot read"):
        _load_allowed_accounts(tmp_path / "nonexistent.txt")


# ---------------------------------------------------------------------------
# REQ-SERVER-027 AC-007: startup re-validation + quarantine.
# ---------------------------------------------------------------------------


async def test_restart_quarantines_now_disallowed_pipeline(tmp_path):
    """A pipeline registered by a remote non-owner under a lax policy is
    quarantined (retained, not destroyed) when the policy is tightened and the
    server restarts."""
    from artalized_server.registration_policy import RegistrationPolicy

    db_path = tmp_path / "state.db"
    first = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OPEN,
    )
    await first.start()
    try:
        record = first._registry.register(
            "/ws",
            "pipeline.yaml",
            registrant_subject="remote-sub",
            registrant_email="remote@example.com",
            registrant_via_localhost=False,
        )
        pid = record.id
    finally:
        await first.stop()

    second = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OWNER_ONLY,
    )
    await second.start()
    try:
        revalidated = second._registry.get(pid)
    finally:
        await second.stop()

    # Retained in the store and flagged, never destroyed.
    assert revalidated is not None
    assert revalidated.quarantined is True


async def test_restart_keeps_permitted_pipeline_runnable(tmp_path):
    """A pipeline whose registrant still satisfies the active policy is not
    quarantined on restart."""
    from artalized_server.registration_policy import RegistrationPolicy

    db_path = tmp_path / "state.db"
    first = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OWNER_ONLY,
    )
    await first.start()
    try:
        record = first._registry.register(
            "/ws",
            "pipeline.yaml",
            registrant_subject="owner-sub",
            registrant_email="owner@example.com",
            registrant_via_localhost=True,  # owner-trust registration
        )
        pid = record.id
    finally:
        await first.stop()

    second = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OWNER_ONLY,
    )
    await second.start()
    try:
        revalidated = second._registry.get(pid)
    finally:
        await second.stop()

    assert revalidated.quarantined is False


async def test_restart_quarantines_loopback_registration_once_remote_access_enabled(tmp_path):
    """REQ-PLATFORM-045 AC-002: a pipeline registered under loopback trust
    before remote-access mode was ever configured is re-quarantined the next
    time the server starts with `trust_loopback=False` -- the replayed trust
    decision uses today's mode, not the mode captured at registration time, so
    enabling remote access retroactively withdraws trust it would no longer
    grant."""
    from artalized_server.registration_policy import RegistrationPolicy

    db_path = tmp_path / "state.db"
    first = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OWNER_ONLY,
    )
    await first.start()
    try:
        record = first._registry.register(
            "/ws",
            "pipeline.yaml",
            registrant_subject=None,
            registrant_email=None,
            registrant_via_localhost=True,  # owner-trust registration
        )
        pid = record.id
    finally:
        await first.stop()

    second = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OWNER_ONLY,
        trust_loopback=False,
    )
    await second.start()
    try:
        revalidated = second._registry.get(pid)
    finally:
        await second.stop()

    assert revalidated.quarantined is True


async def test_restart_clears_quarantine_when_policy_loosened(tmp_path):
    """The owner re-authorizes by loosening the policy and restarting: a
    previously-quarantined pipeline is un-quarantined."""
    from artalized_server.registration_policy import RegistrationPolicy

    db_path = tmp_path / "state.db"
    first = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OWNER_ONLY,
    )
    await first.start()
    try:
        record = first._registry.register(
            "/ws",
            "pipeline.yaml",
            registrant_subject="remote-sub",
            registrant_email="remote@example.com",
            registrant_via_localhost=False,
        )
        pid = record.id
        # Seed the quarantined state a prior owner-only restart would have set
        # (re-validation runs at startup, before this post-start registration).
        first._registry.set_quarantined(pid, True)
    finally:
        await first.stop()

    second = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
        registration_policy=RegistrationPolicy.OPEN,
    )
    await second.start()
    try:
        assert second._registry.get(pid).quarantined is False
    finally:
        await second.stop()


async def test_scheduler_skips_quarantined_pipeline(tmp_path):
    """A quarantined pipeline is refused execution on the scheduler path."""
    db_path = tmp_path / "state.db"
    server = Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        record = server._registry.register("/ws", "pipeline.yaml")
        server._registry.set_quarantined(record.id, True)
        await server._on_schedule_trigger(record.id)
        # No run was activated; the pipeline stays REGISTERED.
        assert server._registry.get(record.id).status == PipelineStatus.REGISTERED
    finally:
        await server.stop()


# ---------------------------------------------------------------------------
# A restart re-registers the schedule every live pipeline declares in its YAML
# ---------------------------------------------------------------------------


def _write_scheduled_pipeline(workspace: Path, name: str, cron: str | None) -> str:
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    schedule = "" if cron is None else f'  schedule:\n    cron: "{cron}"\n'
    (pipelines / f"{name}.yaml").write_text(
        f"pipeline:\n  id: {name}\n{schedule}  nodes:\n    s:\n      type: script\n      script: x.sh\n"
    )
    return f".artalized/pipelines/{name}.yaml"


def _new_server(db_path: Path) -> Server:
    return Server(
        db_path=db_path,
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )


async def test_restart_re_registers_the_schedule_each_live_pipeline_declares(tmp_path):
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws"
    timed = _write_scheduled_pipeline(workspace, "timed", "0 * * * *")
    untimed = _write_scheduled_pipeline(workspace, "untimed", None)

    first = _new_server(db_path)
    await first.start()
    try:
        timed_id = first._registry.register(str(workspace), timed).id
        first._registry.register(str(workspace), untimed)
        first.register_schedule(timed_id, "0 * * * *")
    finally:
        await first.stop()

    second = _new_server(db_path)
    await second.start()
    try:
        registered = second._scheduler.registered_crons()
    finally:
        await second.stop()

    assert registered == {timed_id: "0 * * * *"}


async def test_restart_does_not_schedule_a_retired_pipeline(tmp_path):
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws"
    retired_config = _write_scheduled_pipeline(workspace, "retired", "0 * * * *")

    first = _new_server(db_path)
    await first.start()
    try:
        retired = first._registry.register(str(workspace), retired_config)
        first._registry.set_retired(retired.id, True)
    finally:
        await first.stop()

    second = _new_server(db_path)
    await second.start()
    try:
        registered = second._scheduler.registered_crons()
    finally:
        await second.stop()

    assert registered == {}


async def test_restart_leaves_a_pipeline_with_an_invalid_cron_unscheduled_and_still_starts(
    tmp_path, caplog
):
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws"
    broken = _write_scheduled_pipeline(workspace, "broken", "every hour")
    sound = _write_scheduled_pipeline(workspace, "sound", "5 4 * * *")

    first = _new_server(db_path)
    await first.start()
    try:
        first._registry.register(str(workspace), broken)
        sound_id = first._registry.register(str(workspace), sound).id
    finally:
        await first.stop()

    second = _new_server(db_path)
    with caplog.at_level("WARNING"):
        await second.start()
    try:
        registered = second._scheduler.registered_crons()
    finally:
        await second.stop()

    assert registered == {sound_id: "5 4 * * *"}
    assert any("left unscheduled" in record.getMessage() for record in caplog.records)


async def test_a_scheduled_tick_that_finds_a_run_active_is_dropped(tmp_path):
    """A start node with `max_concurrent_runs: 1` and `on_cap_reached: drop` bounds overlap."""
    db_path = tmp_path / "state.db"
    workspace = tmp_path / "ws"
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "drain.yaml").write_text(
        "pipeline:\n"
        "  id: drain\n"
        '  schedule:\n    cron: "0 * * * *"\n'
        "  nodes:\n"
        "    begin:\n"
        "      type: start\n"
        "      run_lane: main\n"
        "      max_concurrent_runs: 1\n"
        "      on_cap_reached: drop\n"
        "    drain:\n"
        "      type: script\n"
        "      script: x.sh\n"
    )
    server = _new_server(db_path)
    await server.start()
    try:
        record = server._registry.register(str(workspace), ".artalized/pipelines/drain.yaml")
        running = server._run_monitor.activate_for_trigger(
            pipeline_id=record.id,
            workspace_path=record.workspace_path,
            pipeline_config=record.pipeline_config,
            trigger_source="scheduler",
        )
        assert running is not None

        await server._on_schedule_trigger(record.id)

        with sqlite3.connect(db_path) as connection:
            run_count = connection.execute(
                "SELECT COUNT(*) FROM runs WHERE pipeline_id = ?", (record.id,)
            ).fetchone()[0]
    finally:
        await server.stop()

    assert run_count == 1


async def test_schedule_and_auto_start_start_no_run_for_an_unresolved_registration(
    tmp_path, caplog
):
    """REQ-SERVER-043 AC-004: the schedule and server-start paths log the reason and start no run."""
    workspace = tmp_path / "ws"
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "auto.yaml").write_text(
        "pipeline:\n  id: auto\n  auto_start: true\n  nodes:\n    s:\n      type: script\n      script: x.sh\n"
    )
    server = Server(
        db_path=tmp_path / "state.db",
        host="127.0.0.1",
        port=0,
        hitl_interval=9999,
        pipeline_fn=lambda *args, **kwargs: None,
        deployer=_FakeDeployer(),
        verifier=_FakeVerifier(),
    )
    await server.start()
    try:
        record = server._registry.register(str(workspace), ".artalized/pipelines/auto.yaml")
        (pipelines / "auto.yaml").unlink()
        with caplog.at_level("WARNING"):
            await server._on_schedule_trigger(record.id)
            await server._reactivate_auto_start_pipelines()
        with sqlite3.connect(tmp_path / "state.db") as connection:
            runs = connection.execute(
                "SELECT id FROM runs WHERE pipeline_id = ?", (record.id,)
            ).fetchall()
    finally:
        await server.stop()

    assert not runs
    assert f"pipeline {record.id} started no run" in caplog.text
