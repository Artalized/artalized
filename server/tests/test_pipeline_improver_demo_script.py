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

"""Drives ``demo/scripts/pipeline_improver_demo.py`` end to end over a real loopback socket.

REQ-PLATFORM-052 bug-023: the script's ``--reject`` path answered only the first
review turn and then waited for ``completed`` forever, because the pipeline's
reject loop-back re-opens the gate (a new ``turn_index`` on the same node run) and
the session closes only on an approval of that re-rendered report.

The seam the bug crossed is the demo client versus the server's HITL wire
contract, so these tests run the script's real ``_run`` coroutine against a
loopback WebSocket peer that speaks that contract: the ``hitl.pending`` shape
``core._on_hitl_items`` broadcasts (including the poller's stale re-broadcast of
an already-answered turn), ``hitl.get_chunk`` with a ``review`` content block,
``hitl.review.decide_ok``, and ``run_state_changed``. The peer completes the run
only after the reject-then-approve sequence the pipeline requires, exactly as
``pipeline/tests/test_pipeline_improver_e2e.py`` drives it against the engine.
"""

import argparse
import asyncio
import importlib.util
import json
import sys
from pathlib import Path

import pytest
import websockets
import yaml

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
_SCRIPT = _REPO_ROOT / "demo" / "scripts" / "pipeline_improver_demo.py"

_spec = importlib.util.spec_from_file_location("pipeline_improver_demo", _SCRIPT)
demo = importlib.util.module_from_spec(_spec)
sys.modules["pipeline_improver_demo"] = demo
_spec.loader.exec_module(demo)

_RUN_ID = "run-under-test"
_NODE_RUN_ID = "gate-node-run"
_PIPELINE_CONFIG = "artalized:pipelines/pipeline-improver.yaml"
_TARGET_TEXT = "pipeline:\n  id: improver-target-example\n"


class _FakeImproverServer:
    """Loopback peer implementing the server side of the improver's review round-trip."""

    def __init__(self, workspace: Path) -> None:
        self.workspace = workspace
        self.decisions: list[tuple[int, str]] = []
        self.turn_index = 0

    def _pending(self, turn_index: int) -> dict:
        return {
            "type": "hitl.pending",
            "run_id": _RUN_ID,
            "node_id": "gate",
            "short_id": "gate",
            "node_run_id": _NODE_RUN_ID,
            "node_label": "gate",
            "turn_index": turn_index,
            "created_at": "2026-09-25T00:00:00Z",
            "variable_scope": None,
        }

    def _write_findings(self, review: str) -> None:
        findings = (
            self.workspace / ".artalized" / "pipelines" / "improver-target-example.findings.yaml"
        )
        doc = {
            "version": 1,
            "targets": {
                "sha256:abc": {
                    "inventory": {
                        "effects": [
                            {"id": "declared_output:n:output", "confirmed": True},
                            {"id": "file_written:run:out.md", "confirmed": False},
                        ]
                    },
                    "hypotheses": [
                        {
                            "id": "h1",
                            "verdict": "reverted",
                            "evaluation": {
                                "overall": "degraded",
                                "high_level": "achieved",
                                "overlap": {"mean": 0.5},
                            },
                        }
                    ],
                    "sessions": [
                        {
                            "session": _RUN_ID,
                            "stop_reason": "iteration cap reached",
                            "review": review,
                        },
                    ],
                }
            },
        }
        findings.write_text(yaml.safe_dump(doc), encoding="utf-8")

    async def handler(self, ws) -> None:
        async for raw in ws:
            msg = json.loads(raw)
            reply = await self._handle(ws, msg)
            if reply is not None:
                await ws.send(json.dumps(reply))

    async def _handle(self, ws, msg: dict) -> dict | None:
        msg_type = msg["type"]
        if msg_type == "resume":
            return {"type": "auth_ok"}
        if msg_type == "list_pipelines":
            return {
                "type": "pipelines_list",
                "pipelines": [
                    {
                        "id": "improver-uuid",
                        "workspace_path": str(self.workspace),
                        "pipeline_config": _PIPELINE_CONFIG,
                    },
                ],
            }
        if msg_type == "trigger_pipeline":
            return {"type": "pipeline_triggered", "run_id": _RUN_ID}
        if msg_type == "runs.subscribe":
            await ws.send(json.dumps({"type": "runs_subscribed"}))
            self._write_findings("pending")
            return self._pending(self.turn_index)
        if msg_type == "hitl.get":
            report = (
                "Rejected: the target is unchanged. Approve to close the session."
                if self.turn_index
                else "## Pipeline improver report"
            )
            return {
                "type": "hitl.get_chunk",
                "run_id": _RUN_ID,
                "final": True,
                "content": report,
                "content_blocks": [{"type": "review", "in_band_output": report}],
            }
        if msg_type == "hitl.review.decide":
            return await self._decide(ws, msg)
        return None

    async def _decide(self, ws, msg: dict) -> dict | None:
        answered_turn = self.turn_index
        self.decisions.append((answered_turn, msg["decision"]))
        await ws.send(json.dumps({"type": "hitl.review.decide_ok"}))
        if msg["decision"] == "rejected":
            self._write_findings("rejected")
            # The poller's re-broadcast of the turn just answered can land
            # after its ack; the client must not mistake it for the re-opened turn.
            await ws.send(json.dumps(self._pending(answered_turn)))
            self.turn_index += 1
            return self._pending(self.turn_index)
        if msg["decision"] == "approved" and not any(d == "rejected" for _, d in self.decisions):
            target = self.workspace / ".artalized" / "pipelines" / "improver-target-example.yaml"
            target.write_text(_TARGET_TEXT + "# label: Target Node\n", encoding="utf-8")
            self._write_findings("approved")
        return {"type": "run_state_changed", "run_id": _RUN_ID, "status": "completed"}


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    pipelines = tmp_path / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "improver-target-example.yaml").write_text(_TARGET_TEXT, encoding="utf-8")
    return tmp_path


async def _drive_script(
    monkeypatch, workspace: Path, *, approve: bool
) -> tuple[int, _FakeImproverServer]:
    fake = _FakeImproverServer(workspace)
    async with websockets.serve(fake.handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        monkeypatch.setattr(
            demo.rt,
            "_resolve_server_config",
            lambda _root: (f"ws://127.0.0.1:{port}", str(workspace), workspace / "state.db"),
        )
        args = argparse.Namespace(
            url=None,
            token=None,
            no_auth=True,
            approve=approve,
            reject=not approve,
            target=demo._DEFAULT_TARGET,
            feedback="not yet",
        )
        exit_code = await asyncio.wait_for(demo._run(args), timeout=20.0)
    return exit_code, fake


async def test_reject_path_answers_the_reopened_gate_and_completes(
    monkeypatch, workspace, capsys
) -> None:
    target = workspace / ".artalized" / "pipelines" / "improver-target-example.yaml"
    before = target.read_bytes()

    exit_code, fake = await _drive_script(monkeypatch, workspace, approve=False)

    assert exit_code == 0
    assert fake.decisions == [(0, "rejected"), (1, "approved")]
    assert target.read_bytes() == before
    output = capsys.readouterr().out
    assert "Rejected: the target is unchanged. Approve to close the session." in output
    assert "Session review  : rejected" in output
    assert "Target unchanged: True" in output
    assert "second run of this script" not in output


async def test_approve_path_sends_a_single_decision(monkeypatch, workspace, capsys) -> None:
    exit_code, fake = await _drive_script(monkeypatch, workspace, approve=True)

    assert exit_code == 0
    assert fake.decisions == [(0, "approved")]
    output = capsys.readouterr().out
    assert "Session review  : approved" in output
    assert "Behaviour inventory: 2 effects (1 confirmed)" in output
    assert "h1: evaluation degraded / achieved, overlap 0.50, verdict reverted" in output
