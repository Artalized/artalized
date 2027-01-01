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

"""REQ-PIPELINE-093 AC-005: a shared-context pipeline on an in-process fake backend.

The fake is registered from this test module alone; no engine or runner edit
is involved, which is the point of the assistant-backend contract.
"""

import json
import sqlite3
from pathlib import Path

import yaml

from artalized_pipeline.assistant_backends import (
    BackendCapabilities,
    InProcessBackend,
    TurnRequest,
    TurnResult,
    TurnSink,
    registered_backend,
)
from artalized_pipeline.runner import NodeUsage

_PIPELINE_ID = "in-process-demo"
_USAGE_BY_NODE = {"first": (100, 10), "second": (200, 20)}


class FakeSdkBackend(InProcessBackend):
    """SDK-style backend: no subprocess, no argv."""

    name = "fake-sdk"
    capabilities = BackendCapabilities(
        execution="in_process", records_sessions=True, requires_agent_directory=False
    )

    def __init__(self) -> None:
        self.requests: list[TurnRequest] = []

    def run_turn(self, request: TurnRequest, sink: TurnSink) -> TurnResult:
        self.requests.append(request)
        input_tokens, output_tokens = _USAGE_BY_NODE[request.node_id]
        sink.emit_chunk("stdout", f"thinking about {request.node_id}")
        sink.emit_chunk("stdout", f"finishing {request.node_id}")
        sink.record_usage(NodeUsage(input_tokens=input_tokens, output_tokens=output_tokens))
        session_id = request.predecessor_session_id or "sess-1"
        return TurnResult(output=f"done:{request.node_id}", session_id=session_id)


def _write_scaffolding(workspace: Path) -> Path:
    artalized = workspace / ".artalized"
    (artalized / "contracts").mkdir(parents=True, exist_ok=True)
    (artalized / "bindings").mkdir(parents=True, exist_ok=True)
    for contract in ("first-agent", "second-agent"):
        (artalized / "nodes" / contract).mkdir(parents=True, exist_ok=True)
        (artalized / "contracts" / f"{contract}.json").write_text(
            json.dumps({"name": contract, "output": {}})
        )
    (artalized / "bindings" / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": _PIPELINE_ID,
                    "profile": "default",
                    "ai_tool": "fake-sdk",
                    "resolve": {"first-agent": "first-agent", "second-agent": "second-agent"},
                }
            }
        )
    )
    pipeline = {
        "pipeline": {
            "id": _PIPELINE_ID,
            "binding_profile": "default",
            "nodes": {
                "first": {
                    "type": "agent",
                    "contract": "first-agent",
                    "context": "fresh",
                    "additional_context": "Start.",
                },
                "second": {
                    "type": "agent",
                    "contract": "second-agent",
                    "context": "shared",
                    "input": {"upstream_output": "${nodes.first.output}"},
                },
            },
        }
    }
    path = workspace / f"{_PIPELINE_ID}.yaml"
    path.write_text(yaml.dump(pipeline))
    return path


def _query(db_path: Path, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    with sqlite3.connect(db_path) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(sql, params).fetchall()


def test_shared_context_pipeline_runs_on_in_process_backend(e2e_harness, monkeypatch):
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    workspace = e2e_harness.workspace_root
    pipeline_path = _write_scaffolding(workspace)
    backend = FakeSdkBackend()

    with registered_backend(backend):
        result = e2e_harness.run(_PIPELINE_ID, pipeline_path, binding_profile="default")

    statuses = result.node_run_statuses()
    assert statuses["first"] == "completed"
    assert statuses["second"] == "completed"

    assert [request.node_id for request in backend.requests] == ["first", "second"]
    assert backend.requests[0].predecessor_session_id is None
    assert backend.requests[1].predecessor_session_id == "sess-1"

    assert result.store.get_node_session_id(_PIPELINE_ID, "first", run_id=result.run_id) == "sess-1"
    assert (
        result.store.get_node_session_id(_PIPELINE_ID, "second", run_id=result.run_id) == "sess-1"
    )

    db_path = e2e_harness._db_path
    usage_rows = _query(
        db_path,
        "SELECT node_id, usage_input_tokens, usage_output_tokens FROM node_run_usage "
        "WHERE run_id = ?",
        (result.run_id,),
    )
    assert {
        row["node_id"]: (row["usage_input_tokens"], row["usage_output_tokens"])
        for row in usage_rows
    } == _USAGE_BY_NODE

    chunk_rows = _query(
        db_path,
        "SELECT node_run_id, content FROM node_run_output_chunks WHERE run_id = ?",
        (result.run_id,),
    )
    node_ids_by_run = {row["id"]: row["short_id"] or row["node_id"] for row in result.node_runs()}
    chunks_by_node: dict[str, list[str]] = {}
    for row in chunk_rows:
        chunks_by_node.setdefault(node_ids_by_run[row["node_run_id"]], []).append(row["content"])
    for node_id in ("first", "second"):
        assert len(chunks_by_node[node_id]) >= 2
        assert any(f"thinking about {node_id}" in chunk for chunk in chunks_by_node[node_id])
