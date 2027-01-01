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

"""REQ-PIPELINE-131 AC-002/003/004/007: the Message Batches client layer.

The batch API is stubbed at the HTTP seam: ``messages_api.build_client`` is replaced
by a factory returning an ``anthropic.Anthropic`` over an ``httpx2.MockTransport``.
"""

import json
from pathlib import Path
from typing import Any

import anthropic
import httpx2 as httpx
import pytest

import tests._helpers as h
from artalized_pipeline.assistant_backends import (
    AgentInvocation,
    MessagesBatchBackend,
    messages_api,
    messages_batch,
)
from artalized_pipeline.assistant_backends.messages_batch import (
    BatchParked,
    get_batch_coordinator,
)
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.models import NodeType, OutputField, PipelineConfig, PipelineNode
from artalized_pipeline.node_support import NodeExecutionError
from artalized_pipeline.state import SQLiteStateStore

_KEY = "sk-ant-test-batch-key"
_MAPPING = {"haiku": "claude-haiku-5-5"}
_BATCH_ID = "msgbatch_01"


class _BatchApi:
    """A stub Message Batches API: records creates and serves a prepared results file."""

    def __init__(self) -> None:
        self.created: list[dict[str, Any]] = []
        self.cancelled: list[str] = []
        self.result_lines: list[dict[str, Any]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/v1/messages/batches":
            self.created.append(json.loads(request.content))
            return httpx.Response(200, json=self._batch("in_progress"))
        if request.method == "POST" and path.endswith("/cancel"):
            self.cancelled.append(path.split("/")[-2])
            return httpx.Response(200, json=self._batch("canceling"))
        if path.endswith("/results"):
            body = "\n".join(json.dumps(line) for line in self.result_lines)
            return httpx.Response(200, content=body.encode())
        return httpx.Response(200, json=self._batch("ended"))

    @staticmethod
    def _batch(status: str) -> dict[str, Any]:
        counts = {"processing": 0, "succeeded": 0, "errored": 0, "canceled": 0, "expired": 0}
        return {
            "id": _BATCH_ID,
            "type": "message_batch",
            "processing_status": status,
            "request_counts": counts,
            "created_at": "2026-12-14T10:00:00Z",
            "expires_at": "2026-12-15T10:00:00Z",
            "ended_at": None,
            "archived_at": None,
            "cancel_initiated_at": None,
            "results_url": f"https://api.anthropic.com/v1/messages/batches/{_BATCH_ID}/results",
        }


def _succeeded(custom_id: str, text: str) -> dict[str, Any]:
    return {
        "custom_id": custom_id,
        "result": {
            "type": "succeeded",
            "message": {
                "id": "msg_1",
                "type": "message",
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "content": [{"type": "text", "text": text}],
                "stop_reason": "end_turn",
                "stop_sequence": None,
                "usage": {
                    "input_tokens": 11,
                    "output_tokens": 7,
                    "cache_creation_input_tokens": 0,
                    "cache_read_input_tokens": 0,
                },
            },
        },
    }


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> _BatchApi:
    stub = _BatchApi()

    def build_client(api_key: str) -> anthropic.Anthropic:
        return anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(stub.handle)),
        )

    monkeypatch.setattr(messages_api, "build_client", build_client)
    messages_batch.clear_batch_coordinators()
    yield stub
    messages_batch.clear_batch_coordinators()


def _node() -> PipelineNode:
    return PipelineNode(
        id="translate",
        type=NodeType.AGENT,
        prompt="Translate the text to French.",
        model="haiku",
        single_shot=True,
        batch=True,
        output_schema={"translation": OutputField(type="string", required=True)},
    )


class _Run:
    """A run with one node run per fan-out branch, each a request of the batch node."""

    def __init__(self, tmp_path: Path, branches: int) -> None:
        self.store: IdentityStore = h.make_identity_store(tmp_path)
        self.db_path = tmp_path / "identity.db"
        branch = self.store.get_or_create_branch("pipe", "main")
        run = self.store.create_run(
            pipeline_id="pipe",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap",
        )
        self.store.transition_run(run["id"], RunStatus.RUNNING)
        self.run_id: str = run["id"]
        self.node_run_ids = [
            self.store.create_node_run(self.run_id, "translate")["id"] for _ in range(branches)
        ]
        self.tmp_path = tmp_path

    def invocation(self, index: int) -> AgentInvocation:
        node = _node()
        return AgentInvocation(
            node=node,
            pipeline_config=PipelineConfig(id="pipe", ai_tool="claude", nodes=[node]),
            workspace_root=self.tmp_path,
            model_mapping=_MAPPING,
            pipeline_id="pipe",
            exec_cwd=self.tmp_path,
            effective_variable_scope=self.run_id,
            run_id=self.run_id,
            db_path=self.db_path,
            node_run_id=self.node_run_ids[index],
            mcp_node_id=f"translate#{index}",
            interpolated_inputs={},
        )

    def park_all(self) -> None:
        backend = MessagesBatchBackend(_KEY)
        for index in range(len(self.node_run_ids)):
            with pytest.raises(BatchParked):
                backend.run_agent_node(self.invocation(index))

    def end_job(self) -> None:
        job = self.store.list_batch_jobs(self.run_id)[0]
        self.store.mark_batch_job_ended(job["id"])

    def read_back(self, index: int) -> tuple[str, str | None]:
        return MessagesBatchBackend(_KEY).run_agent_node(self.invocation(index))


def test_results_in_a_different_order_are_matched_by_custom_id(
    tmp_path: Path, api: _BatchApi
) -> None:
    run = _Run(tmp_path, branches=3)
    run.park_all()
    report = get_batch_coordinator(run.run_id, run.db_path).flush()

    assert len(api.created) == 1
    submitted_ids = [entry["custom_id"] for entry in api.created[0]["requests"]]
    assert sorted(submitted_ids) == sorted(run.node_run_ids)
    assert report.failed == {}
    assert all(
        run.store.get_node_run(node_run_id)["batch_job_id"] for node_run_id in run.node_run_ids
    )

    run.end_job()
    api.result_lines = [
        _succeeded(node_run_id, json.dumps({"translation": f"answer-{index}"}))
        for index, node_run_id in reversed(list(enumerate(run.node_run_ids)))
    ]
    state = SQLiteStateStore(run.db_path)
    for index in range(3):
        output, session_id = run.read_back(index)
        assert session_id is None
        assert (
            state.get_variable(run.run_id, f"nodes.translate#{index}.output", "translation")
            == f"answer-{index}"
        )
        usage_rows = run.store.list_invocation_usage(run.run_id, run.node_run_ids[index])
        assert usage_rows[0]["served_model"] == "claude-haiku-5-5"
        assert usage_rows[0]["reported_cost"] is None


def test_an_errored_or_expired_request_fails_only_its_own_node_run(
    tmp_path: Path, api: _BatchApi
) -> None:
    run = _Run(tmp_path, branches=3)
    run.park_all()
    get_batch_coordinator(run.run_id, run.db_path).flush()
    run.end_job()
    ok_id, errored_id, expired_id = run.node_run_ids
    api.result_lines = [
        {
            "custom_id": errored_id,
            "result": {
                "type": "errored",
                "error": {
                    "type": "error",
                    "error": {"type": "invalid_request_error", "message": "bad request body"},
                },
            },
        },
        {"custom_id": expired_id, "result": {"type": "expired"}},
        _succeeded(ok_id, json.dumps({"translation": "bonjour"})),
    ]

    with pytest.raises(NodeExecutionError, match="bad request body"):
        run.read_back(1)
    with pytest.raises(NodeExecutionError, match="expired"):
        run.read_back(2)
    run.read_back(0)
    state = SQLiteStateStore(run.db_path)
    assert state.get_variable(run.run_id, "nodes.translate#0.output", "translation") == "bonjour"


@pytest.mark.parametrize(
    ("limit_name", "limit_value", "expected"),
    [("MAX_BATCH_REQUESTS", 2, "requests"), ("MAX_BATCH_BYTES", 10, "bytes")],
)
def test_an_over_limit_node_fails_before_create_is_called(
    tmp_path: Path,
    api: _BatchApi,
    monkeypatch: pytest.MonkeyPatch,
    limit_name: str,
    limit_value: int,
    expected: str,
) -> None:
    monkeypatch.setattr(messages_batch, limit_name, limit_value)
    run = _Run(tmp_path, branches=3)
    run.park_all()

    report = get_batch_coordinator(run.run_id, run.db_path).flush()

    assert api.created == []
    assert set(report.failed) == set(run.node_run_ids)
    for error in report.failed.values():
        assert expected in str(error)
        assert "limit" in str(error)
    assert run.store.list_batch_jobs(run.run_id) == []


def test_an_already_linked_node_is_never_resubmitted(tmp_path: Path, api: _BatchApi) -> None:
    run = _Run(tmp_path, branches=2)
    run.park_all()
    coordinator = get_batch_coordinator(run.run_id, run.db_path)
    coordinator.flush()
    assert len(api.created) == 1

    # A restarted engine registers the same node runs again; the recorded job holds them.
    messages_batch.clear_batch_coordinators()
    run.store.mark_batch_job_ended(run.store.list_batch_jobs(run.run_id)[0]["id"])
    restarted = get_batch_coordinator(run.run_id, run.db_path)
    for index in range(2):
        restarted.register("translate", run.node_run_ids[index], {"model": "m"}, _KEY)
    report = restarted.flush()

    assert len(api.created) == 1
    assert report.submitted == {}
    assert len(run.store.list_batch_jobs(run.run_id)) == 1
