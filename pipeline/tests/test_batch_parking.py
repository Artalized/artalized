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

"""REQ-PIPELINE-131 AC-002/003/004: the engine parks batch nodes and resumes them.

The Message Batches API is stubbed at the HTTP seam (see ``test_messages_batch_backend``);
the engine, the identity store and the script nodes are real. A run is entered twice, as
the server does: once to park at the job, and again, with the same run id, after the job
ended.
"""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import anthropic
import httpx2 as httpx
import pytest

import tests._helpers as h
from artalized_pipeline.assistant_backends import messages_api, messages_batch
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, NodeRunStatus, RunStatus
from artalized_pipeline.retry_record import branch_attempts_scope
from artalized_pipeline.state import SQLiteStateStore
from tests.test_messages_batch_backend import _BatchApi, _succeeded

_PIPELINE_ID = "test-pipeline"


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> Iterator[_BatchApi]:
    stub = _BatchApi()
    monkeypatch.setattr(
        messages_api,
        "build_client",
        lambda api_key: anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(stub.handle)),
        ),
    )
    messages_batch.clear_batch_coordinators()
    yield stub
    messages_batch.clear_batch_coordinators()


@pytest.fixture(autouse=True)
def _batch_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "sk-ant-test-batch-key")


def _batch_agent(**extra: Any) -> dict:
    return {
        "type": "agent",
        "prompt": "Translate the text to French.",
        "model": "haiku",
        "single_shot": True,
        "batch": True,
        "outputs": {"translation": {"type": "string", "required": False}},
        **extra,
    }


def _script(source: str, **extra: Any) -> dict:
    return {"type": "script", "script": source, "outputs": {"output": "stdout"}, **extra}


class _EngineRun:
    """One run id entered repeatedly against the same database, like the server's respawn."""

    def __init__(self, tmp_path: Path, nodes: dict) -> None:
        h.write_model_mapping(tmp_path)
        self.workspace = tmp_path
        self.pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        self.db_path = tmp_path / "identity.db"
        self.state = SQLiteStateStore(self.db_path)
        h.register(self.state, _PIPELINE_ID)
        self.store: IdentityStore = h.make_identity_store(tmp_path)
        branch = self.store.get_or_create_branch(_PIPELINE_ID, "main")
        run = self.store.create_run(
            pipeline_id=_PIPELINE_ID,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap",
        )
        self.run_id: str = run["id"]
        self.store.transition_run(self.run_id, RunStatus.RUNNING)

    def enter(self) -> None:
        # The server's respawn path: a fresh engine process starts with no coordinator.
        messages_batch.clear_batch_coordinators()
        run_pipeline(
            _PIPELINE_ID,
            self.pipeline_path,
            self.workspace,
            self.state,
            run_id=self.run_id,
            identity_store=self.store,
            hitl_db_path=self.db_path,
            binding_profile="default",
        )

    def end_job_with(self, api: _BatchApi, answers: dict[str, dict | str]) -> None:
        """Mark the recorded job ended; ``answers`` maps a request's custom id to a result."""
        job = self.store.list_batch_jobs(self.run_id)[0]
        self.store.mark_batch_job_ended(job["id"])
        api.result_lines = [
            _succeeded(custom_id, json.dumps({"translation": answer}))
            if isinstance(answer, str)
            else {"custom_id": custom_id, "result": answer}
            for custom_id, answer in answers.items()
        ]
        self.store.transition_run(self.run_id, RunStatus.RUNNING)

    def statuses(self, short_id: str) -> list[str]:
        return [
            node_run["status"]
            for node_run in self.store.list_node_runs(self.run_id)
            if (node_run.get("short_id") or node_run["node_id"]) == short_id
        ]

    def run_status(self) -> str:
        return self.store.get_run(self.run_id)["status"]


def _requested_ids(api: _BatchApi) -> list[str]:
    return [entry["custom_id"] for entry in api.created[0]["requests"]]


def test_a_batch_node_parks_the_run_and_resumes_from_its_job(
    tmp_path: Path, api: _BatchApi
) -> None:
    run = _EngineRun(
        tmp_path,
        {
            "begin": {"type": "start", "run_lane": "main"},
            "translate": _batch_agent(input={"text": "${nodes.begin.output}"}),
            "after": _script("echo after", input={"t": "${nodes.translate.translation}"}),
            "side": _script("echo side", input={"u": "${nodes.begin.output}"}),
        },
    )

    run.enter()

    assert run.run_status() == RunStatus.WAITING.value
    assert len(api.created) == 1
    assert run.statuses("translate") == [NodeRunStatus.WAITING_FOR_BATCH.value]
    assert run.statuses("side") == [NodeRunStatus.COMPLETED.value]
    assert run.statuses("after") == []

    run.end_job_with(api, {_requested_ids(api)[0]: "bonjour"})
    run.enter()

    assert len(api.created) == 1
    assert run.statuses("translate") == [NodeRunStatus.COMPLETED.value]
    assert run.statuses("after") == [NodeRunStatus.COMPLETED.value]
    assert run.statuses("side") == [NodeRunStatus.COMPLETED.value]
    assert run.state.get_variable(run.run_id, "nodes.translate.output", "translation") == "bonjour"


def _region_nodes(items: list[str], policy: str) -> dict:
    return {
        "begin": {"type": "start", "run_lane": "main"},
        "regions": {
            "type": "fan-out",
            "items": items,
            "policy": policy,
            "max_parallel": 1,
            "outputs": {"results": "${nodes.translate.translation}[]"},
            "input": {"u": "${nodes.begin.output}"},
        },
        "prep": _script(
            "echo prep",
            input={"src": "${nodes.regions.output}", "item": "${item.value}"},
        ),
        "translate": _batch_agent(input={"text": "${nodes.prep.output}", "item": "${item.value}"}),
        "sync": {"type": "merge", "input": {"u": "${nodes.translate.translation}"}},
    }


def test_a_parallel_fan_out_below_its_item_count_submits_one_job_and_resumes(
    tmp_path: Path, api: _BatchApi
) -> None:
    run = _EngineRun(tmp_path, _region_nodes(["a", "b", "c"], "fail_fast"))

    run.enter()

    # max_parallel is 1, yet every branch reached the batch node: one job holds all three.
    assert run.run_status() == RunStatus.WAITING.value
    assert len(api.created) == 1
    requested = _requested_ids(api)
    assert len(set(requested)) == 3
    assert run.statuses("translate") == [NodeRunStatus.WAITING_FOR_BATCH.value] * 3

    # Answers come back in reverse and are matched by custom id, never by position.
    nodes_by_item = {
        node_run["item_key"]: node_run["id"]
        for node_run in run.store.list_node_runs(run.run_id)
        if node_run["short_id"] == "translate"
    }
    answers = {node_run_id: f"answer-{item}" for item, node_run_id in nodes_by_item.items()}
    run.end_job_with(api, dict(reversed(list(answers.items()))))
    run.enter()

    assert len(api.created) == 1
    assert run.statuses("translate") == [NodeRunStatus.COMPLETED.value] * 3
    # The interior node that finished before the park is not run again on resume.
    assert run.statuses("prep") == [NodeRunStatus.COMPLETED.value] * 3
    aggregated = json.loads(run.state.get_variable(run.run_id, "nodes.regions.output", "results"))
    assert sorted(aggregated) == sorted(answers.values())
    for item, node_run_id in nodes_by_item.items():
        assert answers[node_run_id] == f"answer-{item}"


def test_a_failed_request_fails_its_branch_alone_under_partial_success(
    tmp_path: Path, api: _BatchApi
) -> None:
    run = _EngineRun(tmp_path, _region_nodes(["a", "b", "c"], "partial_success"))
    run.enter()
    nodes_by_item = {
        node_run["item_key"]: node_run["id"]
        for node_run in run.store.list_node_runs(run.run_id)
        if node_run["short_id"] == "translate"
    }
    failing = nodes_by_item[sorted(nodes_by_item)[1]]
    answers: dict[str, dict | str] = {
        node_run_id: f"answer-{item}" for item, node_run_id in nodes_by_item.items()
    }
    answers[failing] = {"type": "expired"}

    run.end_job_with(api, answers)
    run.enter()

    assert sorted(run.statuses("translate")) == sorted(
        [NodeRunStatus.COMPLETED.value] * 2 + [NodeRunStatus.FAILED.value]
    )
    failed = run.store.get_node_run(failing)
    assert failed["status"] == NodeRunStatus.FAILED.value
    assert "expired" in failed["failure_reason"]
    aggregated = json.loads(run.state.get_variable(run.run_id, "nodes.regions.output", "results"))
    assert sum(value is None for value in aggregated) == 1
    assert len([value for value in aggregated if value is not None]) == 2


def test_a_branch_resumed_after_its_retries_repeats_none_of_them(
    tmp_path: Path, api: _BatchApi
) -> None:
    """The used retries and the attempts of a parked branch are restored with it."""
    nodes = _region_nodes(["a", "b"], "fail_fast")
    nodes["check"] = _script(
        "printf retry",
        input={"text": "${nodes.prep.output}"},
        retry={"max_attempts": 1, "from": "prep", "when": "nodes.check.verdict == 'retry'"},
    )
    nodes["check"]["outputs"] = {"verdict": "stdout"}
    nodes["translate"]["input"]["text"] = "${nodes.check.verdict}"
    run = _EngineRun(tmp_path, nodes)

    run.enter()
    run.end_job_with(api, {custom_id: "bonjour" for custom_id in _requested_ids(api)})
    run.enter()

    recorded: dict[tuple[str, str], list[int]] = {}
    for row in run.store.list_node_runs(run.run_id):
        if row["item_key"] is not None:
            recorded.setdefault((row["short_id"], row["item_key"]), []).append(row["attempt"])
    for item_key in ("regions/0", "regions/1"):
        assert recorded[("prep", item_key)] == [1, 2]
        assert recorded[("check", item_key)] == [1, 2]
        assert recorded[("translate", item_key)] == [1]
    aggregated = run.state.get_variable(run.run_id, "nodes.regions.output", "results")
    assert json.loads(aggregated) == ["bonjour", "bonjour"]


@pytest.mark.parametrize("nested", [False, True], ids=["one-fan-out", "nested-fan-out"])
def test_a_run_parked_without_a_branch_record_repeats_no_finished_step(
    tmp_path: Path, api: _BatchApi, nested: bool
) -> None:
    """An earlier platform version parked runs without recording their branch attempts."""
    fan_outs = ["regions"]
    nodes = _region_nodes(["a"], "fail_fast")
    nodes["second"] = _batch_agent(input={"text": "${nodes.translate.translation}"})
    nodes["sync"]["input"] = {"u": "${nodes.second.translation}"}
    if nested:
        # The outer branch has no node run of its own that could tell how far it got.
        nodes["outer"] = {
            "type": "fan-out",
            "items": ["x"],
            "input": {"u": "${nodes.begin.output}"},
        }
        nodes["regions"]["input"] = {"u": "${nodes.outer.output}"}
        nodes["outer_sync"] = {"type": "merge", "input": {"u": "${nodes.sync.output}"}}
        fan_outs = ["outer", "outer.branches.0.nodes.regions"]
    run = _EngineRun(tmp_path, nodes)

    run.enter()
    run.end_job_with(api, {_requested_ids(api)[0]: "bonjour"})
    run.enter()
    assert len(api.created) == 2
    for fan_out in fan_outs:
        run.state.clear_scope(run.run_id, branch_attempts_scope(fan_out))
    second_job = next(
        job for job in run.store.list_batch_jobs(run.run_id) if "second" in job["node_id"]
    )
    run.store.mark_batch_job_ended(second_job["id"])
    api.result_lines = [
        _succeeded(api.created[1]["requests"][0]["custom_id"], json.dumps({"translation": "salut"}))
    ]
    run.store.transition_run(run.run_id, RunStatus.RUNNING)
    run.enter()

    for node_id in ("prep", "translate", "second"):
        assert run.statuses(node_id) == [NodeRunStatus.COMPLETED.value], node_id
    assert len(api.created) == 2
