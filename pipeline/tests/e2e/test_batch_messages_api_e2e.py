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

"""REQ-PIPELINE-131 AC-005: a parallel fan-out in batch mode, end to end.

A `partial_success` fan-out runs one batch agent node per item. The Message Batches
API is stubbed at the HTTP seam; the engine, the identity store and the usage ledger
are real. The engine is entered twice with the same run id, as the server does: the
first pass submits one job and leaves the run `waiting`; the test then marks the job
ended exactly as the server poller would, with results in a different order than the
submission and one request expired, and the second pass resumes from the recorded job.
"""

import json
import sqlite3
from pathlib import Path

import anthropic
import httpx2 as httpx
import pytest
import yaml

from artalized_pipeline.assistant_backends import messages_api, messages_batch
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, NodeRunStatus, RunStatus
from artalized_pipeline.state import SQLiteStateStore
from tests.test_messages_batch_backend import _BatchApi, _succeeded

_PIPELINE_ID = "batch-fan-out"
_ITEMS = ["north", "south", "east"]


def _write_workspace(workspace: Path) -> Path:
    bindings = workspace / ".artalized" / "bindings"
    bindings.mkdir(parents=True, exist_ok=True)
    (bindings / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": _PIPELINE_ID,
                    "profile": "default",
                    "ai_tool": "claude",
                    "resolve": {},
                }
            }
        )
    )
    nodes = {
        "begin": {"type": "start", "run_lane": "main"},
        "regions": {
            "type": "fan-out",
            "items": _ITEMS,
            "policy": "partial_success",
            "concurrency": "parallel",
            "outputs": {"results": "${nodes.translate.translation}[]"},
            "input": {"u": "${nodes.begin.output}"},
        },
        "prep": {
            "type": "script",
            "script": "echo prep",
            "outputs": {"output": "stdout"},
            "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
        },
        "translate": {
            "type": "agent",
            "prompt": "Translate the region name to French.",
            "model": "haiku",
            "single_shot": True,
            "batch": True,
            "input": {"text": "${nodes.prep.output}", "item": "${item.value}"},
            "outputs": {"translation": {"type": "string", "required": False}},
        },
        "sync": {"type": "merge", "input": {"u": "${nodes.translate.translation}"}},
    }
    path = workspace / f"{_PIPELINE_ID}.yaml"
    path.write_text(
        yaml.dump({"pipeline": {"id": _PIPELINE_ID, "binding_profile": "default", "nodes": nodes}})
    )
    return path


def _usage_rows(db_path: Path) -> list[sqlite3.Row]:
    with sqlite3.connect(db_path) as connection:
        connection.row_factory = sqlite3.Row
        return connection.execute(
            "SELECT u.node_run_id, n.served_by, u.usage_input_tokens, u.usage_output_tokens "
            "FROM node_run_usage u JOIN node_runs n ON n.id = u.node_run_id"
        ).fetchall()


def test_a_parallel_fan_out_in_batch_mode_parks_then_resumes_per_request(
    e2e_harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("ARTALIZED_MESSAGES_API_KEY", "sk-ant-e2e-batch-key")
    api = _BatchApi()
    monkeypatch.setattr(
        messages_api,
        "build_client",
        lambda api_key: anthropic.Anthropic(
            api_key=api_key,
            max_retries=0,
            http_client=httpx.Client(transport=httpx.MockTransport(api.handle)),
        ),
    )
    workspace = e2e_harness.workspace_root
    pipeline_path = _write_workspace(workspace)
    db_path = e2e_harness.db_path
    state = SQLiteStateStore(db_path)
    state.register_pipeline(_PIPELINE_ID, str(workspace.resolve()))
    e2e_harness._register_pipelines_row(_PIPELINE_ID)
    store = IdentityStore(db_path)
    branch = store.get_or_create_branch(_PIPELINE_ID, "main")
    run_id = store.create_run(
        pipeline_id=_PIPELINE_ID,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="e2e-snapshot",
    )["id"]
    store.transition_run(run_id, RunStatus.RUNNING)

    def enter() -> None:
        # The server's respawn path: a fresh engine process starts with no coordinator.
        messages_batch.clear_batch_coordinators()
        run_pipeline(
            _PIPELINE_ID,
            pipeline_path,
            workspace,
            state,
            run_id=run_id,
            identity_store=store,
            hitl_db_path=db_path,
            binding_profile="default",
        )

    enter()

    # First pass: one job holds one request per branch, and the run waits.
    assert store.get_run(run_id)["status"] == RunStatus.WAITING.value
    assert len(api.created) == 1
    custom_ids = [entry["custom_id"] for entry in api.created[0]["requests"]]
    assert len(custom_ids) == len(_ITEMS)
    assert len(set(custom_ids)) == len(_ITEMS)
    translate_runs = {
        node_run["item_key"]: node_run["id"]
        for node_run in store.list_node_runs(run_id)
        if node_run["short_id"] == "translate"
    }
    assert sorted(translate_runs.values()) == sorted(custom_ids)

    # The job ends as the poller records it: results in reverse order, one expired.
    expired_item = sorted(translate_runs)[1]
    answers: dict[str, dict] = {}
    for item, node_run_id in reversed(list(translate_runs.items())):
        if item == expired_item:
            answers[node_run_id] = {"custom_id": node_run_id, "result": {"type": "expired"}}
        else:
            answers[node_run_id] = _succeeded(
                node_run_id, json.dumps({"translation": f"fr-{item}"})
            )
    api.result_lines = list(answers.values())
    store.mark_batch_job_ended(store.list_batch_jobs(run_id)[0]["id"])
    store.transition_run(run_id, RunStatus.RUNNING)

    enter()

    # Second pass: no second submission; the expired request failed its own branch alone.
    assert len(api.created) == 1
    expired = store.get_node_run(translate_runs[expired_item])
    assert expired["status"] == NodeRunStatus.FAILED.value
    assert "expired" in expired["failure_reason"]
    for item, node_run_id in translate_runs.items():
        if item != expired_item:
            assert store.get_node_run(node_run_id)["status"] == NodeRunStatus.COMPLETED.value
    aggregated = json.loads(state.get_variable(run_id, "nodes.regions.output", "results"))
    assert sorted(value for value in aggregated if value is not None) == sorted(
        f"fr-{item}" for item in translate_runs if item != expired_item
    )

    # Usage is recorded per succeeded request, on its own node run, marked as batch.
    usage = _usage_rows(db_path)
    succeeded_runs = {
        node_run_id for item, node_run_id in translate_runs.items() if item != expired_item
    }
    assert {row["node_run_id"] for row in usage} == succeeded_runs
    assert len(usage) == len(succeeded_runs)
    assert {row["served_by"] for row in usage} == {"messages_batch"}
    assert {(row["usage_input_tokens"], row["usage_output_tokens"]) for row in usage} == {(11, 7)}
