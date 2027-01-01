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

# ruff: noqa: F811
# The `env` fixture is imported by name and taken as a parameter.

"""Usage stays per attempt across a continuation (REQ-PIPELINE-134 AC-008).

The agent tool is a CLI double that reports a fixed usage block per invocation (the
scripted `artalized-mock-agent` reports none). The first attempt runs `analyze`
and fails `report`; the continuation reuses `analyze` and runs `report`. Each
attempt's `usage_total` is its own invocations only, `runs.get` names the
earlier attempt with its total, and the two totals add up to the ledger of the chain.
"""

import asyncio
import json
import sqlite3
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.assistant_backends import ClaudeCompatibleCliBackend, registered_backend
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _connect,
    _continue,
    _git,
    _register,
    _request,
    env,
)

PIPELINE_ID = "usage-flow"
CONTRACT = "svc.report"
ANALYZE_USAGE = {"input_tokens": 100, "output_tokens": 10}
REPORT_USAGE = {"input_tokens": 200, "output_tokens": 20}

# Invocation 1 is `analyze`; every later one is `report`, which fails until the flag exists.
_DOUBLE_SCRIPT = """#!/usr/bin/env python3
import json
import os
import sys

counter = {counter!r}
with open(counter, "a") as handle:
    handle.write("x\\n")
call = sum(1 for _ in open(counter))
if call > 1 and not os.path.exists({flag!r}):
    sys.exit(1)
usage = {first_usage!r} if call == 1 else {later_usage!r}
print(json.dumps({{"type": "result", "result": "answer", "session_id": "sess", "usage": usage}}))
"""


@pytest.fixture
def double(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    tool = bin_dir / "usage-double"
    tool.write_text(
        _DOUBLE_SCRIPT.format(
            counter=str(tmp_path / "invocations"),
            flag=str(tmp_path / "usage-flag"),
            first_usage=ANALYZE_USAGE,
            later_usage=REPORT_USAGE,
        )
    )
    tool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:/usr/bin:/bin")
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    with registered_backend(ClaudeCompatibleCliBackend(executable="usage-double")):
        yield tmp_path / "usage-flag"


def _make_agent_workspace(env) -> Path:
    workspace = (env.tmp_path / "agent-ws").resolve()
    workspace.mkdir()
    _git(workspace, "init", "-q", "-b", "main")
    contracts = workspace / ".artalized" / "contracts"
    contracts.mkdir(parents=True)
    (contracts / f"{CONTRACT}.json").write_text(json.dumps({"name": CONTRACT, "output": {}}))
    (workspace / ".artalized" / "nodes" / CONTRACT).mkdir(parents=True)
    bindings = workspace / ".artalized" / "bindings"
    bindings.mkdir()
    (bindings / f"{PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": PIPELINE_ID,
                    "profile": "default",
                    "ai_tool": "usage-double",
                    "resolve": {CONTRACT: CONTRACT},
                }
            }
        )
    )
    pipeline = {
        "pipeline": {
            "id": PIPELINE_ID,
            "binding_profile": "default",
            "agent_environment": "ambient",
            "agent_environment_reason": "The CLI double cannot isolate.",
            "nodes": {
                "analyze": {"type": "agent", "contract": CONTRACT, "additional_context": "one"},
                "report": {
                    "type": "agent",
                    "contract": CONTRACT,
                    "additional_context": "two",
                    "input": {"upstream": "${nodes.analyze.output}"},
                },
            },
        }
    }
    (workspace / "pipeline.yaml").write_text(yaml.dump(pipeline))
    (workspace / ".gitignore").write_text("*.db*\nblobs/\n.artalized/\n")
    _git(workspace, "add", "-A")
    _git(workspace, "commit", "-q", "-m", "initial")
    return workspace


def _execute(env, workspace: Path, run_id: str) -> None:
    run_pipeline(
        PIPELINE_ID,
        workspace / "pipeline.yaml",
        workspace,
        EngineStateStore(env.db_path),
        run_id=run_id,
        identity_store=IdentityStore(env.db_path),
        hitl_db_path=env.db_path,
        binding_profile="default",
    )


def _ledger(env, run_id: str) -> list[sqlite3.Row]:
    connection = env.writer._connect()
    try:
        return connection.execute(
            "SELECT * FROM node_run_usage WHERE run_id = ?", (run_id,)
        ).fetchall()
    finally:
        connection.close()


async def test_usage_is_per_attempt_and_the_totals_add_up_to_the_chain_ledger(env, double):
    workspace = _make_agent_workspace(env)
    project, record = _register(env, workspace)
    branch = env.writer.get_or_create_branch(record.id, "main")
    snapshot_id = env.writer.save_dag_snapshot(record.id, [], [])
    source = env.writer.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
        binding_profile="default",
    )
    env.writer.transition_run(source["id"], "running")
    with pytest.raises(Exception):
        await asyncio.to_thread(_execute, env, workspace, source["id"])
    env.writer.transition_run(source["id"], "failed", failure_reason="report failed")
    IdentityStore(env.db_path).record_workspace_state(
        source["id"],
        json.dumps({"directories": {}}),
    )
    double.write_text("fixed")
    source_ledger_before = [dict(row) for row in _ledger(env, source["id"])]

    reply = await _continue(env, project, source["id"], accept_workspace_changes=True)
    continuation_id = reply["continuation_run_id"]
    await asyncio.to_thread(_execute, env, workspace, continuation_id)

    assert {entry["node_id"]: entry["decision"] for entry in reply["plan"]} == {
        "analyze": "reuse",
        "report": "rerun",
    }
    assert [dict(row) for row in _ledger(env, source["id"])] == source_ledger_before
    continuation_rows = _ledger(env, continuation_id)
    assert len(continuation_rows) == 1
    async with await _connect(env.api) as ws:
        shown = await _request(
            ws, {"type": "runs.get", "project_id": project.id, "run_id": continuation_id}
        )
        earlier = await _request(
            ws, {"type": "runs.get", "project_id": project.id, "run_id": source["id"]}
        )
        usage = await _request(
            ws, {"type": "runs.usage", "project_id": project.id, "run_id": continuation_id}
        )
    run = shown["run"]
    own_total = run["usage_total"]
    chain = run["attempt_chain"]
    assert own_total["input_tokens"] == REPORT_USAGE["input_tokens"]
    assert own_total["output_tokens"] == REPORT_USAGE["output_tokens"]
    assert [(entry["run_id"], entry["status"]) for entry in chain] == [(source["id"], "failed")]
    assert chain[0]["usage_total"]["input_tokens"] == ANALYZE_USAGE["input_tokens"]
    assert chain[0]["usage_total"]["output_tokens"] == ANALYZE_USAGE["output_tokens"]
    assert earlier["run"]["usage_total"] == chain[0]["usage_total"]
    chain_input = own_total["input_tokens"] + chain[0]["usage_total"]["input_tokens"]
    chain_output = own_total["output_tokens"] + chain[0]["usage_total"]["output_tokens"]
    ledger = _ledger(env, source["id"]) + continuation_rows
    assert chain_input == sum(row["usage_input_tokens"] or 0 for row in ledger)
    assert chain_output == sum(row["usage_output_tokens"] or 0 for row in ledger)
    reused = {
        node_run["node_id"]: node_run
        for node_run in run["node_runs"]
        if node_run["node_id"] == "analyze"
    }
    assert reused["analyze"]["reused_from_node_run_id"]
    assert reused["analyze"]["status"] == "completed"
    assert usage["type"] != "error"
    assert all(entry.get("node_id") != "analyze" for entry in usage.get("invocations", []))
