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

"""The continuation starts headless, skips reused nodes, and ends the kept session store (REQ-PIPELINE-134).

The real runner starts the continuation with no client connected; its pipeline
function executes the engine in-process. The kept session store of the source run
is removed when the chain ends `completed` and when retention prunes the run.
"""

import asyncio
from pathlib import Path

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_session_store import (
    kept_session_store_exists,
    kept_session_store_root,
)
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from artalized_server.history_retention import prune_to_cap
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    ENGINE_PIPELINE_ID,
    _connect,
    _continue,
    _fail,
    _make_workspace,
    _register,
    _request,
    _row,
    env,
)


def _keep_a_session_store(workspace: Path, run_id: str) -> None:
    marker = kept_session_store_root(workspace, run_id) / "claude-home" / "projects" / "s.jsonl"
    marker.parent.mkdir(parents=True)
    marker.write_text("{}")


def _run_the_engine_in_process(env):
    """Replace the runner's recorder with the real `run` and an in-process pipeline function."""
    runner = env.api._runner
    del runner.run

    def pipeline_fn(
        pipeline_id, workspace_path, pipeline_config, run_id=None, binding_profile=None, **_
    ):
        run_pipeline(
            ENGINE_PIPELINE_ID,
            Path(workspace_path) / pipeline_config,
            Path(workspace_path),
            EngineStateStore(env.db_path),
            run_id=run_id,
            identity_store=IdentityStore(env.db_path),
            hitl_db_path=env.db_path,
            binding_profile=binding_profile,
        )

    runner._pipeline_fn = pipeline_fn


async def _wait_for_terminal(env, run_id: str, timeout: float = 60.0) -> dict:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        row = _row(env, run_id)
        if row["status"] in ("completed", "failed", "cancelled", "incomplete"):
            return row
        await asyncio.sleep(0.2)
    raise AssertionError(f"run {run_id} did not end")


async def test_the_continuation_runs_headless_and_skips_the_reused_node(env):
    workspace = _make_workspace(env)
    project, record = _register(env, workspace)
    source_id = await _fail(env, workspace, record)
    _keep_a_session_store(workspace, source_id)
    (workspace / "flag").write_text("fixed")
    first_runs = (workspace / "first.count").read_text().splitlines()
    _run_the_engine_in_process(env)

    reply = await _continue(env, project, source_id)
    ended = await _wait_for_terminal(env, reply["continuation_run_id"])

    assert ended["status"] == "completed"
    assert (workspace / "first.count").read_text().splitlines() == first_runs
    async with await _connect(env.api) as ws:
        shown = await _request(
            ws,
            {
                "type": "runs.get",
                "project_id": project.id,
                "run_id": reply["continuation_run_id"],
            },
        )
    by_node = {node_run["node_id"]: node_run for node_run in shown["run"]["node_runs"]}
    assert by_node["first"]["reused_from_node_run_id"]
    assert by_node["second"].get("reused_from_node_run_id") is None
    assert by_node["third"]["status"] == "completed"
    assert not kept_session_store_exists(workspace, source_id)


async def test_a_continuation_that_fails_again_keeps_the_store_of_its_source(env):
    workspace = _make_workspace(env)
    project, record = _register(env, workspace)
    source_id = await _fail(env, workspace, record)
    _keep_a_session_store(workspace, source_id)
    _run_the_engine_in_process(env)

    reply = await _continue(env, project, source_id)
    ended = await _wait_for_terminal(env, reply["continuation_run_id"])

    assert ended["status"] == "failed"
    assert kept_session_store_exists(workspace, source_id)


async def test_pruning_the_history_of_a_run_removes_its_kept_session_store(env):
    workspace = _make_workspace(env)
    _project, record = _register(env, workspace)
    source_id = await _fail(env, workspace, record)
    _keep_a_session_store(workspace, source_id)

    pruned = prune_to_cap(env.db_path, cap_bytes=0)

    assert pruned > 0
    assert not kept_session_store_exists(workspace, source_id)
