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

"""A run started through the server's trigger path resolves its pack's workspace settings (REQ-PIPELINE-141).

The run is created by `trigger_pipeline`, so it is the row every launcher gets; the worker
(`run_pipeline`, what the server spawns) then resolves the pack's `config_sources` from the
project's own file, and `runs.get` returns each setting's value and origin.
"""

import asyncio
import json
import sqlite3

import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from tests.test_runs_continue import _git, env  # noqa: F401  (the fixture is consumed by name)
from tests.test_runs_enter import _send_message

PACK_PIPELINE = "demo:pipelines/p.yaml"


def _make_pack_workspace(env, workspace_value: str | None):
    workspace = (env.tmp_path / "ws").resolve()
    pack = workspace / ".artalized" / "packs" / "demo"
    (pack / "pipelines").mkdir(parents=True)
    (pack / "manifest.json").write_text(
        json.dumps(
            {
                "name": "demo",
                "config_sources": {
                    "files": [".tool/config.json"],
                    "settings": {"mode": {"key": "tool.mode", "values": ["fast", "slow"]}},
                },
            }
        )
    )
    (pack / "pipelines" / "p.config.json").write_text(json.dumps({"mode": "fast"}))
    nodes = {
        "step": {
            "type": "script",
            "script": "echo ok",
            "outputs": {"output": "stdout"},
            "input": {"mode": "${config.mode}"},
        },
        "slow_only": {
            "type": "script",
            "script": "echo slow",
            "when": "config.mode == 'slow'",
            "input": {"upstream": "${nodes.step.output}"},
        },
    }
    (pack / "pipelines" / "p.yaml").write_text(yaml.dump({"pipeline": {"id": "p", "nodes": nodes}}))
    if workspace_value is not None:
        (workspace / ".tool").mkdir()
        (workspace / ".tool" / "config.json").write_text(
            json.dumps({"tool": {"mode": workspace_value}})
        )
    _git(workspace, "init", "-q", "-b", "main")
    return workspace, pack / "pipelines" / "p.yaml"


async def _triggered_run(env, workspace_value: str | None) -> dict:
    workspace, pipeline_yaml = _make_pack_workspace(env, workspace_value)
    project = env.projects.register("config-project", str(workspace))
    record = env.registry.register(str(workspace), PACK_PIPELINE, max_retries=0)

    started = await _send_message(env, {"type": "trigger_pipeline", "pipeline_id": record.id})
    await asyncio.to_thread(
        run_pipeline,
        record.id,
        pipeline_yaml,
        workspace,
        EngineStateStore(env.db_path),
        run_id=started["run_id"],
        identity_store=IdentityStore(env.db_path),
        hitl_db_path=env.db_path,
    )
    reply = await _send_message(
        env, {"type": "runs.get", "project_id": project.id, "run_id": started["run_id"]}
    )
    run = reply["run"]
    with sqlite3.connect(env.db_path) as connection:
        run["step_mode_input"] = connection.execute(
            "SELECT value FROM run_variables WHERE run_id = ? AND scope = 'nodes.step.input' "
            "AND key = 'mode'",
            (run["id"],),
        ).fetchone()
    run["gated_status"] = {
        node_run["node_id"]: node_run["status"]
        for node_run in IdentityStore(env.db_path).list_node_runs(run["id"])
    }.get("slow_only")
    return run


class TestTheTriggerPath:
    async def test_the_gates_and_references_follow_the_workspace_value_and_the_api_returns_it(
        self, env
    ):
        run = await _triggered_run(env, "slow")

        assert run["resolved_config"] == {"p": {"mode": {"value": "slow", "origin": "workspace"}}}
        assert run["config_source_files"] == {
            "demo": [{"file": ".tool/config.json", "status": "included", "reason": "no conditions"}]
        }
        assert run["step_mode_input"] == ("slow",)
        assert run["gated_status"] == "completed"

    async def test_a_project_without_the_file_runs_on_the_pipeline_default(self, env):
        run = await _triggered_run(env, None)

        assert run["resolved_config"] == {"p": {"mode": {"value": "fast", "origin": "default"}}}
        assert run["gated_status"] == "skipped"
