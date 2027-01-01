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

"""A run started from an entry plan carries the plan on every read (REQ-PIPELINE-136 AC-008).

One run is started for each origin of a plan: the probe, the caller and a `fresh`
start over reported work; a plain run keeps its shape.
"""

from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _make_workspace,
    _register,
    env,
)
from tests.test_runs_enter import (
    EVIDENCE,
    _declare_probe,
    _enter,
    _probe_document,
    _send_message,
)


async def _show(env, project, run_id: str) -> dict:
    reply = await _send_message(
        env, {"type": "runs.get", "project_id": project.id, "run_id": run_id}
    )
    return reply["run"]


class TestTheRunRecordsItsPlan:
    async def test_a_probe_plan_records_each_node_with_its_origin_and_evidence(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("done"))

        started = await _enter(env, project, record)
        run = await _show(env, project, started["run_id"])

        assert run["started_from_entry_plan"] is True
        stored = run["entry_plan"]
        assert stored["plan"]["entry_nodes"] == ["second"]
        assert stored["plan"]["assumed"]["first"]["origin"] == "probe"
        assert stored["plan"]["assumed"]["first"]["outputs"] == {"output": "first-output"}
        assert stored["probe_result"]["nodes"]["first"]["state"] == "done"
        assert {item["node_id"]: item["decision"] for item in stored["decisions"]} == {
            "first": "assumed",
            "second": "rerun",
            "third": "rerun",
        }

    async def test_a_caller_plan_records_the_caller_as_the_origin(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        plan = {
            "entry_nodes": ["second"],
            "assumed": {"first": {"outputs": {"output": "supplied"}, "evidence": EVIDENCE}},
        }

        started = await _enter(env, project, record, entry_plan=plan)
        run = await _show(env, project, started["run_id"])

        assert started["type"] == "runs.enter_ok", started
        assert run["entry_plan"]["plan"]["assumed"]["first"]["origin"] == "caller"

    async def test_a_fresh_start_over_reported_work_is_marked(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("done"))

        started = await _send_message(
            env, {"type": "trigger_pipeline", "pipeline_id": record.id, "fresh": True}
        )
        run = await _show(env, project, started["run_id"])

        assert run["fresh_over_existing_work"] is True
        assert "started_from_entry_plan" not in run

    async def test_a_plain_run_carries_none_of_the_fields(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)

        started = await _send_message(env, {"type": "trigger_pipeline", "pipeline_id": record.id})
        run = await _show(env, project, started["run_id"])

        assert not {"started_from_entry_plan", "fresh_over_existing_work", "entry_plan"} & set(run)
