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

"""`runs.continue` consults the pipeline's state probe where the record cannot decide (REQ-PIPELINE-136 AC-007).

The source run is real (see `test_runs_continue`); the pipeline is then edited so the
recorded result of its first node no longer counts and a probe is declared.
"""

import json

import yaml

from artalized_pipeline.identity import IdentityStore
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _continue,
    _fail,
    _make_workspace,
    _register,
    env,
)


def _declare_probe(workspace, document: dict, *, change_first: bool = True) -> None:
    path = workspace / "pipeline.yaml"
    config = yaml.safe_load(path.read_text())
    if change_first:
        config["pipeline"]["nodes"]["first"]["script"] += "; true"
    config["pipeline"]["state_probe"] = {"script": f"cat <<'JSON'\n{json.dumps(document)}\nJSON\n"}
    path.write_text(yaml.dump(config))


def _document(first_state: str, second_state: str = "not_done") -> dict:
    first = {"state": first_state}
    if first_state == "done":
        first["outputs"] = {"output": "first-output"}
        first["evidence"] = [{"kind": "file", "locator": "pipeline.yaml", "note": "the pipeline"}]
    return {
        "schema_version": 1,
        "nodes": {
            "first": first,
            "second": {"state": second_state},
            "third": {"state": "not_done"},
        },
        "contradictions": [],
    }


class TestTheProbeDecidesWhatTheRecordCannot:
    async def test_a_dry_run_answers_the_probe_result_and_the_plan_and_creates_nothing(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        _declare_probe(workspace, _document("done"))
        (workspace / "flag").write_text("fixed")

        reply = await _continue(
            env, project, source_id, dry_run=True, accept_workspace_changes=True
        )

        assert reply["type"] == "runs.continue_ok", reply
        assert reply["dry_run"] is True
        assert reply["probe_result"]["nodes"]["first"]["state"] == "done"
        assert reply["entry_plan"]["assumed"]["first"]["outputs"] == {"output": "first-output"}
        assert env.started == []

    async def test_a_pipeline_with_no_probe_answers_no_entry_plan(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        (workspace / "flag").write_text("fixed")

        reply = await _continue(env, project, source_id, dry_run=True)

        assert reply["type"] == "runs.continue_ok", reply
        assert "entry_plan" not in reply

    async def test_a_started_continuation_keeps_the_derived_plan_on_its_row(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        _declare_probe(workspace, _document("done"))
        (workspace / "flag").write_text("fixed")

        reply = await _continue(env, project, source_id, accept_workspace_changes=True)

        assert reply["type"] == "runs.continue_ok", reply
        record_of_plan = IdentityStore(env.db_path).get_entry_plan_record(
            reply["continuation_run_id"]
        )
        assert "first" in record_of_plan["plan"]["assumed"]


class TestAContradictionRefusesTheStart:
    async def test_a_done_node_reading_from_a_node_that_runs_creates_no_run(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        document = _document("not_done", second_state="done")
        document["nodes"]["second"]["outputs"] = {"output": "x"}
        document["nodes"]["second"]["evidence"] = [
            {"kind": "file", "locator": "pipeline.yaml", "note": "the pipeline"}
        ]
        _declare_probe(workspace, document)

        reply = await _continue(
            env, project, source_id, accept_workspace_changes=True, from_state=True
        )

        assert reply["type"] == "error"
        assert reply["code"] == "state_contradiction"
        assert env.started == []
