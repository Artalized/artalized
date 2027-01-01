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

"""`runs.fix` over a real WebSocket (REQ-PLATFORM-083 AC-001).

The failed source run is real (see `test_runs_continue`); the helper pipeline is stood in for
by a workspace pipeline registered under the helper's configuration name, and the runner is a
recorder, so a test observes the verb's answer, the rows it wrote and what it started.
"""

import json

import pytest
import yaml

from artalized_server import run_fix_helper
from artalized_server.capabilities import (
    VERB_CAPABILITIES,
    VERB_SCOPE_SOURCES,
    VERB_STABILITY,
    Capability,
    ScopeSource,
    Stability,
)
from artalized_server.run_fix_helper import _exit_code
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _connect,
    _fail,
    _make_workspace,
    _register,
    _request,
    env,
)

HELPER_STAND_IN = "helper.yaml"


@pytest.fixture(autouse=True)
def helper_config(monkeypatch):
    monkeypatch.setattr(run_fix_helper, "HELPER_PIPELINE_CONFIG", HELPER_STAND_IN)


def _register_helper(env, workspace):
    (workspace / HELPER_STAND_IN).write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": "run-fix-helper",
                    "nodes": {"only": {"type": "script", "script": "echo hi"}},
                }
            }
        )
    )
    return env.registry.register(str(workspace), HELPER_STAND_IN, max_retries=0)


async def _fix(env, project, run_id, **fields):
    async with await _connect(env.api) as ws:
        return await _request(
            ws, {"type": "runs.fix", "project_id": project.id, "run_id": run_id, **fields}
        )


def _run_count(env) -> int:
    with env.writer._connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]


def test_the_verb_is_a_public_trigger_verb_scoped_by_project_and_run():
    assert VERB_CAPABILITIES["runs.fix"] is Capability.TRIGGER
    assert VERB_STABILITY["runs.fix"] is Stability.PUBLIC
    assert VERB_SCOPE_SOURCES["runs.fix"] == (ScopeSource.PROJECT_ID, ScopeSource.RUN_ID)


class TestAcceptedRequest:
    async def test_a_failed_run_starts_the_helper_as_a_run_of_its_own(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        helper = _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record)

        reply = await _fix(env, project, run_id)

        assert reply["type"] == "runs.fix_ok"
        assert reply["node_id"] == "second"
        assert reply["helper_run_id"] != run_id
        assert [entry["run_id"] for entry in env.started] == [reply["helper_run_id"]]
        assert env.started[0]["pipeline_id"] == helper.id
        helper_row = env.writer.get_run_raw(reply["helper_run_id"])
        inputs = json.loads(helper_row["trigger_metadata"])
        assert inputs["failed_run_id"] == run_id
        context = json.loads(open(inputs["failure_context_file"], encoding="utf-8").read())
        assert context["node_id"] == "second"
        assert context["node_type"] == "script"
        assert context["failure_reason"]
        assert "pipeline" in context and "yaml" in context["pipeline"]
        assert context["script"]["text"] is None or isinstance(context["script"]["text"], str)
        assert context["incidents"] is not None
        assert "run_inputs" in context and "exit_code" in context

    async def test_an_explicit_failed_node_is_accepted(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record)

        reply = await _fix(env, project, run_id, node_id="second")

        assert reply["type"] == "runs.fix_ok"


class TestRefusals:
    async def test_a_run_that_is_not_failed_is_invalid_status(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record, end_status="cancelled")
        before = _run_count(env)

        reply = await _fix(env, project, run_id)

        assert (reply["type"], reply["code"]) == ("error", "invalid_status")
        assert _run_count(env) == before and env.started == []

    async def test_a_node_that_did_not_fail_is_node_not_failed(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record)
        before = _run_count(env)

        reply = await _fix(env, project, run_id, node_id="first")

        assert reply["code"] == "node_not_failed"
        assert _run_count(env) == before and env.started == []

    async def test_a_run_without_exactly_one_failed_node_is_node_required(self, env, monkeypatch):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record)
        monkeypatch.setattr(run_fix_helper, "_failed_node_runs", lambda run: [])
        before = _run_count(env)

        reply = await _fix(env, project, run_id)

        assert reply["code"] == "node_required"
        assert reply["failed_nodes"] == []
        assert _run_count(env) == before and env.started == []

    async def test_several_failed_nodes_are_listed_in_node_required(self, env, monkeypatch):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record)
        failed = run_fix_helper._failed_node_runs
        monkeypatch.setattr(
            run_fix_helper,
            "_failed_node_runs",
            lambda run: failed(run) + [{**failed(run)[0], "node_id": "other", "short_id": None}],
        )

        reply = await _fix(env, project, run_id)

        assert reply["code"] == "node_required"
        assert reply["failed_nodes"] == ["second", "other"]
        assert env.started == []

    async def test_a_run_of_the_helper_pipeline_is_helper_not_offered(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record)
        run_fix_helper.HELPER_PIPELINE_CONFIG = record.pipeline_config
        before = _run_count(env)

        reply = await _fix(env, project, run_id)

        assert reply["code"] == "helper_not_offered"
        assert _run_count(env) == before and env.started == []

    async def test_an_unregistered_helper_is_helper_unavailable(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        run_id = await _fail(env, workspace, record)
        before = _run_count(env)

        reply = await _fix(env, project, run_id)

        assert reply["code"] == "helper_unavailable"
        assert f"pack register --project {project.id} --pack artalized`" in reply["message"]
        assert _run_count(env) == before and env.started == []

    async def test_an_unknown_run_is_not_found_and_a_missing_field_is_named(self, env):
        workspace = _make_workspace(env)
        project, _ = _register(env, workspace)

        assert (await _fix(env, project, "no-such-run"))["code"] == "not_found"
        async with await _connect(env.api) as ws:
            reply = await _request(ws, {"type": "runs.fix", "project_id": project.id})
        assert (reply["code"], reply["field"]) == ("missing_field", "run_id")


@pytest.mark.parametrize(
    ("diagnostic", "expected"),
    [
        ('{"exit_code": 3}', 3),
        ({"exit_code": -9}, -9),
        ('{"exit_code": true}', None),
        ("{}", None),
        ("not json", None),
        (None, None),
    ],
)
def test_the_exit_code_is_read_from_the_structured_failure_diagnostic(diagnostic, expected):
    node_run = {
        "failure_reason": "Script node 'x' exited with code 7: boom",
        "failure_diagnostic": diagnostic,
    }
    assert _exit_code(node_run) == expected
