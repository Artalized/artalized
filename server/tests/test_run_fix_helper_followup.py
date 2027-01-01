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

"""The run-fix helper's follow-up offers against a real failed run (REQ-PLATFORM-083 AC-004).

The failed run is a real engine run (see `test_runs_continue`) and `runs.fix` assembles its
failure context for real; the helper pipeline's own driver steps then turn a scripted agent
answer into the result, and `runs.continue` is exercised with the continuation that result
offers.
"""

# ruff: noqa: F811

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

import yaml

from tests.run_fix_helper_world import (
    drive,
    run_driver_step,
    seed_workspace,
    write_failure_context,
    write_file,
)
from tests.test_run_fix_helper_pack import _approve
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _connect,
    _continue,
    _fail,
    _make_workspace,
    _plan_by_node,
    _register,
    env,
)
from tests.test_runs_fix import (  # noqa: F401  (the autouse fixture is consumed by name)
    _fix,
    _register_helper,
    helper_config,
)


async def _helper_started(
    env, tmp_path, monkeypatch, agent_answer: dict
) -> tuple[dict, str, str, Path, str]:
    """Fail a run, hand it to the helper, and render and apply a scripted agent answer.

    Returns the helper's result, the project, the failed run id, the workspace and the helper run id.
    """
    workspace = _make_workspace(env)
    project, record = _register(env, workspace)
    _register_helper(env, workspace)
    run_id = await _fail(env, workspace, record)
    reply = await _fix(env, project, run_id)
    helper_inputs = json.loads(env.writer.get_run_raw(reply["helper_run_id"])["trigger_metadata"])

    scratch = tmp_path / "scratch"
    scratch.mkdir()
    code, staged = run_driver_step(workspace, scratch, monkeypatch, "stage", helper_inputs)
    assert code == 0
    answer = agent_answer(workspace) if callable(agent_answer) else agent_answer
    code, rendered = run_driver_step(
        workspace,
        scratch,
        monkeypatch,
        "render",
        {"failure_context": staged["failure_context"], **answer},
    )
    assert code == 0
    code, applied = run_driver_step(
        workspace, scratch, monkeypatch, "apply", {"upstream_output": rendered["proposal"]}
    )
    assert code == 0
    return json.loads(applied["result"]), project, run_id, workspace, reply["helper_run_id"]


def _fix_the_pipeline(workspace) -> dict:
    """An agent answer that rewrites the failing node's script so the run can succeed."""
    document = yaml.safe_load((workspace / "pipeline.yaml").read_text())
    document["pipeline"]["nodes"]["second"]["script"] = "echo second-output"
    return {
        "label": "fix_proposed",
        "cause": "The second node needs a flag file that does not exist.",
        "remedy_kind": "diff",
        "target": "pipeline",
        "summary": "Drop the flag check",
        "proposed_content": yaml.safe_dump(document, sort_keys=False),
    }


class TestContinuation:
    async def test_an_applied_diff_offers_a_continuation_that_reuses_completed_nodes(
        self, env, tmp_path, monkeypatch
    ):
        result, project, run_id, workspace, _ = await _helper_started(
            env, tmp_path, monkeypatch, _fix_the_pipeline
        )

        followup = result["followup"]
        assert result["applied"] is True and result["file"] == "pipeline.yaml"
        assert followup == {
            "kind": "continue",
            "run_id": run_id,
            "expected_difference": "pipeline.yaml",
            "accept_workspace_changes": False,
            "requires_confirmation": True,
        }

        refused = await _continue(env, project, run_id)
        assert refused["code"] == "workspace_changed"

        accepted = await _continue(env, project, run_id, accept_workspace_changes=True)
        assert accepted["type"] == "runs.continue_ok"
        assert _plan_by_node(accepted) == {
            "first": ("reuse", None),
            "second": ("rerun", "failed"),
            "third": ("rerun", "upstream_rerun"),
        }


class TestNewTriggerOffers:
    async def test_an_inputs_remedy_offers_a_new_trigger_with_the_corrected_inputs(
        self, env, tmp_path, monkeypatch
    ):
        result, *_ = await _helper_started(
            env,
            tmp_path,
            monkeypatch,
            {
                "label": "fix_proposed",
                "cause": "c",
                "remedy_kind": "inputs",
                "corrected_inputs": json.dumps({"greeting": "hi"}),
            },
        )

        assert result["applied"] is False
        assert result["followup"] == {
            "kind": "new_trigger",
            "pipeline": "pipeline.yaml",
            "inputs": {"greeting": "hi"},
        }

    async def test_a_grant_remedy_offers_a_new_trigger_after_the_owner_runs_the_command(
        self, env, tmp_path, monkeypatch
    ):
        result, *_ = await _helper_started(
            env,
            tmp_path,
            monkeypatch,
            {
                "label": "fix_proposed",
                "cause": "c",
                "remedy_kind": "grant",
                "capability": "network",
                "pack": "demo",
            },
        )

        assert result["applied"] is False
        assert result["followup"]["kind"] == "new_trigger"
        assert result["followup"]["inputs"] == {"greeting": "hello"}
        assert (
            result["followup"]["after"] == "artalized pack grant --capability network --pack demo"
        )

    async def test_a_diff_to_a_pack_pipeline_offers_a_new_trigger_of_the_copy(
        self, env, tmp_path, monkeypatch
    ):
        # The failed run's pipeline is rewritten in the context as a first-party pack's.
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _register_helper(env, workspace)
        run_id = await _fail(env, workspace, record)
        reply = await _fix(env, project, run_id)
        helper_inputs = json.loads(
            env.writer.get_run_raw(reply["helper_run_id"])["trigger_metadata"]
        )
        context_path = helper_inputs["failure_context_file"]
        context = json.loads(open(context_path, encoding="utf-8").read())
        context["pipeline"]["first_party_pack"] = True
        context["pipeline"]["config"] = "demo:pipelines/pipeline.yaml"
        open(context_path, "w", encoding="utf-8").write(json.dumps(context))

        scratch = tmp_path / "scratch"
        scratch.mkdir()
        _, staged = run_driver_step(workspace, scratch, monkeypatch, "stage", helper_inputs)
        answer = _fix_the_pipeline(workspace)
        _, rendered = run_driver_step(
            workspace,
            scratch,
            monkeypatch,
            "render",
            {"failure_context": staged["failure_context"], **answer},
        )
        _, applied = run_driver_step(
            workspace, scratch, monkeypatch, "apply", {"upstream_output": rendered["proposal"]}
        )

        result = json.loads(applied["result"])
        assert result["file"] == ".artalized/pipelines/pipeline.yaml"
        assert result["followup"]["kind"] == "new_trigger"
        assert result["followup"]["pipeline"] == ".artalized/pipelines/pipeline.yaml"
        assert (workspace / ".artalized/pipelines/pipeline.yaml").is_file()


class TestUsageAttribution:
    async def test_helper_usage_is_on_the_helper_run_and_never_on_the_failed_run_or_its_continuation(
        self, env, tmp_path, monkeypatch
    ):
        result, project, run_id, *_ = await _helper_started(
            env, tmp_path, monkeypatch, _fix_the_pipeline
        )
        continuation = (await _continue(env, project, run_id, accept_workspace_changes=True))[
            "continuation_run_id"
        ]

        # The helper's own propose agent, run for real on the mock profile in a state database
        # of its own, records its usage against the helper run id alone.
        (tmp_path / "helper").mkdir()
        helper_workspace = seed_workspace(tmp_path / "helper")
        write_file(helper_workspace, "scripts/build.py", "print('DEMO-BROKEN')\n")
        context_file = write_failure_context(helper_workspace)
        code, _, _, helper_db = await asyncio.to_thread(
            drive, helper_workspace, context_file, _approve
        )
        assert code == 0
        connection = sqlite3.connect(helper_db)
        helper_rows = connection.execute("SELECT run_id, node_id FROM node_run_usage").fetchall()
        connection.close()
        assert helper_rows and {row[0] for row in helper_rows} == {helper_rows[0][0]}
        assert helper_rows[0][0] not in {run_id, continuation}

        server_connection = env.writer._connect()
        try:
            on_subject_runs = server_connection.execute(
                "SELECT COUNT(*) FROM node_run_usage WHERE run_id IN (?, ?)", (run_id, continuation)
            ).fetchone()[0]
        finally:
            server_connection.close()
        assert on_subject_runs == 0
