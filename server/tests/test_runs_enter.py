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

"""`runs.enter` and the probe-aware `trigger_pipeline` (REQ-PIPELINE-136 AC-007, AC-009).

The workspace is the one `test_runs_continue` builds; no run exists for it, so the
state probe (or the caller) is the only source of the entry plan.
"""

import json

import yaml

from artalized_pipeline.identity import IdentityStore
from artalized_server.public_api import PUBLIC_API_VERSION
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _connect,
    _make_workspace,
    _register,
    _request,
    env,
)

EVIDENCE = [{"kind": "file", "locator": "pipeline.yaml", "note": "the pipeline"}]


def _probe_document(first_state: str) -> dict:
    first = {"state": first_state}
    if first_state == "done":
        first["outputs"] = {"output": "first-output"}
        first["evidence"] = EVIDENCE
    return {
        "schema_version": 1,
        "nodes": {"first": first, "second": {"state": "not_done"}, "third": {"state": "not_done"}},
        "contradictions": [],
    }


def _declare_probe(workspace, document: dict) -> None:
    path = workspace / "pipeline.yaml"
    config = yaml.safe_load(path.read_text())
    config["pipeline"]["state_probe"] = {"script": f"cat <<'JSON'\n{json.dumps(document)}\nJSON\n"}
    path.write_text(yaml.dump(config))


async def _send_message(env, message: dict) -> dict:
    async with await _connect(env.api) as ws:
        return await _request(ws, message)


async def _enter(env, project, record, **fields) -> dict:
    return await _send_message(
        env,
        {"type": "runs.enter", "project_id": project.id, "pipeline_id": record.id, **fields},
    )


class TestEnteringFromTheProbe:
    async def test_the_probe_decides_and_the_run_starts_headless_at_the_entry(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("done"))

        reply = await _enter(env, project, record)

        assert reply["type"] == "runs.enter_ok", reply
        assert reply["entry_plan"]["entry_nodes"] == ["second"]
        assert reply["entry_plan"]["assumed"]["first"]["outputs"] == {"output": "first-output"}
        assert reply["state_probe_timeout_seconds"] > 0
        assert [started["run_id"] for started in env.started] == [reply["run_id"]]

    async def test_a_dry_run_answers_the_plan_and_creates_no_run(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("done"))

        reply = await _enter(env, project, record, dry_run=True)

        assert reply["type"] == "runs.enter_ok"
        assert reply["dry_run"] is True and reply["run_id"] is None
        assert env.started == []

    async def test_a_pipeline_with_no_probe_and_no_plan_is_refused(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)

        reply = await _enter(env, project, record)

        assert reply["type"] == "error"
        assert reply["code"] == "no_state_probe"
        assert env.started == []

    async def test_a_malformed_entry_plan_is_refused_as_invalid_input(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)

        reply = await _enter(env, project, record, entry_plan="not-an-object")

        assert reply["code"] == "invalid_input"
        assert reply["field"] == "entry_plan"


class TestValidatorRefusal:
    async def test_a_refused_plan_names_its_code_and_creates_no_run(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        plans = {
            "unknown_node": {"entry_nodes": ["nowhere"], "assumed": {}},
            "invalid_output": {
                "entry_nodes": ["second"],
                "assumed": {"first": {"outputs": {"output": 7}, "evidence": EVIDENCE}},
            },
        }

        replies = {
            code: await _enter(env, project, record, entry_plan=plan)
            for code, plan in plans.items()
        }

        assert {code: reply.get("code") for code, reply in replies.items()} == {
            code: code for code in plans
        }, replies
        connection = env.writer._connect()
        try:
            runs = connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        finally:
            connection.close()
        assert runs == 0 and env.started == []


class TestTheProbeSpendsNothing:
    async def test_a_dry_run_and_a_refused_trigger_leave_the_usage_ledger_and_runs_empty(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("done"))

        await _enter(env, project, record, dry_run=True)
        refused = await _send_message(env, {"type": "trigger_pipeline", "pipeline_id": record.id})

        assert refused["code"] == "work_exists"
        connection = env.writer._connect()
        try:
            usage_rows = connection.execute("SELECT COUNT(*) FROM node_run_usage").fetchone()[0]
            node_runs = connection.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
            runs = connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        finally:
            connection.close()
        assert (usage_rows, node_runs, runs) == (0, 0, 0)


class TestTriggerWithAProbe:
    async def test_reported_work_answers_work_exists_naming_the_enter_verb(self, env):
        workspace = _make_workspace(env)
        _project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("done"))

        reply = await _send_message(env, {"type": "trigger_pipeline", "pipeline_id": record.id})

        assert reply["type"] == "error"
        assert reply["code"] == "work_exists"
        assert reply["verb"] == "runs.enter"
        assert env.started == []

    async def test_fresh_starts_at_the_first_node_and_records_the_work_that_existed(self, env):
        workspace = _make_workspace(env)
        _project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("done"))

        reply = await _send_message(
            env, {"type": "trigger_pipeline", "pipeline_id": record.id, "fresh": True}
        )

        assert reply["type"] == "pipeline_triggered", reply
        assert len(env.started) == 1
        store = IdentityStore(env.db_path)
        assert store.get_run(reply["run_id"])["fresh_over_existing_work"] == 1
        assert store.get_executable_entry_plan(reply["run_id"]) is None

    async def test_a_probe_that_reports_no_work_starts_normally(self, env):
        workspace = _make_workspace(env)
        _project, record = _register(env, workspace)
        _declare_probe(workspace, _probe_document("not_done"))

        reply = await _send_message(env, {"type": "trigger_pipeline", "pipeline_id": record.id})

        assert reply["type"] == "pipeline_triggered", reply

    async def test_a_pipeline_without_a_probe_triggers_as_before(self, env):
        workspace = _make_workspace(env)
        _project, record = _register(env, workspace)

        reply = await _send_message(env, {"type": "trigger_pipeline", "pipeline_id": record.id})

        assert reply["type"] == "pipeline_triggered", reply


class TestPublishedFacts:
    async def test_the_listing_reports_whether_a_pipeline_declares_a_probe(self, env):
        workspace = _make_workspace(env)
        _project, record = _register(env, workspace)
        before = await _send_message(env, {"type": "list_pipelines"})
        _declare_probe(workspace, _probe_document("not_done"))
        after = await _send_message(env, {"type": "list_pipelines"})

        def declared(listing: dict) -> bool:
            return next(p for p in listing["pipelines"] if p["id"] == record.id)[
                "declares_state_probe"
            ]

        assert (declared(before), declared(after)) == (False, True)

    async def test_server_info_publishes_the_probe_time_limit_and_the_api_version(self, env):
        info = await _send_message(env, {"type": "server.info"})

        assert info["state_probe_timeout_seconds"] > 0
        assert info["public_api_version"] == PUBLIC_API_VERSION
