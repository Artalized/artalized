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

"""REQ-CLI-042: `runs.get` with `view: summary`, and the unchanged answer without it."""

import io
import json
import sqlite3

import pytest

from artalized_pipeline.history_blobs import blob_digest_of, store_if_large
from tests.legacy_audit_rows import insert_audit_verdict, upsert_run_audit
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
    _seed_legacy_audit_option,
    _seed_run_data,
    _send_recv,
    api,
    deployer,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)

_RUN_ID = "run-seed-1"

_SUMMARY_RUN_FIELDS = {
    "id",
    "status",
    "end_message",
    "failure_reason",
    "binding_profile",
    "usage_total",
    "audit",
    "node_runs",
}
_SUMMARY_NODE_RUN_FIELDS = {
    "id",
    "node_id",
    "short_id",
    "node_name",
    "variable_scope",
    "item_key",
    "status",
    "usage",
    "served_model",
    "failure_diagnostic",
    "integration",
}

# The members of the full answer, recorded from the server before `view` existed.
_FULL_RUN_FIELDS = {
    "audit",
    "audit_option",
    "binding_profile",
    "branch_id",
    "branch_name",
    "dag_snapshot_id",
    "end_message",
    "end_status",
    "end_timestamp",
    "failure_kind",
    "failure_reason",
    "fan_out_branches",
    "id",
    "invocation_context",
    "max_retries",
    "node_runs",
    "non_interactive",
    "parent_run_id",
    "pipeline_id",
    "result",
    "run_number",
    "start_timestamp",
    "status",
    "timeout_seconds",
    "trigger_metadata",
    "trigger_source",
    "usage_total",
    "validation_errors",
    "watchdog",
}
_FULL_NODE_RUN_FIELDS = {
    "attempt",
    "audit_tokens",
    "audit_verdicts",
    "end_timestamp",
    "failure_diagnostic",
    "failure_reason",
    "id",
    "integration",
    "invocation_count",
    "invocations",
    "item_key",
    "last_output_at",
    "node_id",
    "node_identity",
    "node_name",
    "output",
    "output_chunks",
    "output_detail",
    "prompt_resolution",
    "recovery",
    "recovery_outputs",
    "resolved_inputs",
    "run_id",
    "served_model",
    "short_id",
    "start_timestamp",
    "status",
    "usage",
    "variable_scope",
}


def _seed(run_monitor, store, project_registry, registry, tmp_path, unprinted: str) -> str:
    """A run that fills every printed line, plus ``unprinted`` in each member no line shows."""
    workspace = tmp_path / "ws-summary"
    workspace.mkdir()
    project = project_registry.register("summary-proj", str(workspace))
    pipeline = registry.register(str(workspace), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)
    ending = json.dumps(
        {
            "kind": "pipeline",
            "captured_ending": {
                "end_status": "halted",
                "end_message": "nothing to deliver",
                "extra": unprinted,
            },
            "transcript": unprinted,
        }
    )
    stored_ending = store_if_large(run_monitor._blob_root, ending, 1)
    assert blob_digest_of(stored_ending) is not None
    diagnostic = json.dumps(
        {
            "failure_class": "configuration_error",
            "configuration_finding_detail": "the contract names no output",
            "observed": unprinted,
        }
    )
    with sqlite3.connect(store._db_path) as connection:
        connection.execute(
            "UPDATE runs SET status = 'failed', failure_reason = 'boom', result = ?, "
            "binding_profile = 'mock' WHERE id = ?",
            (unprinted, _RUN_ID),
        )
        connection.execute(
            "UPDATE node_runs SET output = ?, usage_input_tokens = 7, usage_output_tokens = 3, "
            "served_model = 'model-a' WHERE id = 'nr-1'",
            (f"build {unprinted}",),
        )
        connection.executemany(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, output, "
            "output_detail, failure_diagnostic, item_key) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    "nr-2",
                    _RUN_ID,
                    "call",
                    "completed",
                    "2026-04-01T00:00:02Z",
                    unprinted,
                    stored_ending,
                    None,
                    "items/0",
                ),
                (
                    "nr-3",
                    _RUN_ID,
                    "deploy",
                    "failed",
                    "2026-04-01T00:00:03Z",
                    unprinted,
                    None,
                    diagnostic,
                    None,
                ),
            ],
        )
        connection.execute(
            "INSERT INTO node_run_output_chunks (node_run_id, run_id, seq, stream, content, "
            "created_at) VALUES ('nr-1', ?, 1, 'stdout', ?, '2026-04-01T00:00:02Z')",
            (_RUN_ID, f"chunk {unprinted}"),
        )
        connection.execute(
            "INSERT INTO repair_integrations (id, finding_path, source_run_id, "
            "source_node_run_id, integration_pipeline, status, reason, created_at, updated_at) "
            "VALUES ('ri-1', ?, ?, 'nr-3', 'team/patch', 'not_started', 'switched off', "
            "'2026-04-01T00:00:04Z', '2026-04-01T00:00:04Z')",
            (f"finding-{unprinted}.json", _RUN_ID),
        )
    _seed_legacy_audit_option(run_monitor, _RUN_ID, ("intent", "fit"), 3)
    insert_audit_verdict(
        run_monitor, _RUN_ID, "nr-1", "fit", 1, "finding", severity="info", reason=unprinted
    )
    insert_audit_verdict(
        run_monitor, _RUN_ID, "nr-1", "intent", 1, "cached", cached_verdict="finding"
    )
    upsert_run_audit(
        run_monitor, _RUN_ID, "completed", scopes=["intent", "fit"], items_total=2, items_done=2
    )
    return project.id


async def _runs_get(api, project_id: str, **members) -> dict:
    async with await _connect(api) as ws:
        return await _send_recv(
            ws, {"type": "runs.get", "run_id": _RUN_ID, "project_id": project_id, **members}
        )


@pytest.fixture
def project_id(run_monitor, store, project_registry, registry, tmp_path):
    return _seed(run_monitor, store, project_registry, registry, tmp_path, "unprinted")


async def test_summary_carries_the_listed_members_only(api, project_id):
    reply = await _runs_get(api, project_id, view="summary")

    assert reply["type"] == "run"
    run = reply["run"]
    assert set(run) == _SUMMARY_RUN_FIELDS
    build, call, deploy = run["node_runs"]
    assert set(build) == set(deploy) == _SUMMARY_NODE_RUN_FIELDS
    assert set(call) == _SUMMARY_NODE_RUN_FIELDS | {"output_detail"}
    assert json.loads(call["output_detail"]) == {
        "kind": "pipeline",
        "captured_ending": {"end_status": "halted", "end_message": "nothing to deliver"},
    }
    assert build["failure_diagnostic"] is None
    assert json.loads(deploy["failure_diagnostic"]) == {
        "failure_class": "configuration_error",
        "configuration_finding_detail": "the contract names no output",
    }
    assert build["integration"] is None
    assert deploy["integration"] == {
        "status": "not_started",
        "pipeline": "team/patch",
        "integration_run_id": None,
        "reason": "switched off",
    }
    assert set(run["audit"]) == {
        "status",
        "status_reason",
        "progress",
        "token_cost",
        "verdicts",
    }
    assert sorted(run["audit"]["verdicts"], key=lambda verdict: verdict["verdict"]) == [
        {"verdict": "cached", "cached_verdict": "finding"},
        {"verdict": "finding", "cached_verdict": None},
    ]


async def test_summary_size_does_not_depend_on_data_no_line_prints(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    unprinted = "x" * 20_000
    project_id = _seed(run_monitor, store, project_registry, registry, tmp_path, unprinted)

    reply = await _runs_get(api, project_id, view="summary")

    assert "xxxx" not in json.dumps(reply)


async def test_status_prints_the_same_lines_from_the_summary_and_the_full_record(api, project_id):
    pytest.importorskip("artalized_cli")
    from artalized_cli.commands import runs as runs_command

    printed = []
    for members in ({}, {"view": "summary"}):
        reply = await _runs_get(api, project_id, **members)

        class RecordedAnswer:
            async def request(self, _message, expected_types, timeout=None, reply=reply):
                return reply

        stdout = io.StringIO()
        await runs_command._status(
            RecordedAnswer(),
            _RUN_ID,
            project_id,
            as_json=False,
            stdout=stdout,
            stderr=io.StringIO(),
        )
        printed.append(stdout.getvalue())

    full, summary = printed
    assert summary == full
    for line in (
        f"run {_RUN_ID} failed (boom)",
        "profile: mock",
        "build: completed (in=7 out=3 model=model-a)",
        "call [items/0]: completed",
        "callee ended: halted (nothing to deliver)",
        "failure_class: configuration_error -- the contract names no output",
        "integration: not started (team/patch) - switched off",
        "audit: completed 2/2 (2 findings, 1 cached",
    ):
        assert line in full


async def test_without_view_every_member_keeps_its_full_value(api, project_id):
    run = (await _runs_get(api, project_id))["run"]

    assert set(run) == _FULL_RUN_FIELDS
    assert all(set(node_run) == _FULL_NODE_RUN_FIELDS for node_run in run["node_runs"])
    build, call, _deploy = run["node_runs"]
    assert build["output"] == "build unprinted"
    assert build["output_chunks"] == ["chunk unprinted"]
    assert build["resolved_inputs"] == {}
    assert json.loads(call["output_detail"])["transcript"] == "unprinted"
    assert {verdict["reason"] for verdict in run["audit"]["verdicts"]} == {"unprinted", None}


@pytest.mark.parametrize("view", ["full", "", None, 1, ["summary"]])
async def test_an_unknown_view_is_refused_and_names_the_field(api, project_id, view):
    reply = await _runs_get(api, project_id, view=view)

    assert reply["type"] == "error"
    assert reply["field"] == "view"
    assert "summary" in reply["message"]
    assert "run" not in reply
