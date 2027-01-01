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

"""REQ-PIPELINE-151 AC-002: the `pipeline_audit.get` WebSocket verb."""

from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
    _seeded_usage_project,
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


async def _seeded_pipeline(store, project_registry, registry, tmp_path):
    import sqlite3

    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-pipeline-audit"
    )
    with sqlite3.connect(store._db_path) as conn:
        pipeline_id = conn.execute(
            "SELECT pipeline_id FROM runs WHERE id = ?", (run_id,)
        ).fetchone()[0]
    return project, pipeline_id


async def test_pipeline_audit_get_replies_with_the_audit(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, pipeline_id = await _seeded_pipeline(store, project_registry, registry, tmp_path)
    async with await _connect(api) as ws:
        reply = await _send_recv(
            ws,
            {"type": "pipeline_audit.get", "project_id": project.id, "pipeline_id": pipeline_id},
        )
    assert reply["type"] == "pipeline_audit"
    assert reply["pipeline_id"] == pipeline_id
    assert {"thresholds", "runs", "nodes", "findings", "suspects"} <= set(reply)


async def test_pipeline_audit_get_requires_project_and_pipeline(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, _pipeline_id = await _seeded_pipeline(store, project_registry, registry, tmp_path)
    async with await _connect(api) as ws:
        missing_pipeline = await _send_recv(
            ws, {"type": "pipeline_audit.get", "project_id": project.id}
        )
        missing_project = await _send_recv(ws, {"type": "pipeline_audit.get", "pipeline_id": "x"})
    assert missing_pipeline["type"] == "error" and missing_pipeline["field"] == "pipeline_id"
    assert missing_project["type"] == "error" and missing_project["field"] == "project_id"


async def test_pipeline_audit_get_rejects_an_invalid_argument(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, pipeline_id = await _seeded_pipeline(store, project_registry, registry, tmp_path)
    async with await _connect(api) as ws:
        bad_last_runs = await _send_recv(
            ws,
            {
                "type": "pipeline_audit.get",
                "project_id": project.id,
                "pipeline_id": pipeline_id,
                "last_runs": 0,
            },
        )
        bad_window = await _send_recv(
            ws,
            {
                "type": "pipeline_audit.get",
                "project_id": project.id,
                "pipeline_id": pipeline_id,
                "started_after": 5,
            },
        )
    assert bad_last_runs["code"] == "invalid_request"
    assert bad_window["code"] == "invalid_request"
