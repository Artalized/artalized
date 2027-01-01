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


"""`runs.list` without `pipeline_id` lists a whole project's runs in one request.

The project-wide form replaces the one-request-per-pipeline enumeration clients
used to build "all runs of a project": newest first across every pipeline the
project owns, each run carrying its `pipeline_id` and `pipeline_name`, never a
run of another project, and filterable to several statuses at once.
"""

# ruff: noqa: F811

import sqlite3
from pathlib import Path

from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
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


def _seed_runs(db_path: Path, pipeline_id: str, runs: list[tuple[str, str, str]]) -> None:
    """Insert one branch and the given `(run id, status, start timestamp)` runs for a pipeline."""
    branch_id = f"branch-{pipeline_id}"
    snapshot_id = f"snap-{pipeline_id}"
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
        "VALUES (?, ?, '[]', '[]', '2026-01-01Z')",
        (snapshot_id, pipeline_id),
    )
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
        "on_cap_reached, created_at) VALUES (?, ?, 'main', 1, 'queue', '2026-01-01Z')",
        (branch_id, pipeline_id),
    )
    for run_number, (run_id, status, started) in enumerate(runs, start=1):
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
            "dag_snapshot_id, status, start_timestamp) VALUES (?, ?, ?, ?, 'api', ?, ?, ?)",
            (run_id, pipeline_id, branch_id, run_number, snapshot_id, status, started),
        )
    conn.commit()
    conn.close()


async def _list_runs(api, **fields) -> dict:
    async with await _connect(api) as ws:
        return await _send_recv(ws, {"type": "runs.list", **fields})


async def test_project_wide_runs_list_spans_pipelines_and_stays_inside_the_project(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    mine_dir = tmp_path / "mine"
    other_dir = tmp_path / "other"
    mine_dir.mkdir()
    other_dir.mkdir()
    mine = project_registry.register("mine", str(mine_dir))
    other = project_registry.register("other", str(other_dir))
    alpha = registry.register(str(mine_dir), "alpha.yaml")
    beta = registry.register(str(mine_dir), "beta.yaml")
    foreign = registry.register(str(other_dir), "foreign.yaml")
    _seed_runs(
        store._db_path,
        alpha.id,
        [
            ("a-old", "completed", "2026-04-01T00:00:00Z"),
            ("a-new", "running", "2026-04-03T00:00:00Z"),
        ],
    )
    _seed_runs(
        store._db_path,
        beta.id,
        [("b-mid", "waiting", "2026-04-02T00:00:00Z"), ("b-bad", "failed", "2026-04-04T00:00:00Z")],
    )
    _seed_runs(store._db_path, foreign.id, [("x-run", "running", "2026-04-05T00:00:00Z")])

    everything = await _list_runs(api, project_id=mine.id)
    assert everything["type"] == "runs_list"
    assert [run["id"] for run in everything["runs"]] == ["b-bad", "a-new", "b-mid", "a-old"]
    assert [run["pipeline_name"] for run in everything["runs"]] == [
        "beta",
        "alpha",
        "beta",
        "alpha",
    ]
    assert everything["runs"][1]["pipeline_id"] == alpha.id

    active = await _list_runs(api, project_id=mine.id, statuses=["running", "waiting"])
    assert [run["id"] for run in active["runs"]] == ["a-new", "b-mid"]

    paged = await _list_runs(api, project_id=mine.id, page=1, page_size=3)
    assert [run["id"] for run in paged["runs"]] == ["a-old"]
    assert paged["has_more"] is False

    foreign_only = await _list_runs(api, project_id=other.id)
    assert [run["id"] for run in foreign_only["runs"]] == ["x-run"]

    pipeline_form = await _list_runs(api, project_id=mine.id, pipeline_id=alpha.id)
    assert [run["id"] for run in pipeline_form["runs"]] == ["a-new", "a-old"]
    assert "pipeline_name" not in pipeline_form["runs"][0]


async def test_runs_list_rejects_a_malformed_statuses_filter(api):
    for bad in ([], ["running", "bogus"], "running", [3]):
        reply = await _list_runs(api, project_id="some-project", statuses=bad)
        assert reply["type"] == "error"
        assert reply["field"] == "statuses"
