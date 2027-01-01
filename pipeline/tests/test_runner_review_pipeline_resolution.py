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

"""Regression test for bug-010: review HITL items must not be attributed to
an arbitrary sibling pipeline registered in the same workspace.

`_resolve_registered_pipeline_id` used to pick "any pipelines row for this
workspace_path", which is wrong the moment a workspace has more than one
registered pipeline. This drives it directly against a minimal DB carrying
two pipelines registered in the same workspace, plus a nested-run's
parent_run_id chain, and asserts the correct row is always chosen.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from artalized_pipeline.runner import _resolve_registered_pipeline_id

_PIPELINES_SCHEMA = """
CREATE TABLE pipelines (
    id TEXT PRIMARY KEY,
    workspace_path TEXT NOT NULL
);
"""

_RUNS_SCHEMA = """
CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    pipeline_id TEXT NOT NULL,
    parent_run_id TEXT
);
"""


def _make_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path))
    conn.executescript(_PIPELINES_SCHEMA + _RUNS_SCHEMA)
    conn.commit()
    return conn


class TestExactMatchPreferred:
    """A top-level run whose definition id already is its own registered row."""

    def test_exact_id_match_wins_over_a_sibling_in_the_same_workspace(self, tmp_path) -> None:
        db_path = tmp_path / "state.db"
        workspace = tmp_path / "ws"
        workspace.mkdir()
        conn = _make_db(db_path)
        try:
            conn.execute(
                "INSERT INTO pipelines (id, workspace_path) VALUES (?, ?)",
                ("pack/pipeline-a", str(workspace.resolve())),
            )
            conn.execute(
                "INSERT INTO pipelines (id, workspace_path) VALUES (?, ?)",
                ("pack/pipeline-b", str(workspace.resolve())),
            )
            conn.commit()
        finally:
            conn.close()

        resolved = _resolve_registered_pipeline_id(db_path, workspace, "pack/pipeline-b")
        assert resolved == "pack/pipeline-b"


class TestNestedInvocationWalksToTopLevelRun:
    """A review node inside a sub-pipeline resolves to the top-level run's row."""

    def test_nested_run_resolves_top_level_pipeline_id(self, tmp_path) -> None:
        db_path = tmp_path / "state.db"
        workspace = tmp_path / "ws"
        workspace.mkdir()
        conn = _make_db(db_path)
        try:
            # Two sibling pipelines registered in this workspace -- only the
            # top-level one has a `pipelines` row; the sub-pipeline invoked by
            # it does not.
            conn.execute(
                "INSERT INTO pipelines (id, workspace_path) VALUES (?, ?)",
                ("pack/top-level", str(workspace.resolve())),
            )
            conn.execute(
                "INSERT INTO pipelines (id, workspace_path) VALUES (?, ?)",
                ("pack/unrelated-sibling", str(workspace.resolve())),
            )
            conn.execute(
                "INSERT INTO runs (id, pipeline_id, parent_run_id) VALUES (?, ?, NULL)",
                ("run-top", "pack/top-level"),
            )
            conn.execute(
                "INSERT INTO runs (id, pipeline_id, parent_run_id) VALUES (?, ?, ?)",
                ("run-nested", "pack/sub-pipeline", "run-top"),
            )
            conn.commit()
        finally:
            conn.close()

        resolved = _resolve_registered_pipeline_id(
            db_path, workspace, "pack/sub-pipeline", run_id="run-nested"
        )
        assert resolved == "pack/top-level"


class TestFallbackWhenNothingResolves:
    def test_falls_back_to_the_definition_id_when_no_row_matches(self, tmp_path) -> None:
        db_path = tmp_path / "state.db"
        workspace = tmp_path / "ws"
        workspace.mkdir()
        _make_db(db_path).close()

        resolved = _resolve_registered_pipeline_id(db_path, workspace, "pack/unregistered")
        assert resolved == "pack/unregistered"


class TestUnregisteredStandaloneState:
    """A standalone engine state database (an exercise run) has no `pipelines` table."""

    def test_missing_pipelines_table_falls_back_to_the_definition_id(self, tmp_path) -> None:
        db_path = tmp_path / "state.db"
        sqlite3.connect(str(db_path)).close()

        resolved = _resolve_registered_pipeline_id(
            db_path, tmp_path / "ws", "pack/standalone", run_id="run-1"
        )

        assert resolved == "pack/standalone"
