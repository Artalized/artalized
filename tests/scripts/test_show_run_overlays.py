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

"""REQ-PIPELINE-120 bug-003: demo/scripts/show_run_overlays.py finds a run by pipeline name."""

import importlib.util
import json
import sqlite3
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "show_run_overlays.py"
_spec = importlib.util.spec_from_file_location("show_run_overlays", SCRIPT)
show_run_overlays = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(show_run_overlays)

OVERLAY_ENTRY = {
    "file": ".artalized/overlays/reference/example-project-overlay.yaml",
    "content_hash": "ab" * 32,
    "changed_node_ids": ["step", "override"],
}


def _state_db(path: Path) -> sqlite3.Connection:
    """A minimal state store: `runs.pipeline_id` is the registration UUID, not the name."""
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    connection.execute("CREATE TABLE pipelines (id TEXT PRIMARY KEY, pipeline_config TEXT)")
    connection.execute(
        "CREATE TABLE runs (id TEXT PRIMARY KEY, pipeline_id TEXT, start_timestamp TEXT, "
        "applied_overlays TEXT)"
    )
    connection.executemany(
        "INSERT INTO pipelines VALUES (?, ?)",
        [
            ("uuid-overlay", "reference:pipelines/example-project-overlay.yaml"),
            ("uuid-other", "reference:pipelines/example-pipeline.yaml"),
        ],
    )
    connection.executemany(
        "INSERT INTO runs VALUES (?, ?, ?, ?)",
        [
            ("run-old", "uuid-overlay", "2026-11-14T00:00:00", None),
            ("run-new", "uuid-overlay", "2026-11-14T01:00:00", json.dumps([OVERLAY_ENTRY])),
            ("run-other", "uuid-other", "2026-11-14T02:00:00", None),
        ],
    )
    connection.commit()
    return connection


def test_the_latest_run_of_a_pipeline_is_found_by_its_name(tmp_path):
    connection = _state_db(tmp_path / "state.db")

    run = show_run_overlays.find_run(connection, None, "example-project-overlay")

    assert run["id"] == "run-new"


def test_a_pipeline_with_no_run_finds_nothing(tmp_path):
    connection = _state_db(tmp_path / "state.db")

    assert show_run_overlays.find_run(connection, None, "no-such-pipeline") is None


def test_the_listing_names_the_overlay_file_hash_and_changed_nodes(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    run = show_run_overlays.find_run(connection, None, "example-project-overlay")

    lines = show_run_overlays.describe_overlays(run)

    assert lines[0] == "run run-new: 1 project overlay(s) applied"
    assert OVERLAY_ENTRY["file"] in lines[1]
    assert f"sha256={'ab' * 32}" in lines[1]
    assert lines[1].endswith("changed nodes: step, override")


def test_the_listing_names_each_changed_field_with_its_entry_base_and_effective_value(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    entry = {
        **OVERLAY_ENTRY,
        "field_changes": [
            {
                "node_id": "override",
                "field": "tools",
                "entry": "nodes.override.tools",
                "scope": "node",
                "base": None,
                "effective": ["Read"],
            },
            {
                "node_id": "step",
                "field": "tools",
                "entry": "tools",
                "scope": "pipeline",
                "base": ["Bash"],
                "effective": ["Read", "Grep"],
            },
        ],
    }
    connection.execute(
        "UPDATE runs SET applied_overlays = ? WHERE id = 'run-new'", (json.dumps([entry]),)
    )
    run = show_run_overlays.find_run(connection, None, "example-project-overlay")

    lines = show_run_overlays.describe_overlays(run)

    assert lines[2:] == [
        "    override.tools: none -> [Read]  (set by nodes.override.tools)",
        "    step.tools: [Bash] -> [Read, Grep]  (set by tools)",
    ]


def test_the_lookup_never_selects_another_packs_pipeline_with_the_same_file_name(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    connection.execute(
        "INSERT INTO pipelines VALUES (?, ?)",
        ("uuid-foreign", "other-pack:pipelines/example-project-overlay.yaml"),
    )
    connection.execute(
        "INSERT INTO runs VALUES (?, ?, ?, ?)",
        ("run-foreign", "uuid-foreign", "2026-11-14T09:00:00", None),
    )

    named_pack = show_run_overlays.find_run(connection, None, "example-project-overlay")
    foreign_pack = show_run_overlays.find_run(
        connection, None, "example-project-overlay", pack="other-pack"
    )

    assert named_pack["id"] == "run-new"
    assert foreign_pack["id"] == "run-foreign"


def test_an_underscore_in_a_pipeline_name_is_literal(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    connection.execute(
        "INSERT INTO pipelines VALUES (?, ?)", ("uuid-underscore", "reference:pipelines/a_b.yaml")
    )
    connection.execute(
        "INSERT INTO pipelines VALUES (?, ?)", ("uuid-lookalike", "reference:pipelines/axb.yaml")
    )
    connection.executemany(
        "INSERT INTO runs VALUES (?, ?, ?, ?)",
        [
            ("run-underscore", "uuid-underscore", "2026-11-14T03:00:00", None),
            ("run-lookalike", "uuid-lookalike", "2026-11-14T04:00:00", None),
        ],
    )

    run = show_run_overlays.find_run(connection, None, "a_b")

    assert run["id"] == "run-underscore"
