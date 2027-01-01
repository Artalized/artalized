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

"""REQ-PIPELINE-124: demo/scripts/show_context_sources.py reads a run's recorded context sources."""

import importlib.util
import json
import sqlite3
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "show_context_sources.py"
_spec = importlib.util.spec_from_file_location("show_context_sources", SCRIPT)
show_context_sources = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(show_context_sources)

RECORDED = {
    "example-context-presets": {
        "step": {"context_sources": {"value": ["project_memory"], "level": "pipeline"}},
        "bare": {"context_sources": {"value": [], "level": "node"}},
    }
}


def _state_db(path: Path, with_sources_column: bool = True) -> sqlite3.Connection:
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    connection.execute("CREATE TABLE pipelines (id TEXT PRIMARY KEY, pipeline_config TEXT)")
    connection.execute(
        "CREATE TABLE runs (id TEXT PRIMARY KEY, pipeline_id TEXT, start_timestamp TEXT, "
        "agent_context_sources TEXT)"
    )
    column = ", prefix_instruction_sources TEXT" if with_sources_column else ""
    connection.execute(
        "CREATE TABLE node_run_offered_context (run_id TEXT, node_id TEXT, "
        f"attempt_number INTEGER{column})"
    )
    connection.execute(
        "INSERT INTO pipelines VALUES (?, ?)",
        ("uuid-presets", "reference:pipelines/example-context-presets.yaml"),
    )
    connection.executemany(
        "INSERT INTO runs VALUES (?, ?, ?, ?)",
        [
            ("run-old", "uuid-presets", "2026-11-14T00:00:00", None),
            ("run-new", "uuid-presets", "2026-11-14T01:00:00", json.dumps(RECORDED)),
        ],
    )
    connection.commit()
    return connection


def test_the_latest_run_of_a_pipeline_is_found_by_its_name(tmp_path):
    connection = _state_db(tmp_path / "state.db")

    run = show_context_sources.find_run(connection, None, "example-context-presets")

    assert run["id"] == "run-new"


def test_each_node_lists_its_sources_and_level_including_an_empty_list(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    run = show_context_sources.find_run(connection, None, "example-context-presets")

    lines = show_context_sources.describe_sources(run, {})

    assert (
        "  example-context-presets.step  context_sources: project_memory  (level: pipeline)"
        in lines
    )
    assert "  example-context-presets.bare  context_sources: (none)  (level: node)" in lines


def test_declared_optional_instruction_files_are_listed(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    recorded = {
        "p": {"step": {"optional_instruction_files": {"value": ["a.md"], "level": "pipeline"}}}
    }
    connection.execute(
        "UPDATE runs SET agent_context_sources = ? WHERE id = 'run-new'", (json.dumps(recorded),)
    )
    run = show_context_sources.find_run(connection, None, "example-context-presets")

    lines = show_context_sources.describe_sources(run, {})

    assert "  p.step  optional_instruction_files: a.md  (level: pipeline)" in lines


def test_a_run_with_nothing_recorded_says_so(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    run = connection.execute("SELECT * FROM runs WHERE id = 'run-old'").fetchone()

    assert show_context_sources.describe_sources(run, {}) == [
        "run run-old: no agent context sources recorded"
    ]


def test_per_source_tokens_follow_the_node_they_belong_to(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    connection.execute(
        "INSERT INTO node_run_offered_context VALUES (?, ?, ?, ?)",
        ("run-new", "step", 1, json.dumps([{"source": "preset:project_memory", "tokens": 310}])),
    )
    run = show_context_sources.find_run(connection, None, "example-context-presets")

    attributed = show_context_sources.latest_attempt_sources(connection, "run-new")
    lines = show_context_sources.describe_sources(run, attributed)

    assert "    preset:project_memory: 310 prefix tokens" in lines


def test_the_latest_attempt_wins_when_a_node_ran_twice(tmp_path):
    connection = _state_db(tmp_path / "state.db")
    connection.executemany(
        "INSERT INTO node_run_offered_context VALUES (?, ?, ?, ?)",
        [
            ("run-new", "step", 1, json.dumps([{"source": "preset:project_memory", "tokens": 1}])),
            ("run-new", "step", 2, json.dumps([{"source": "preset:project_memory", "tokens": 2}])),
        ],
    )

    attributed = show_context_sources.latest_attempt_sources(connection, "run-new")

    assert attributed["step"][0]["tokens"] == 2


def test_a_database_without_the_attribution_column_is_tolerated(tmp_path):
    connection = _state_db(tmp_path / "state.db", with_sources_column=False)

    assert show_context_sources.latest_attempt_sources(connection, "run-new") == {}
