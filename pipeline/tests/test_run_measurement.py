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

"""Tests for the shared run_measurement module (also re-run by the token benchmark)."""

from __future__ import annotations

import json
import sqlite3
import stat
import sys
from pathlib import Path

import pytest

_SCRIPTS = Path(__file__).resolve().parents[2] / "packs/artalized/nodes/pipeline-improver/scripts"
sys.path.insert(0, str(_SCRIPTS))

import run_measurement as rm  # noqa: E402

_SCHEMA = """
CREATE TABLE runs (id TEXT, pipeline_id TEXT, status TEXT);
CREATE TABLE node_runs (id TEXT, run_id TEXT, node_id TEXT, short_id TEXT, status TEXT,
  start_timestamp TEXT, end_timestamp TEXT,
  usage_input_tokens INTEGER, usage_output_tokens INTEGER, usage_thinking_tokens INTEGER,
  served_model TEXT);
"""
_LEDGER = """
CREATE TABLE node_run_usage (node_run_id TEXT, run_id TEXT, usage_reported INTEGER,
  usage_input_tokens INTEGER, usage_output_tokens INTEGER, usage_cache_creation_tokens INTEGER,
  usage_cache_read_tokens INTEGER, usage_thinking_tokens INTEGER,
  reported_cost REAL, served_model TEXT, created_at TEXT);
"""


def _build_db(path: Path, with_ledger: bool = True) -> Path:
    conn = sqlite3.connect(path)
    conn.executescript(_SCHEMA + (_LEDGER if with_ledger else ""))
    conn.execute("INSERT INTO runs VALUES ('r1', 'pipe', 'completed')")
    nodes = [
        (
            "nr1",
            "a",
            "a",
            "completed",
            "2026-01-01T00:00:00",
            "2026-01-01T00:00:10",
            5,
            6,
            1,
            "m-fb",
        ),
        (
            "nr2",
            "fan.branches.0.nodes.b",
            "b",
            "completed",
            "2026-01-01T00:00:10",
            "2026-01-01T00:00:15",
            None,
            None,
            None,
            None,
        ),
        (
            "nr3",
            "fan.branches.1.nodes.b",
            "b",
            "completed",
            "2026-01-01T00:00:10",
            None,
            None,
            None,
            None,
            None,
        ),
        (
            "nr4",
            "script",
            None,
            "completed",
            "2026-01-01T00:00:20",
            "2026-01-01T00:00:30",
            None,
            None,
            None,
            None,
        ),
    ]
    for row in nodes:
        conn.execute("INSERT INTO node_runs VALUES (?, 'r1', ?, ?, ?, ?, ?, ?, ?, ?, ?)", row)
    if with_ledger:
        rows = [  # nr1 retried: two invocations, latest served model wins
            ("nr1", "r1", 1, 10, 20, 0, 0, 3, 0.5, "model-a", "2026-01-01T00:00:01"),
            ("nr1", "r1", 1, 1, 2, 0, 0, None, 0.25, "model-b", "2026-01-01T00:00:02"),
            ("nr2", "r1", 1, 7, 8, 0, 0, 0, 0.1, "model-c", "2026-01-01T00:00:11"),
            ("nr3", "r1", 0, None, None, None, None, None, None, None, "2026-01-01T00:00:12"),
        ]
        conn.executemany("INSERT INTO node_run_usage VALUES (?,?,?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()
    return path


def test_ledger_usage_served_model_and_wall_clock(tmp_path):
    record = rm.read_run(_build_db(tmp_path / "s.db"), pipeline_id="pipe")
    by_key = {node.key: node for node in record.nodes}
    assert set(by_key) == {"a", "b[0]", "b[1]", "script"}
    assert by_key["a"].usage["usage_input_tokens"] == 11
    assert by_key["a"].served_model == "model-b"
    assert by_key["a"].reported_cost == pytest.approx(0.75)
    assert by_key["a"].wall_clock_seconds == 10.0
    assert by_key["b[0]"].wall_clock_seconds == 5.0
    assert by_key["b[1]"].wall_clock_seconds is None
    assert by_key["b[1]"].usage["usage_input_tokens"] is None
    assert record.wall_clock_seconds == 30.0
    assert rm.total_tokens(record) == 11 + 22 + 3 + 15
    assert rm.total_tokens(record, include_thinking=False) == 11 + 22 + 15
    assert rm.total_cost(record) == pytest.approx(0.85)


def test_total_cost_sums_agent_like_nodes(tmp_path):
    record = rm.read_run(_build_db(tmp_path / "s.db"), run_id="r1")
    assert rm.total_cost(record) == pytest.approx(0.85)


def test_ledger_absent_falls_back_to_node_runs_columns(tmp_path):
    record = rm.read_run(_build_db(tmp_path / "s.db", with_ledger=False), run_id="r1")
    first = record.nodes[0]
    assert first.usage["usage_input_tokens"] == 5
    assert first.served_model == "m-fb"
    assert rm.total_tokens(record) == 12


def test_unknown_pipeline_yields_empty_record(tmp_path):
    record = rm.read_run(_build_db(tmp_path / "s.db"), pipeline_id="nope")
    assert record.run_id is None and record.nodes == []


def test_engine_command_omits_empty_binding_profile():
    command = rm.engine_run_command("eng", "p.yaml", "/w", "/d.db", "", {"k": "v"})
    assert "--binding-profile" not in command
    assert command[-2:] == ["--input", "k=v"]
    with_profile = rm.engine_run_command(
        "eng", "p.yaml", "/w", "/d.db", "mock", run_id="r", exec_cwd="."
    )
    assert with_profile[with_profile.index("--binding-profile") + 1] == "mock"
    assert "--run-id" in with_profile and "--exec-cwd" in with_profile


def test_create_run_returns_id_and_raises_on_failure(tmp_path):
    ok = [sys.executable, "-c", "print('run-42')", "--"]
    assert rm.create_run(ok, tmp_path / "d.db", "p.yaml", None, tmp_path) == "run-42"
    bad = [sys.executable, "-c", "import sys; sys.exit(3)", "--"]
    with pytest.raises(rm.RunCreationError):
        rm.create_run(bad, tmp_path / "d.db", "p.yaml", None, tmp_path)


def test_create_run_command_targets_the_engine_create_test_run_command(tmp_path):
    assert rm.create_run_command("eng") == ["eng", "create-test-run"]
    recorder = tmp_path / "argv.json"
    code = (
        "import json, sys; "
        f"open({str(recorder)!r}, 'w').write(json.dumps(sys.argv[1:])); print('run-7')"
    )
    prefix = [sys.executable, "-c", code]
    assert rm.create_run(prefix, tmp_path / "d.db", "p.yaml", {"k": "v"}, tmp_path) == "run-7"
    argv = json.loads(recorder.read_text())
    assert argv == [
        "p.yaml",
        "--workspace",
        str(tmp_path),
        "--db",
        str(tmp_path / "d.db"),
        "--input",
        "k=v",
    ]


def test_unsandboxed_env_and_median_and_timed():
    assert rm.unsandboxed_env({"A": "1"}) == {"A": "1", "ARTALIZED_SANDBOX": "disabled"}
    assert rm.median_or_none([3, None, 1, 2]) == 2
    assert rm.median_or_none([1, 3, None, 5, 7]) == 4.0
    assert rm.median_or_none([None]) is None
    result, seconds = rm.timed(lambda: 7)
    assert result == 7 and seconds >= 0


def _fake_executable(directory: Path, name: str, version: str) -> Path:
    path = directory / name
    path.write_text(f"#!/bin/sh\necho {version}\n")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return path


def test_provenance_collects_versions_hash_and_models(tmp_path):
    engine = _fake_executable(tmp_path, "engine", "engine 1.2.3")
    cli = _fake_executable(tmp_path, "aicli", "cli 9.9")
    pack_dir = tmp_path / "ws" / ".artalized" / "packs" / "demo"
    pack_dir.mkdir(parents=True)
    (pack_dir / "manifest.json").write_text(json.dumps({"name": "demo", "version": "0.4.0"}))
    target = tmp_path / "t.yaml"
    target.write_text("name: x\n")
    extra = tmp_path / "extra.txt"
    extra.write_text("e")
    provenance = rm.collect_provenance(
        workspace=tmp_path / "ws",
        pipeline_path=target,
        exercise_name="ex",
        served_models_per_node={"a": "model-a"},
        engine_executable=str(engine),
        ai_cli_executable=str(cli),
        framework_versions={"fw": "1"},
        extra_files=[extra],
    )
    assert provenance["engine_version"] == "engine 1.2.3"
    assert provenance["ai_cli_version"] == "cli 9.9"
    assert provenance["pack_versions"] == {"demo": "0.4.0"}
    assert provenance["framework_versions"] == {"fw": "1"}
    assert provenance["served_models"] == {"a": "model-a"}
    assert provenance["exercise_name"] == "ex"
    assert provenance["content_hash"].startswith("sha256:")
    assert provenance["files"][str(extra)] == rm.sha256_file(extra)


def test_provenance_failures_yield_none(tmp_path):
    target = tmp_path / "t.yaml"
    target.write_text("x")
    provenance = rm.collect_provenance(
        workspace=tmp_path,
        pipeline_path=target,
        exercise_name="ex",
        served_models_per_node={},
        engine_executable="/nonexistent/engine",
        ai_cli_executable="/nonexistent/cli",
    )
    assert provenance["engine_version"] is None and provenance["ai_cli_version"] is None
    assert provenance["pack_versions"] == {}
