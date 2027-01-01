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

"""Unit and seam tests for scripts/coverage_gate.py."""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "scripts" / "coverage_gate.py"

_spec = importlib.util.spec_from_file_location("coverage_gate", _SCRIPT)
coverage_gate = importlib.util.module_from_spec(_spec)
sys.modules["coverage_gate"] = coverage_gate
_spec.loader.exec_module(coverage_gate)

COMPONENTS = ["pipeline", "server", "cli", "mock"]


def _file(statements, covered):
    return {"summary": {"num_statements": statements, "covered_lines": covered}}


def _coverage_json():
    return {
        "files": {
            "pipeline/artalized_pipeline/a.py": _file(10, 8),
            "pipeline/artalized_pipeline/b.py": _file(10, 10),
            "server/artalized_server/c.py": _file(20, 10),
            "cli/artalized_cli/d.py": _file(0, 0),
            "other/e.py": _file(5, 0),
        },
        "totals": {"num_statements": 45, "covered_lines": 28},
    }


def _write_threshold(path, fail_under):
    path.write_text(json.dumps({"fail_under": fail_under, "components": COMPONENTS}), encoding="utf-8")
    return path


def test_load_threshold_reads_floor(tmp_path):
    threshold = coverage_gate.load_threshold(_write_threshold(tmp_path / "t.json", 55.5))
    assert threshold["fail_under"] == 55.5


@pytest.mark.parametrize("body", ["not json", "[]", '{"fail_under": "x"}', '{"fail_under": true}', '{"fail_under": 101}', '{}'])
def test_load_threshold_rejects_malformed(tmp_path, body):
    path = tmp_path / "t.json"
    path.write_text(body, encoding="utf-8")
    with pytest.raises(coverage_gate.GateConfigError):
        coverage_gate.load_threshold(path)


def test_load_threshold_rejects_missing_file(tmp_path):
    with pytest.raises(coverage_gate.GateConfigError):
        coverage_gate.load_threshold(tmp_path / "absent.json")


def test_aggregate_groups_by_component_and_uses_reported_totals():
    aggregated = coverage_gate.aggregate(_coverage_json(), COMPONENTS)
    assert aggregated["components"]["pipeline"] == {"statements": 20, "covered": 18}
    assert aggregated["components"]["server"] == {"statements": 20, "covered": 10}
    assert aggregated["components"]["mock"] == {"statements": 0, "covered": 0}
    assert (aggregated["statements"], aggregated["covered"]) == (45, 28)


def test_evaluate_boundary_is_inclusive_and_rounded():
    aggregated = {"statements": 3, "covered": 2, "components": {}}
    assert coverage_gate.evaluate(aggregated, 66.67) == (66.67, True)
    assert coverage_gate.evaluate(aggregated, 66.68) == (66.67, False)


def test_evaluate_empty_total_counts_as_full():
    assert coverage_gate.evaluate({"statements": 0, "covered": 0, "components": {}}, 100) == (100.0, True)


def test_render_markdown_has_breakdown_total_and_verdict():
    aggregated = coverage_gate.aggregate(_coverage_json(), COMPONENTS)
    passing = coverage_gate.render_markdown(aggregated, 60)
    assert "| pipeline | 20 | 18 | 90.00% |" in passing
    assert "| mock | 0 | 0 | 100.00% |" in passing
    assert "| **Total** | **45** | **28** | **62.22%** |" in passing
    assert passing.rstrip().endswith("-- PASS")
    assert coverage_gate.render_markdown(aggregated, 70).rstrip().endswith("-- FAIL")


def test_report_fails_closed_on_missing_threshold(tmp_path, capsys):
    exit_code = coverage_gate.report(tmp_path, None, tmp_path / "absent.json")
    assert exit_code == coverage_gate.EXIT_CONFIG_ERROR
    assert "coverage gate error" in capsys.readouterr().err


def test_report_fails_closed_on_missing_data(tmp_path):
    threshold = _write_threshold(tmp_path / "t.json", 0)
    assert coverage_gate.report(tmp_path / "empty", None, threshold) == coverage_gate.EXIT_CONFIG_ERROR


def test_exit_code_flips_across_threshold_with_real_coverage_data(tmp_path):
    """Seam: real `coverage run` data flows through combine/json and the gate."""
    (tmp_path / "mock").mkdir()
    (tmp_path / "mock" / "sample.py").write_text("x = 1\nif x:\n    y = 2\nelse:\n    y = 3\n", encoding="utf-8")
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    subprocess.run(
        [sys.executable, "-m", "coverage", "run", f"--data-file={data_dir / '.coverage.mock'}", "mock/sample.py"],
        cwd=tmp_path, check=True,
    )
    # Real coverage data is keyed by absolute path; run the combine/json steps from tmp_path.
    original_root = coverage_gate.REPO_ROOT
    coverage_gate.REPO_ROOT = tmp_path
    try:
        below = coverage_gate.report(data_dir, None, _write_threshold(tmp_path / "low.json", 1))
        above = coverage_gate.report(data_dir, None, _write_threshold(tmp_path / "high.json", 100))
    finally:
        coverage_gate.REPO_ROOT = original_root
    assert (below, above) == (coverage_gate.EXIT_PASS, coverage_gate.EXIT_BELOW_THRESHOLD)


def test_cli_report_accepts_options_after_subcommand(tmp_path):
    result = subprocess.run(
        [sys.executable, str(_SCRIPT), "report", "--data-dir", str(tmp_path), "--threshold-file", str(tmp_path / "x.json")],
        capture_output=True, text=True,
    )
    assert result.returncode == coverage_gate.EXIT_CONFIG_ERROR
