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

"""Structure tests for the coverage wiring in .github/workflows/ci.yml (REQ-CI-003)."""

from pathlib import Path
from typing import Any

import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_WORKFLOW_PATH = _REPO_ROOT / ".github" / "workflows" / "ci.yml"

def _load_workflow() -> dict[str, Any]:
    with _WORKFLOW_PATH.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)

def test_coverage_gate_job_needs_python_tests() -> None:
    job = _load_workflow()["jobs"]["coverage-gate"]
    needs = job["needs"]
    needs_list = [needs] if isinstance(needs, str) else needs

    assert "python-tests" in needs_list

def test_coverage_gate_job_reports_to_step_summary() -> None:
    job = _load_workflow()["jobs"]["coverage-gate"]
    run_commands = [step.get("run", "") for step in job["steps"]]

    assert any("scripts/coverage_gate.py report" in command and "GITHUB_STEP_SUMMARY" in command for command in run_commands)

def test_matrix_runs_product_components_through_coverage_gate() -> None:
    job = _load_workflow()["jobs"]["python-tests"]
    run_step = next(step for step in job["steps"] if "coverage_gate.py run" in step.get("run", ""))

    assert "matrix.component" in run_step["run"]
    for component in ("pipeline", "server", "cli", "mock"):
        assert component in run_step["if"]

def test_test_only_targets_use_plain_pytest_and_upload_nothing() -> None:
    job = _load_workflow()["jobs"]["python-tests"]
    plain_step = next(step for step in job["steps"] if step.get("run") == "uv run pytest")
    upload_step = next(step for step in job["steps"] if "upload-artifact" in step.get("uses", ""))

    assert plain_step["if"].startswith("${{ !contains(")
    assert "tests/scripts" not in upload_step["if"]
    assert upload_step["with"]["include-hidden-files"] is True
    assert upload_step["with"]["name"] == "coverage-data-${{ matrix.component }}"

def test_coverage_gate_downloads_merged_artifacts() -> None:
    job = _load_workflow()["jobs"]["coverage-gate"]
    download_step = next(step for step in job["steps"] if "download-artifact" in step.get("uses", ""))

    assert download_step["with"]["pattern"] == "coverage-data-*"
    assert download_step["with"]["merge-multiple"] is True
