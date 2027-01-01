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

"""Structure tests for when the jobs of .github/workflows/ci.yml run."""

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

_WORKFLOW_PATH = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "ci.yml"
_STANDARD_JOBS = ["python-tests", "coverage-gate", "python-lint", "repository-hygiene"]


def _workflow() -> dict[str, Any]:
    return yaml.safe_load(_WORKFLOW_PATH.read_text(encoding="utf-8"))


def test_the_workflow_runs_on_pushes_to_master_only() -> None:
    # PyYAML parses the bare `on:` key as the boolean True, not the string "on".
    assert _workflow()[True]["push"] == {"branches": ["master"]}


@pytest.mark.parametrize("job_name", _STANDARD_JOBS)
def test_the_standard_jobs_run_on_a_push_and_on_a_pull_request(job_name: str) -> None:
    condition = _workflow()["jobs"][job_name]["if"]

    assert "github.event_name == 'push'" in condition
    assert "github.event_name == 'pull_request'" in condition


def test_the_live_model_suite_runs_nightly_only_when_it_is_turned_on() -> None:
    condition = _workflow()["jobs"]["mcp-e2e-live-llm"]["if"]

    assert "github.event_name == 'schedule' && vars.RUN_NIGHTLY_LLM_E2E == 'true'" in condition
    assert "pull_request" not in condition
    assert "'push'" not in condition


def test_every_action_is_pinned_to_a_commit() -> None:
    steps = [step for job in _workflow()["jobs"].values() for step in job["steps"] if "uses" in step]

    assert steps
    assert [step["uses"] for step in steps if not re.search(r"@[0-9a-f]{40}$", step["uses"])] == []
