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

"""Structure tests for the `repository-hygiene` job in .github/workflows/ci.yml (TC-009)."""

from pathlib import Path
from typing import Any

import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_WORKFLOW_PATH = _REPO_ROOT / ".github" / "workflows" / "ci.yml"


def _load_workflow() -> dict[str, Any]:
    with _WORKFLOW_PATH.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def _triggers(workflow: dict[str, Any]) -> dict[str, Any]:
    # PyYAML parses the bare `on:` key as the boolean True, not the string "on".
    return workflow.get("on", workflow.get(True))


def test_repository_hygiene_job_exists_standalone() -> None:
    workflow = _load_workflow()
    jobs = workflow["jobs"]

    assert "repository-hygiene" in jobs
    job = jobs["repository-hygiene"]
    assert "needs" not in job
    assert "strategy" not in job
    assert "matrix" not in job


def test_no_other_job_depends_on_repository_hygiene() -> None:
    workflow = _load_workflow()
    jobs = workflow["jobs"]

    for job_name, job in jobs.items():
        if job_name == "repository-hygiene":
            continue
        needs = job.get("needs")
        if needs is None:
            continue
        needs_list = [needs] if isinstance(needs, str) else needs
        assert "repository-hygiene" not in needs_list


def test_repository_hygiene_is_distinct_from_python_tests_matrix() -> None:
    workflow = _load_workflow()
    jobs = workflow["jobs"]

    assert "python-tests" in jobs
    assert jobs["repository-hygiene"] is not jobs["python-tests"]
    assert "strategy" in jobs["python-tests"]


def test_repository_hygiene_if_admits_pull_request() -> None:
    workflow = _load_workflow()
    job = workflow["jobs"]["repository-hygiene"]

    assert "github.event_name == 'pull_request'" in job["if"]


def test_workflow_triggers_on_pull_request_to_master() -> None:
    workflow = _load_workflow()
    triggers = _triggers(workflow)

    assert "pull_request" in triggers
    assert "master" in triggers["pull_request"]["branches"]


def test_repository_hygiene_steps_run_the_conflict_marker_scan() -> None:
    workflow = _load_workflow()
    job = workflow["jobs"]["repository-hygiene"]

    run_commands = [step["run"] for step in job["steps"] if "run" in step]
    assert "python3 scripts/check-conflict-markers.py" in run_commands


def test_referenced_hygiene_scripts_exist() -> None:
    assert (_REPO_ROOT / "scripts" / "check-conflict-markers.py").is_file()
