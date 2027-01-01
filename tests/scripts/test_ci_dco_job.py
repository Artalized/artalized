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

"""Structure tests for the `dco-signoff` job in .github/workflows/ci.yml (REQ-CI-006)."""

from pathlib import Path
from typing import Any

import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_WORKFLOW_PATH = _REPO_ROOT / ".github" / "workflows" / "ci.yml"


def _dco_job() -> dict[str, Any]:
    with _WORKFLOW_PATH.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)["jobs"]["dco-signoff"]


def test_dco_job_is_standalone() -> None:
    job = _dco_job()

    assert "needs" not in job
    assert "strategy" not in job


def test_dco_job_runs_only_on_pull_requests() -> None:
    assert _dco_job()["if"] == "github.event_name == 'pull_request'"


def test_dco_job_fetches_full_history_and_runs_the_script_over_the_pull_request_range() -> None:
    steps = _dco_job()["steps"]

    checkout = next(step for step in steps if step.get("uses", "").startswith("actions/checkout"))
    command = next(step["run"] for step in steps if "check-dco.py" in step.get("run", ""))
    assert checkout["with"]["fetch-depth"] == 0
    assert "github.event.pull_request.base.sha" in command
    assert "github.event.pull_request.head.sha" in command
