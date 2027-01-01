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
"""Structure tests for the tag-driven release workflow (REQ-PLATFORM-056 AC-003).

GitHub Actions is disabled on this repository (billing), so the workflow cannot run here.
These tests pin its structure instead; the steps it invokes are exercised locally by
test_release_platform.py and `scripts/release-platform.py --tag ... --dry-run`.
"""

import fnmatch
import re
from pathlib import Path
from typing import Any

import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_WORKFLOWS = _REPO_ROOT / ".github" / "workflows"


def _load(name: str) -> dict[str, Any]:
    with (_WORKFLOWS / name).open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def _triggers(workflow: dict[str, Any]) -> dict[str, Any]:
    # PyYAML parses the bare `on:` key as the boolean True, not the string "on".
    return workflow.get("on", workflow.get(True))


def _step_commands(job: dict[str, Any]) -> str:
    return "\n".join(str(step.get("run", "")) for step in job.get("steps", []))


def test_release_workflow_triggers_on_a_version_tag() -> None:
    tags = _triggers(_load("release.yml"))["push"]["tags"]
    assert tags == ["v*.*.*"]


def test_no_workflow_triggers_on_the_retired_client_tag() -> None:
    for workflow_file in _WORKFLOWS.glob("*.yml"):
        triggers = _triggers(_load(workflow_file.name)) or {}
        tags = (triggers.get("push") or {}).get("tags", []) if isinstance(triggers, dict) else []
        assert not any(tag.startswith("ui-v") for tag in tags), workflow_file.name


def test_the_platform_release_builds_no_client() -> None:
    assert not (_WORKFLOWS / "ui-release.yml").exists()
    workflow = _load("release.yml")
    assert set(workflow["jobs"]) == {"verify", "publish"}
    text = (_WORKFLOWS / "release.yml").read_text(encoding="utf-8")
    assert "--ui-assets-dir" not in text
    assert "download-artifact" not in text


def test_verify_runs_before_anything_is_built_or_published() -> None:
    jobs = _load("release.yml")["jobs"]
    assert "needs" not in jobs["verify"]
    assert jobs["publish"]["needs"] == "verify"


def test_verify_job_runs_the_drift_check_and_the_tag_gate() -> None:
    commands = _step_commands(_load("release.yml")["jobs"]["verify"])
    assert "scripts/release.py --check" in commands
    assert 'scripts/release-platform.py --tag "$GITHUB_REF_NAME" --verify-only' in commands


def test_a_release_waits_for_ci_on_its_own_commit_before_the_approval_is_asked() -> None:
    verify = _load("release.yml")["jobs"]["verify"]
    (gate,) = [step for step in verify["steps"] if "workflows/ci.yml/runs" in step.get("run", "")]
    assert gate["if"] == "${{ !contains(github.ref_name, 'rc') }}"
    assert "head_sha=$GITHUB_SHA&event=push" in gate["run"]
    assert verify["permissions"] == {"contents": "read", "actions": "read"}


def test_publish_goes_through_the_release_operation() -> None:
    publish = _load("release.yml")["jobs"]["publish"]
    commands = _step_commands(publish)
    assert "scripts/release-platform.py" in commands
    assert '--tag "$GITHUB_REF_NAME"' in " ".join(commands.split())


def test_release_candidate_tags_trigger_the_same_workflow() -> None:
    # `v*.*.*` also matches `v0.1.0rc1`, the tag that publishes a release candidate to TestPyPI.
    (pattern,) = _triggers(_load("release.yml"))["push"]["tags"]
    assert fnmatch.fnmatchcase("v0.1.0rc1", pattern)
    assert fnmatch.fnmatchcase("v0.1.0", pattern)


def test_publish_job_is_gated_by_the_release_environment() -> None:
    """The environment's required reviewer is the release operation's single approval point, and the
    job exports the same name so release-platform.py can tell it is running behind that gate."""
    publish = _load("release.yml")["jobs"]["publish"]
    assert publish["environment"] == "release"
    assert publish["env"]["ARTALIZED_APPROVAL_ENVIRONMENT"] == publish["environment"]
    for name, job in _load("release.yml")["jobs"].items():
        if name != "publish":
            assert "environment" not in job


def test_publishing_uses_trusted_publishing_with_no_stored_token() -> None:
    workflow = _load("release.yml")
    assert workflow["jobs"]["publish"]["permissions"]["id-token"] == "write"
    text = (_WORKFLOWS / "release.yml").read_text(encoding="utf-8")
    uncommented = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    assert "secrets.GITHUB_TOKEN" in uncommented
    for token_marker in ("PYPI_TOKEN", "PYPI_API_TOKEN", "UV_PUBLISH_TOKEN", "UV_PUBLISH_PASSWORD", "TWINE_PASSWORD"):
        assert token_marker not in uncommented
    allowed = {"GITHUB_TOKEN"}
    assert set(re.findall(r"secrets\.(\w+)", uncommented)) == allowed


def test_the_publish_job_checks_out_the_full_history_for_the_overlap_check() -> None:
    steps = _load("release.yml")["jobs"]["publish"]["steps"]
    checkouts = [step for step in steps if step.get("uses", "").startswith("actions/checkout")]
    assert [step.get("with") for step in checkouts] == [{"fetch-depth": 0}]


def test_only_the_publish_job_can_write_and_nothing_pushes_to_a_branch() -> None:
    workflow = _load("release.yml")
    assert workflow["permissions"] == {"contents": "read"}
    writers = [name for name, job in workflow["jobs"].items() if job.get("permissions", {}).get("contents") == "write"]
    assert writers == ["publish"]
    token_minters = [name for name, job in workflow["jobs"].items() if "id-token" in job.get("permissions", {})]
    assert token_minters == ["publish"]
    text = (_WORKFLOWS / "release.yml").read_text(encoding="utf-8")
    assert "git push" not in text
    assert "git commit" not in text


# --- REQ-CI-010: the client builds receive the Google OAuth client secret --------------------
