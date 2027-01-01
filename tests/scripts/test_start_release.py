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
"""Tests for scripts/start-release.py and the workflow that runs it."""

import importlib.util
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_WORKFLOW = _REPO_ROOT / ".github" / "workflows" / "start-release.yml"


def _load():
    spec = importlib.util.spec_from_file_location("start_release", _REPO_ROOT / "scripts" / "start-release.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


start_release = _load()
release = start_release.release


def _git(repository: Path, *arguments: str) -> str:
    identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"]
    return subprocess.run(
        ["git", *identity, *arguments], cwd=repository, capture_output=True, text=True, check=True
    ).stdout.strip()


def _merge(repository: Path, *messages: str) -> None:
    for message in messages:
        _git(repository, "commit", "--allow-empty", "--message", message)
    _git(repository, "push", "origin", "HEAD:refs/heads/master")


def _write_unreleased(repository: Path, body: str) -> None:
    changelog = repository / "CHANGELOG.md"
    changelog.write_text(f"## Unreleased\n\n{body}\n\n{changelog.read_text()}", encoding="utf-8")
    _git(repository, "add", "--all")


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    """A released 0.1.0 with a bare remote whose master is the released commit."""
    checkout = tmp_path / "checkout"
    for component in release._COMPONENTS:
        (checkout / component).mkdir(parents=True)
        (checkout / component / "pyproject.toml").write_text('[project]\nversion = "0.1.0"\n')
    (checkout / "packs" / "alpha").mkdir(parents=True)
    (checkout / "packs" / "alpha" / "manifest.json").write_text(
        '{\n  "version": "0.1.0",\n  "supported_artalized_version": ">=0.1.0, <0.2.0"\n}\n'
    )
    (checkout / "VERSION").write_text("0.1.0\n")
    (checkout / "CHANGELOG.md").write_text("## 0.1.0 - 2027-01-01\n\n- first\n")
    _git(tmp_path, "init", "--quiet", "--bare", "remote.git")
    _git(checkout, "init", "--quiet", "--initial-branch", "master")
    _git(checkout, "remote", "add", "origin", str(tmp_path / "remote.git"))
    _git(checkout, "add", "--all")
    _git(checkout, "commit", "--message", "feat: publish")
    _git(checkout, "tag", "v0.1.0")
    _git(checkout, "push", "origin", "master", "v0.1.0")
    return checkout


@pytest.mark.parametrize(
    ("messages", "version"),
    [
        (["fix: a"], "0.1.1"),
        (["perf(engine): a"], "0.1.1"),
        (["feat: a (#3)", "fix: b"], "0.2.0"),
        (["fix: b", "feat(cli): a", "docs: c"], "0.2.0"),
    ],
)
def test_the_commits_choose_the_version(repository: Path, messages: list[str], version: str) -> None:
    _merge(repository, *messages)
    assert start_release.make_plan(repository, "release", "auto").version == version


@pytest.mark.parametrize(
    ("previous", "bump", "requested", "version"),
    [
        ("0.4.2", "major", "auto", "0.5.0"),
        ("0.4.2", "major", "major", "1.0.0"),
        ("1.4.2", "major", "auto", "2.0.0"),
        ("1.4.2", "minor", "auto", "1.5.0"),
    ],
)
def test_a_breaking_change_stays_below_1_0_until_it_is_asked_for(
    previous: str, bump: str, requested: str, version: str
) -> None:
    assert start_release.raise_version(previous, bump, requested) == version


@pytest.mark.parametrize("message", ["feat!: a", "fix(api)!: a", "fix: a\n\nBREAKING CHANGE: b"])
def test_a_breaking_change_needs_its_changelog_entry(repository: Path, message: str) -> None:
    _merge(repository, message)
    with pytest.raises(start_release.StartError, match="Breaking Changes"):
        start_release.make_plan(repository, "release", "auto")
    with pytest.raises(start_release.StartError, match="patch version may not"):
        start_release.make_plan(repository, "release", "patch")
    _write_unreleased(repository, "### Breaking Changes\n\n- a. Manual: b.")
    _merge(repository, "docs: describe it")
    assert start_release.make_plan(repository, "release", "auto").version == "0.2.0"


def test_commits_without_a_visible_change_do_not_make_a_release(repository: Path) -> None:
    _merge(repository, "docs: a", "ci: b")
    with pytest.raises(start_release.StartError, match="no feat, fix or perf"):
        start_release.make_plan(repository, "release", "auto")


def test_an_unreleased_changelog_section_alone_makes_a_patch(repository: Path) -> None:
    _write_unreleased(repository, "### Fixes\n\n- a repair.")
    _merge(repository, "ci: also repairs the engine")
    plan = start_release.make_plan(repository, "release", "auto")
    assert (plan.version, plan.notes) == ("0.1.1", "### Fixes\n\n- a repair.")


def test_nothing_merged_is_refused_even_with_a_chosen_bump(repository: Path) -> None:
    with pytest.raises(start_release.StartError, match="nothing was merged"):
        start_release.make_plan(repository, "release", "patch")


def test_a_preview_changes_nothing(repository: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _merge(repository, "feat: new thing")
    before = _git(repository, "show-ref")
    assert start_release.main([], repository) == 0
    assert _git(repository, "show-ref") == before
    assert _git(repository, "status", "--porcelain") == ""
    output = capsys.readouterr().out
    assert "## v0.2.0" in output
    assert "cannot be installed on 0.2.0" in output


def test_a_release_moves_master_and_pushes_the_tag(repository: Path) -> None:
    _merge(repository, "fix(engine): repair it (#7)", "feat: new thing")
    assert start_release.main(["--mode", "release", "--push"], repository) == 0
    head = _git(repository, "rev-parse", "HEAD")
    remote = _git(repository, "ls-remote", "origin")
    assert f"{head}\trefs/heads/master" in remote
    assert f"{head}\trefs/tags/v0.2.0" in remote
    assert _git(repository, "log", "-1", "--format=%an %s") == "github-actions[bot] chore(release): v0.2.0"
    assert release.check_all_in_sync(repository) == "0.2.0"
    changelog = (repository / "CHANGELOG.md").read_text()
    assert re.match(
        r"## 0\.2\.0 - [\d-]{10}\n\n### Features\n\n- New thing\.\n\n### Fixes\n\n- Repair it\.\n\n## 0\.1\.0 ",
        changelog,
    )


def test_a_test_release_pushes_only_its_tag_and_counts_up(repository: Path) -> None:
    _merge(repository, "fix: a")
    master = _git(repository, "rev-parse", "HEAD")
    for tag in ("v0.1.1rc1", "v0.1.1rc2"):
        assert start_release.main(["--mode", "test-release", "--push"], repository) == 0
        assert _git(repository, "tag", "--points-at", "HEAD") == tag
        assert f"{master}\trefs/heads/master" in _git(repository, "ls-remote", "origin")
        assert f"refs/tags/{tag}" in _git(repository, "ls-remote", "origin")
        _git(repository, "reset", "--hard", master)
    assert start_release.make_plan(repository, "release", "auto").tag == "v0.1.1"


def test_a_master_that_moved_on_gets_neither_the_commit_nor_the_tag(repository: Path, tmp_path: Path) -> None:
    _merge(repository, "fix: a")
    other = tmp_path / "other"
    _git(tmp_path, "clone", "--quiet", "--branch", "master", str(tmp_path / "remote.git"), str(other))
    _merge(other, "fix: merged meanwhile")
    assert start_release.main(["--mode", "release", "--push"], repository) == 1
    assert "v0.1.1" not in _git(repository, "ls-remote", "origin")


def test_without_push_nothing_leaves_the_machine(repository: Path) -> None:
    _merge(repository, "fix: a")
    before = _git(repository, "ls-remote", "origin")
    assert start_release.main(["--mode", "release"], repository) == 0
    assert _git(repository, "ls-remote", "origin") == before


def test_only_the_push_job_gets_the_key_and_only_on_master_of_the_public_repository() -> None:
    workflow = yaml.safe_load(_WORKFLOW.read_text(encoding="utf-8"))
    # PyYAML parses the bare `on:` key as the boolean True, not the string "on".
    assert list(workflow[True]) == ["workflow_dispatch"]
    assert workflow["permissions"] == {"contents": "read"}
    plan, push = workflow["jobs"]["plan"], workflow["jobs"]["push"]
    assert plan["if"] == "github.repository == 'Artalized/artalized' && github.ref == 'refs/heads/master'"
    assert "environment" not in plan
    assert push["needs"] == "plan"
    assert push["environment"] == "release-start"
    assert push["if"] == "inputs.mode != 'preview'"
    assert "secrets." not in str(plan)
    assert re.findall(r"secrets\.(\w+)", str(push)) == ["RELEASE_DEPLOY_KEY"]


def test_every_action_is_pinned_to_a_commit() -> None:
    uses = re.findall(r"uses: (\S+)", _WORKFLOW.read_text(encoding="utf-8"))
    assert uses
    assert all(re.search(r"@[0-9a-f]{40}$", action) for action in uses)
