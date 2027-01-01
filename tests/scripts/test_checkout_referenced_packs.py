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

"""Tests for scripts/checkout-referenced-packs.py (REQ-PLATFORM-070 AC-005).

The script is the one checkout step CI and the dev setup both run. These tests drive it
against local git repositories (no network), and guard that CI and `dev-setup.sh` call it
rather than repeating the repository list.
"""

import base64
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "scripts" / "checkout-referenced-packs.py"
_CI_WORKFLOW = _REPO_ROOT / ".github" / "workflows" / "ci.yml"
_DEV_SETUP = _REPO_ROOT / "scripts" / "dev-setup.sh"

_spec = importlib.util.spec_from_file_location("checkout_referenced_packs", _SCRIPT)
checkout_referenced_packs = importlib.util.module_from_spec(_spec)
sys.modules["checkout_referenced_packs"] = checkout_referenced_packs
_spec.loader.exec_module(checkout_referenced_packs)

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="requires the git CLI")


def _git(directory: Path, *arguments: str) -> str:
    completed = subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-C",
            str(directory),
            *arguments,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _commit(repository: Path, filename: str) -> str:
    (repository / filename).write_text(filename)
    _git(repository, "add", "-A")
    _git(repository, "commit", "-q", "-m", filename)
    return _git(repository, "rev-parse", "HEAD")


@pytest.fixture
def source_repository(tmp_path: Path) -> tuple[Path, str, str]:
    """A repository with two commits; returns it, the first SHA and the second SHA."""
    repository = tmp_path / "source"
    repository.mkdir()
    _git(repository, "init", "-q")
    first = _commit(repository, "first.txt")
    second = _commit(repository, "second.txt")
    return repository, first, second


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    workspace_root = tmp_path / "ws"
    (workspace_root / ".artalized").mkdir(parents=True)
    return workspace_root


def _declare(workspace: Path, *entries: dict) -> None:
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps({"packs": ["git-ops", *entries]})
    )


def _entry(repository: Path, ref: str, checkout: str = "../checkout/ref-pack") -> dict:
    return {"name": "ref-pack", "git": str(repository), "ref": ref, "checkout": checkout}


def test_a_workspace_without_a_declaration_is_a_no_op(tmp_path: Path, capsys) -> None:
    exit_code = checkout_referenced_packs.main(["--workspace", str(tmp_path)])

    assert exit_code == 0
    assert "nothing to check out" in capsys.readouterr().out


def test_a_workspace_without_referenced_entries_is_a_no_op(workspace: Path, capsys) -> None:
    _declare(workspace)

    assert checkout_referenced_packs.main(["--workspace", str(workspace)]) == 0
    assert "nothing to check out" in capsys.readouterr().out


def test_an_absent_checkout_is_cloned_at_the_pinned_revision(
    workspace: Path, source_repository: tuple[Path, str, str], tmp_path: Path, capsys
) -> None:
    repository, first, _second = source_repository
    _declare(workspace, _entry(repository, first))

    exit_code = checkout_referenced_packs.main(["--workspace", str(workspace)])

    checkout = tmp_path / "checkout" / "ref-pack"
    assert exit_code == 0
    assert _git(checkout, "rev-parse", "HEAD") == first
    assert (checkout / "first.txt").exists()
    assert not (checkout / "second.txt").exists()
    assert "ref-pack: cloned at " + first in capsys.readouterr().out


def test_a_checkout_at_another_revision_is_moved_to_the_pin(
    workspace: Path, source_repository: tuple[Path, str, str], tmp_path: Path, capsys
) -> None:
    repository, first, _second = source_repository
    _declare(workspace, _entry(repository, first))
    checkout_referenced_packs.main(["--workspace", str(workspace)])
    # Published after the first clone, so reaching it takes a fetch, not just a checkout.
    published_later = _commit(repository, "published-later.txt")
    _declare(workspace, _entry(repository, published_later))

    exit_code = checkout_referenced_packs.main(["--workspace", str(workspace)])

    checkout = tmp_path / "checkout" / "ref-pack"
    assert exit_code == 0
    assert _git(checkout, "rev-parse", "HEAD") == published_later
    assert (checkout / "published-later.txt").exists()
    assert "ref-pack: moved at " + published_later in capsys.readouterr().out


def test_a_checkout_already_at_the_pin_is_left_untouched(
    workspace: Path, source_repository: tuple[Path, str, str], tmp_path: Path, capsys
) -> None:
    repository, first, _second = source_repository
    _declare(workspace, _entry(repository, first))
    checkout_referenced_packs.main(["--workspace", str(workspace)])
    edited = tmp_path / "checkout" / "ref-pack" / "first.txt"
    edited.write_text("uncommitted work")

    exit_code = checkout_referenced_packs.main(["--workspace", str(workspace)])

    assert exit_code == 0
    assert edited.read_text() == "uncommitted work"
    assert "ref-pack: unchanged at " + first in capsys.readouterr().out


def test_an_existing_directory_that_is_not_a_checkout_is_refused_untouched(
    workspace: Path, source_repository: tuple[Path, str, str], tmp_path: Path, capsys
) -> None:
    repository, first, _second = source_repository
    occupied = tmp_path / "checkout" / "ref-pack"
    occupied.mkdir(parents=True)
    (occupied / "mine.txt").write_text("keep")
    _declare(workspace, _entry(repository, first))

    exit_code = checkout_referenced_packs.main(["--workspace", str(workspace)])

    assert exit_code == 1
    assert (occupied / "mine.txt").read_text() == "keep"
    assert "not a git checkout" in capsys.readouterr().err


@pytest.mark.parametrize("shared_by", ["symlink", "other_project_declaration"])
def test_a_checkout_another_process_depends_on_is_refused_not_moved(
    shared_by: str,
    workspace: Path,
    source_repository: tuple[Path, str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys,
) -> None:
    repository, first, second = source_repository
    live_checkout = tmp_path / "live" / "ref-pack"
    _declare(workspace, _entry(repository, first, checkout=str(live_checkout)))
    checkout_referenced_packs.main(["--workspace", str(workspace)])
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    if shared_by == "symlink":
        (tmp_path / "sibling").symlink_to(live_checkout)
        checkout = "../sibling"
    else:
        server_project = home / ".artalized" / "projects" / "server-project"
        server_project.mkdir(parents=True)
        (server_project / "dependencies.json").write_text(
            json.dumps({"packs": [_entry(repository, first, checkout=str(live_checkout))]})
        )
        checkout = str(live_checkout)
    _declare(workspace, _entry(repository, second, checkout=checkout))

    exit_code = checkout_referenced_packs.main(["--workspace", str(workspace)])

    assert exit_code == 1
    assert _git(live_checkout, "rev-parse", "HEAD") == first
    assert "not moving 'ref-pack'" in capsys.readouterr().err


def test_keep_existing_never_moves_a_checkout_at_another_revision(
    workspace: Path, source_repository: tuple[Path, str, str], tmp_path: Path, capsys
) -> None:
    repository, first, second = source_repository
    _declare(workspace, _entry(repository, first))
    checkout_referenced_packs.main(["--workspace", str(workspace)])
    _declare(workspace, _entry(repository, second))

    exit_code = checkout_referenced_packs.main(["--workspace", str(workspace), "--keep-existing"])

    assert exit_code == 0
    assert _git(tmp_path / "checkout" / "ref-pack", "rev-parse", "HEAD") == first
    assert "ref-pack: kept at " + second in capsys.readouterr().out


def test_dev_setup_keeps_existing_checkouts() -> None:
    assert "--keep-existing" in _dev_setup_invocation()


@pytest.mark.parametrize("ref", ["main", "abc1234", ""])
def test_a_ref_that_is_not_a_full_commit_sha_is_refused(
    workspace: Path, source_repository: tuple[Path, str, str], ref: str, capsys
) -> None:
    repository, _first, _second = source_repository
    _declare(workspace, _entry(repository, ref))

    assert checkout_referenced_packs.main(["--workspace", str(workspace)]) == 1
    assert "checkout-referenced-packs:" in capsys.readouterr().err


def test_an_unreachable_repository_fails_naming_it(workspace: Path, tmp_path: Path, capsys) -> None:
    missing = tmp_path / "no-such-repository"
    _declare(workspace, _entry(missing, "c" * 40))

    assert checkout_referenced_packs.main(["--workspace", str(workspace)]) == 1
    assert str(missing) in capsys.readouterr().err


def test_warn_unreachable_skips_the_entry_and_continues_with_the_next(
    workspace: Path, source_repository: tuple[Path, str, str], tmp_path: Path, capsys
) -> None:
    repository, _first, second = source_repository
    unreachable = {
        "name": "private-pack",
        "git": str(tmp_path / "missing.git"),
        "ref": "c" * 40,
        "checkout": "../checkout/private-pack",
    }
    _declare(workspace, unreachable, _entry(repository, second))

    exit_code = checkout_referenced_packs.main(
        ["--workspace", str(workspace), "--warn-unreachable"]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert "warning: cannot check out referenced pack 'private-pack'" in captured.err
    assert "skipping it" in captured.err
    assert "ref-pack: cloned" in captured.out
    assert (tmp_path / "checkout" / "ref-pack" / "second.txt").is_file()


def test_warn_unreachable_still_fails_on_a_declaration_error(workspace: Path, capsys) -> None:
    _declare(workspace, {"name": "bad", "git": "x", "ref": "not-a-sha", "checkout": "../c"})

    exit_code = checkout_referenced_packs.main(
        ["--workspace", str(workspace), "--warn-unreachable"]
    )

    assert exit_code == 1
    assert "checkout-referenced-packs:" in capsys.readouterr().err


def test_a_token_reaches_git_only_through_the_environment_for_github_https() -> None:
    environment = checkout_referenced_packs.authentication_environment(
        "secret-token", "https://github.com/Artalized/acme-ops.git"
    )

    header = environment["GIT_CONFIG_VALUE_0"]
    assert environment["GIT_CONFIG_COUNT"] == "1"
    assert environment["GIT_CONFIG_KEY_0"] == "http.https://github.com/.extraheader"
    assert header.startswith("AUTHORIZATION: basic ")
    assert "secret-token" not in header
    decoded = base64.b64decode(header.removeprefix("AUTHORIZATION: basic ")).decode()
    assert decoded == "x-access-token:secret-token"


def test_no_token_is_sent_to_another_host_or_when_unset(monkeypatch) -> None:
    # The function extends the caller's environment, so a git configuration the
    # invoking shell already passes through GIT_CONFIG_* would read as a token here.
    for name in [name for name in os.environ if name.startswith("GIT_CONFIG_")]:
        monkeypatch.delenv(name)
    other_host = checkout_referenced_packs.authentication_environment(
        "secret-token", "https://example.com/pack.git"
    )
    unset = checkout_referenced_packs.authentication_environment(
        None, "https://github.com/Artalized/acme-ops.git"
    )

    assert "GIT_CONFIG_VALUE_0" not in other_host
    assert "GIT_CONFIG_VALUE_0" not in unset


def _ci_jobs() -> dict:
    return yaml.safe_load(_CI_WORKFLOW.read_text())["jobs"]


# A command that runs the engine or a suite against the workspace's packs. A job that
# runs one needs every referenced pack checked out first; lint and hygiene jobs do not.
_SUITE_COMMAND_MARKERS = (
    "pytest",
    "coverage_gate.py run",
)


def _suite_job_names() -> list[str]:
    return sorted(
        name
        for name, job in _ci_jobs().items()
        if any(
            marker in step.get("run", "")
            for step in job["steps"]
            for marker in _SUITE_COMMAND_MARKERS
        )
    )


def test_the_suite_jobs_are_the_ones_this_requirement_wired() -> None:
    assert _suite_job_names() == [
        "mcp-e2e-live-llm",
        "python-tests",
    ]


@pytest.mark.parametrize("job_name", _suite_job_names())
def test_every_job_that_runs_the_suites_checks_out_the_referenced_packs(job_name: str) -> None:
    steps = _ci_jobs()[job_name]["steps"]
    run_commands = [step.get("run", "") for step in steps]
    checkout_index = next(
        index
        for index, step in enumerate(steps)
        if step.get("uses", "").startswith("actions/checkout")
    )
    step_index = next(
        index
        for index, command in enumerate(run_commands)
        if "scripts/checkout-referenced-packs.py" in command
    )
    first_suite_index = next(
        index
        for index, command in enumerate(run_commands)
        if any(token in command for token in ("uv sync", "pytest", "deploy.sh", "coverage_gate"))
    )

    assert checkout_index < step_index < first_suite_index


@pytest.mark.parametrize("job_name", _suite_job_names())
def test_the_ci_checkout_step_authenticates_with_a_repository_secret(job_name: str) -> None:
    steps = _ci_jobs()[job_name]["steps"]
    step = next(s for s in steps if "checkout-referenced-packs.py" in s.get("run", ""))

    assert "secrets." in step["env"][checkout_referenced_packs.DEFAULT_TOKEN_ENV]


def _dev_setup_invocation() -> str:
    """Return the uncommented command line (with continuations) that runs the script."""
    text = _DEV_SETUP.read_text()
    match = re.search(
        r'^[^#\n]*scripts/checkout-referenced-packs\.py"(?:[^\n]*\\\n)*[^\n]*$', text, re.M
    )
    assert match is not None, "dev-setup.sh has no uncommented invocation of the checkout script"
    return match.group(0)


def test_dev_setup_runs_the_same_checkout_script() -> None:
    assert "${VENV_PYTHON}" in _dev_setup_invocation()


@pytest.mark.parametrize("path", [_CI_WORKFLOW, _DEV_SETUP])
def test_neither_consumer_repeats_the_repository_list(path: Path) -> None:
    text = path.read_text()

    assert "acme-ops" not in text
    assert "git clone" not in text
