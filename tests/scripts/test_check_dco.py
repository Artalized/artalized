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

"""Unit tests for scripts/check-dco.py (REQ-CI-006)."""

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPT = _REPO_ROOT / "scripts" / "check-dco.py"

_spec = importlib.util.spec_from_file_location("check_dco", _SCRIPT)
check_dco = importlib.util.module_from_spec(_spec)
sys.modules["check_dco"] = check_dco
_spec.loader.exec_module(check_dco)

_AUTHOR_EMAIL = "dev@example.com"


def _commit(
    message: str = "feat: add a thing",
    author_email: str = _AUTHOR_EMAIL,
    author_name: str = "Dev",
) -> "check_dco.Commit":
    return check_dco.Commit(
        sha="a" * 40,
        author_name=author_name,
        author_email=author_email,
        subject=message.splitlines()[0],
        message=message,
    )


def test_signed_commit_passes() -> None:
    commit = _commit(f"feat: add a thing\n\nSigned-off-by: Dev <{_AUTHOR_EMAIL}>\n")

    assert check_dco.find_unsigned([commit]) == []


def test_unsigned_commit_is_reported() -> None:
    commit = _commit("feat: add a thing\n\nCo-Authored-By: Someone <x@example.com>\n")

    assert check_dco.find_unsigned([commit]) == [commit]


def test_signoff_with_a_different_email_is_reported() -> None:
    commit = _commit("feat: add a thing\n\nSigned-off-by: Dev <other@example.com>\n")

    assert check_dco.find_unsigned([commit]) == [commit]


def test_signoff_email_match_ignores_case() -> None:
    commit = _commit("feat: add a thing\n\nSigned-off-by: Dev <DEV@Example.com>\n")

    assert check_dco.find_unsigned([commit]) == []


def test_allowlisted_bot_is_exempt() -> None:
    commit = _commit(
        "chore: bump a dependency",
        author_email="49699333+dependabot[bot]@users.noreply.github.com",
        author_name="dependabot[bot]",
    )

    assert check_dco.find_unsigned([commit]) == []


def _git(repo: Path, *args: str) -> None:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Dev",
        "GIT_AUTHOR_EMAIL": _AUTHOR_EMAIL,
        "GIT_COMMITTER_NAME": "Dev",
        "GIT_COMMITTER_EMAIL": _AUTHOR_EMAIL,
    }
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, env=env)


def _commit_file(repo: Path, name: str, message: str) -> None:
    (repo / name).write_text(name, encoding="utf-8")
    _git(repo, "add", name)
    _git(repo, "commit", "-q", "-m", message)


def test_merge_commit_is_not_listed_and_range_is_checked(tmp_path: Path) -> None:
    _git(tmp_path, "init", "-q", "-b", "main")
    _commit_file(tmp_path, "base.txt", f"base\n\nSigned-off-by: Dev <{_AUTHOR_EMAIL}>")
    _git(tmp_path, "checkout", "-q", "-b", "feature")
    _commit_file(tmp_path, "feature.txt", f"feat: feature\n\nSigned-off-by: Dev <{_AUTHOR_EMAIL}>")
    _git(tmp_path, "checkout", "-q", "main")
    _commit_file(tmp_path, "main.txt", f"feat: main\n\nSigned-off-by: Dev <{_AUTHOR_EMAIL}>")
    _git(tmp_path, "merge", "-q", "--no-ff", "-m", "Merge feature", "feature")

    commits = check_dco.list_commits(tmp_path, "HEAD~2..HEAD")

    assert all(not commit.subject.startswith("Merge") for commit in commits)
    assert check_dco.find_unsigned(commits) == []


def test_main_exits_nonzero_and_names_the_unsigned_commit(tmp_path: Path, capsys) -> None:
    _git(tmp_path, "init", "-q", "-b", "main")
    _commit_file(tmp_path, "base.txt", f"base\n\nSigned-off-by: Dev <{_AUTHOR_EMAIL}>")
    _commit_file(tmp_path, "unsigned.txt", "feat: forgot to sign")

    exit_code = check_dco.main(["--root", str(tmp_path), "HEAD~1..HEAD"])

    output = capsys.readouterr().out
    assert exit_code == 1
    assert "feat: forgot to sign" in output
    assert "git rebase --signoff" in output


def test_main_exits_zero_when_everything_is_signed(tmp_path: Path) -> None:
    _git(tmp_path, "init", "-q", "-b", "main")
    _commit_file(tmp_path, "base.txt", f"base\n\nSigned-off-by: Dev <{_AUTHOR_EMAIL}>")
    _commit_file(tmp_path, "next.txt", f"feat: next\n\nSigned-off-by: Dev <{_AUTHOR_EMAIL}>")

    assert check_dco.main(["--root", str(tmp_path), "HEAD~1..HEAD"]) == 0
