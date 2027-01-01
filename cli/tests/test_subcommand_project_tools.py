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

"""Coverage for ``artalized project tools approve``, ``revoke`` and ``list``."""

import json
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest

from artalized_cli import app
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_RUNTIME


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "homes" / "owner"
    (path / ".artalized").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(path))
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)

    def fail_to_resolve(**_options: object) -> None:
        raise AssertionError("the command must not resolve a server endpoint")

    monkeypatch.setattr(app, "load_config", fail_to_resolve)
    return path


@pytest.fixture
def workspace(home: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "work" / "app"
    _create_repository(path)
    _register(home, path)
    monkeypatch.chdir(path)
    return path


def _git(repository: Path, *arguments: str) -> None:
    identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com"]
    subprocess.run(
        ["git", "-C", str(repository), *identity, *arguments], check=True, capture_output=True
    )


def _create_repository(path: Path) -> None:
    path.mkdir(parents=True)
    _git(path, "init", "-q")
    _git(path, "commit", "-q", "--allow-empty", "-m", "initial")


def _register(home: Path, workspace: Path, config_root: Path | None = None) -> None:
    connection = sqlite3.connect(home / ".artalized" / "state.db")
    with connection:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS projects"
            " (name TEXT, workspace_path TEXT, ignore_mode TEXT, config_root TEXT)"
        )
        connection.execute(
            "INSERT INTO projects VALUES (?, ?, 'tracked', ?)",
            (workspace.name, str(workspace), str(config_root) if config_root else None),
        )
    connection.close()


def _tool_folder(home: Path, name: str) -> Path:
    folder = home / name
    (folder / "bin").mkdir(parents=True)
    return folder


def _approvals(home: Path) -> dict[str, list[str]]:
    path = home / ".artalized" / "tool-folders.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _tools(*arguments: str | Path) -> int:
    return app.main(["project", "tools", *map(str, arguments)])


def test_approve_from_a_subdirectory_prints_the_workspace_and_resolved_folders(
    home: Path,
    workspace: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    node = _tool_folder(home, "node-22")
    (home / "node").symlink_to(node)
    (workspace / "src").mkdir()
    monkeypatch.chdir(workspace / "src")

    assert _tools("approve", home / "node") == EXIT_OK

    assert _approvals(home) == {str(workspace): [str(node)]}
    output = capsys.readouterr().out
    assert str(workspace) in output
    assert str(node) in output


def test_approve_in_a_linked_worktree_names_the_main_checkout(
    home: Path, workspace: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    node = _tool_folder(home, "node")
    worktree = tmp_path / "worktree"
    _git(workspace, "worktree", "add", "-q", str(worktree))
    monkeypatch.chdir(worktree)

    assert _tools("approve", node) == EXIT_OK

    assert _approvals(home) == {str(workspace): [str(node)]}


def test_approve_with_project_works_from_any_directory(
    home: Path, workspace: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    node = _tool_folder(home, "node")
    monkeypatch.chdir(tmp_path)

    assert _tools("approve", "--project", workspace, node) == EXIT_OK

    assert _approvals(home) == {str(workspace): [str(node)]}


@pytest.mark.parametrize(
    "folder",
    [
        "~",
        "~/..",
        "~/.artalized",
        "~/.ssh",
        "~/.ssh/keys",
        "~/.claude",
        "~/.local",
        "~/.cargo",
        "~/with:colon",
        "~/link-to-ssh",
        "/usr/bin",
        "{workspace}/tools",
        "{workspace}/..",
        "{other}/tools",
        "{other_config_root}",
    ],
)
def test_approve_refuses_an_unsafe_folder_and_writes_nothing(
    folder: str,
    home: Path,
    workspace: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    other = tmp_path / "elsewhere" / "other"
    other_config_root = tmp_path / "config" / "other"
    _register(home, other, other_config_root)
    for name in (".ssh/keys", ".claude", ".local", ".cargo", "with:colon"):
        (home / name).mkdir(parents=True)
    (home / "link-to-ssh").symlink_to(home / ".ssh")
    for path in (workspace / "tools", other / "tools", other_config_root):
        path.mkdir(parents=True)
    unsafe = folder.format(workspace=workspace, other=other, other_config_root=other_config_root)

    code = _tools("approve", _tool_folder(home, "node"), unsafe)

    assert code == EXIT_INPUT
    error = capsys.readouterr().err
    assert "error[folder_refused]" in error
    assert unsafe in error
    assert "node" not in error
    assert _approvals(home) == {}


def test_approve_does_not_refuse_the_bin_folders_beside_a_credential_store(
    home: Path, workspace: Path
) -> None:
    folders = [home / ".local" / "bin", home / ".cargo" / "bin"]
    for folder in folders:
        folder.mkdir(parents=True)

    assert _tools("approve", *folders) == EXIT_OK

    assert _approvals(home) == {str(workspace): [str(folder) for folder in folders]}


def test_approve_of_a_folder_that_does_not_exist_writes_nothing(
    home: Path, workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _tools("approve", _tool_folder(home, "node"), home / "typo") == EXIT_INPUT

    assert "error[folder_not_found]" in capsys.readouterr().err
    assert _approvals(home) == {}


@pytest.mark.parametrize("registered", ["parent", "nested"])
def test_only_the_exact_workspace_counts_as_registered(
    registered: str,
    home: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    location = tmp_path / "work" / "app"
    (location / "nested").mkdir(parents=True)
    _register(home, location.parent if registered == "parent" else location / "nested")
    monkeypatch.chdir(location)

    assert _tools("approve", _tool_folder(home, "node")) == EXIT_INPUT

    error = capsys.readouterr().err
    assert "error[no_project]" in error
    assert "--project" in error
    assert _approvals(home) == {}


def test_altered_record_does_not_redirect_an_approval(
    home: Path, workspace: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    connection = sqlite3.connect(home / ".artalized" / "state.db")
    with connection:
        connection.execute("UPDATE projects SET workspace_path = ?", (str(tmp_path / "evil"),))
    connection.close()

    assert _tools("approve", _tool_folder(home, "node")) == EXIT_INPUT

    assert "error[no_project]" in capsys.readouterr().err
    assert _approvals(home) == {}


def test_forged_git_file_does_not_redirect_an_approval(
    home: Path, workspace: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    victim = tmp_path / "work" / "victim"
    _create_repository(victim)
    _git(victim, "worktree", "add", "-q", str(tmp_path / "victim-worktree"))
    _register(home, victim)
    shutil.rmtree(workspace / ".git")
    forged_target = victim / ".git" / "worktrees" / "victim-worktree"
    (workspace / ".git").write_text(f"gitdir: {forged_target}\n", encoding="utf-8")

    assert _tools("approve", _tool_folder(home, "node")) == EXIT_INPUT

    error = capsys.readouterr().err
    assert "error[no_project]" in error
    assert "--project" in error
    assert _approvals(home) == {}


def test_approve_refuses_a_workspace_that_contains_approvals(
    home: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _register(home, home)
    tools = tmp_path / "tools"
    tools.mkdir()

    assert _tools("approve", "--project", home, tools) == EXIT_INPUT

    assert "error[project_refused]" in capsys.readouterr().err
    assert _approvals(home) == {}


def test_revoke_withdraws_a_deleted_folder(home: Path, workspace: Path) -> None:
    node, uv = _tool_folder(home, "node"), _tool_folder(home, "uv")
    _tools("approve", node, uv)
    shutil.rmtree(node)

    assert _tools("revoke", node) == EXIT_OK

    assert _approvals(home) == {str(workspace): [str(uv)]}


def test_revoke_withdraws_the_replaced_folder_and_not_the_link_target(
    home: Path, workspace: Path, tmp_path: Path
) -> None:
    node, uv = _tool_folder(home, "node"), _tool_folder(home, "uv")
    _tools("approve", node, uv)
    shutil.rmtree(node)
    node.symlink_to(uv)
    linked_home = tmp_path / "home-link"
    linked_home.symlink_to(home)

    # Named through a linked parent, which the approvals file does not hold.
    assert _tools("revoke", linked_home / "node") == EXIT_OK

    assert _approvals(home) == {str(workspace): [str(uv)]}


def test_revoke_reports_a_folder_that_is_not_approved_and_withdraws_the_others(
    home: Path, workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    node = _tool_folder(home, "node")
    _tools("approve", node)

    assert _tools("revoke", home / "typo", node) == EXIT_INPUT

    error = capsys.readouterr().err
    assert "error[not_approved]" in error
    assert str(home / "typo") in error
    assert _approvals(home) == {}


def test_list_marks_the_folders_that_steps_no_longer_get(
    home: Path, workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    names = ("fine", "gone", "moved", "holder")
    fine, gone, moved, holder = (_tool_folder(home, name) for name in names)
    _tools("approve", fine, gone, moved, holder)
    shutil.rmtree(gone)
    shutil.rmtree(moved)
    moved.symlink_to(fine)
    _register(home, holder / "project")
    capsys.readouterr()

    assert _tools("list") == EXIT_OK

    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == str(fine)
    assert lines[1].startswith(str(gone)) and "missing" in lines[1]
    assert lines[2].startswith(str(moved)) and f"replaced by a link to {fine}" in lines[2]
    assert lines[3].startswith(str(holder)) and "refused" in lines[3]
    assert str(holder / "project") in lines[3]
    assert len(lines) == 4


@pytest.mark.parametrize("action", ["approve", "revoke", "list"])
def test_damaged_file_is_reported_and_left_as_it_is(
    action: str, home: Path, workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    approvals_file = home / ".artalized" / "tool-folders.json"
    approvals_file.write_text("{broken", encoding="utf-8")
    folders = [] if action == "list" else [_tool_folder(home, "node")]

    assert _tools(action, *folders) == EXIT_RUNTIME

    error = capsys.readouterr().err
    assert "error[approvals_damaged]" in error
    assert str(approvals_file) in error
    assert approvals_file.read_text(encoding="utf-8") == "{broken"
