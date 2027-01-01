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
"""Config-root resolution through a project registration (REQ-CLI-025).

The CLI commands resolve a registration from the connected server's project list;
only ``doctor`` reads it from the state database, for its offline checks.
"""

import json
import sqlite3
from pathlib import Path

import pytest

from artalized_cli.commands import doctor
from artalized_cli.project_config import load_project_config
from artalized_cli.project_scope import locate_project, walk_up_workspace
from artalized_pipeline.config_root import config_root, unbind_config_root


def _make_db(tmp_path: Path, workspace: Path, root: Path | None, mode: str = "tracked") -> Path:
    db = tmp_path / "state.db"
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE projects (id TEXT PRIMARY KEY, name TEXT, workspace_path TEXT, "
        "ignore_mode TEXT, config_root TEXT)"
    )
    conn.execute(
        "INSERT INTO projects VALUES ('1', 'p', ?, ?, ?)",
        (str(workspace), mode, str(root) if root else None),
    )
    conn.commit()
    conn.close()
    return db


@pytest.fixture
def workspace(tmp_path):
    path = tmp_path / "repo"
    path.mkdir()
    yield path
    unbind_config_root(path)


def _record(workspace: Path, root: Path | None) -> dict:
    config_root_path = str(root or workspace / ".artalized")
    return {"id": "1", "workspace_path": str(workspace), "config_root": config_root_path}


def test_external_registration_resolves_without_in_repo_config(tmp_path, workspace):
    root = tmp_path / "cfg"
    root.mkdir()

    resolved = locate_project([_record(workspace, root)], None, workspace / "sub")

    assert resolved.workspace_root == workspace
    assert resolved.config_root == root
    assert resolved.source == "registration"
    assert resolved.stray_in_repo is False
    assert config_root(workspace) == root.resolve()


def test_external_registration_supplies_aliases(tmp_path, workspace):
    root = tmp_path / "cfg"
    root.mkdir()
    (root / "config.json").write_text(json.dumps({"aliases": {"go": "demo"}}))
    resolved = locate_project([_record(workspace, root)], None, workspace)

    assert load_project_config(workspace, registered=resolved).aliases == {"go": "demo"}


def test_default_registration_agrees_with_walk_up(workspace):
    (workspace / ".artalized").mkdir()

    resolved = locate_project([_record(workspace, None)], workspace, workspace)

    assert resolved.workspace_root == workspace
    assert resolved.config_root == workspace / ".artalized"
    assert resolved.source == "walk-up"


def test_stray_in_repo_copy_loses_and_doctor_names_both(tmp_path, workspace, monkeypatch):
    root = tmp_path / "cfg"
    root.mkdir()
    (workspace / ".artalized").mkdir()
    (workspace / ".artalized" / "config.json").write_text("{}")
    db = _make_db(tmp_path, workspace, root, "external")
    monkeypatch.setattr(doctor, "local_state_db_path", lambda cwd: db)

    resolved = doctor._resolve_offline(workspace, db)
    result = doctor._check_config_root(workspace)

    assert resolved.config_root == root
    assert resolved.stray_in_repo is True
    assert result.passed is False
    assert str(root) in result.detail and str(workspace / ".artalized") in result.detail


def test_the_repositorys_own_pipelines_beside_an_external_root_pass(
    tmp_path, workspace, monkeypatch
):
    root = tmp_path / "cfg"
    root.mkdir()
    for directory in ("pipelines", "bindings", "scripts"):
        (workspace / ".artalized" / directory).mkdir(parents=True)
    db = _make_db(tmp_path, workspace, root, "external")
    monkeypatch.setattr(doctor, "local_state_db_path", lambda cwd: db)

    assert doctor._check_config_root(workspace).passed is True


def test_external_mode_ignore_check_passes_and_fix_touches_nothing(tmp_path, workspace):
    root = tmp_path / "cfg"
    db = _make_db(tmp_path, workspace, root, "external")
    cwd = tmp_path / "cwd"
    (cwd / ".artalized").mkdir(parents=True)
    (cwd / ".git").mkdir()
    (cwd / ".git" / "HEAD").touch()
    (cwd / ".artalized" / "dev.json").write_text(json.dumps({"port": 1, "state_db_path": str(db)}))

    result = doctor._check_project_ignore_mode(cwd, fix=True)

    assert result.passed is True
    assert not (workspace / ".git").exists()
    assert not (workspace / ".artalized").exists()


def test_user_state_directory_in_home_is_not_a_project_workspace(tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / ".artalized").mkdir(parents=True)
    repository = home / "myrepo"
    repository.mkdir()
    monkeypatch.setenv("HOME", str(home))

    resolved = walk_up_workspace(repository)

    # An ancestor of tmp_path outside the sandbox (the real home or a checkout) may hold its
    # own .artalized/; only the fake home inside the sandbox must never count as a project.
    assert resolved is None or not resolved.is_relative_to(tmp_path)


def test_project_artalized_directory_below_home_still_resolves(tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / ".artalized").mkdir(parents=True)
    project = home / "projects" / "app"
    (project / ".artalized").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))

    resolved = walk_up_workspace(project / "src")

    assert resolved == project
