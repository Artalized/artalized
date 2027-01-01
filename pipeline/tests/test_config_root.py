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

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline import config_root as cr
from artalized_pipeline.git_exclude import (
    IgnoreMode,
    parse_ignore_mode,
    validate_ignore_mode_for_root,
)
from artalized_pipeline.registered_projects import (
    find_registered_project,
    list_registered_projects,
)
from tests._helpers import add_linked_worktree


def test_default_and_bind_unbind(tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    assert cr.config_root(workspace) == workspace / ".artalized"
    cr.bind_config_root(workspace, tmp_path / "ext")
    assert cr.config_root(workspace) == (tmp_path / "ext").resolve()
    assert cr.is_external(workspace, cr.config_root(workspace))
    cr.unbind_config_root(workspace)
    assert cr.config_root(workspace) == workspace / ".artalized"
    assert not cr.is_external(workspace, workspace / ".artalized")


def test_env_binding(tmp_path, monkeypatch):
    workspace = tmp_path / "ws"
    monkeypatch.delenv(cr.CONFIG_ROOT_ENV_VAR, raising=False)
    assert cr.bind_from_environment(workspace) is False
    monkeypatch.setenv(cr.CONFIG_ROOT_ENV_VAR, str(tmp_path / "ext"))
    assert cr.bind_from_environment(workspace) is True
    assert cr.config_root(workspace) == (tmp_path / "ext").resolve()
    cr.unbind_config_root(workspace)


def _code(workspace, candidate, taken=()):
    error = cr.validate_config_root(workspace, candidate, list(taken))
    return error.code if error else None


def test_validation_codes(tmp_path, monkeypatch):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    assert _code(workspace, None) is None
    assert _code(workspace, "relative/dir") == "config_root_not_absolute"
    assert _code(workspace, workspace / "sub") == "config_root_inside_workspace"
    assert _code(workspace, workspace / ".artalized") is None
    file_path = tmp_path / "afile"
    file_path.write_text("x")
    assert _code(workspace, file_path) == "config_root_is_file"
    other = tmp_path / "other"
    assert _code(workspace, other, [other]) == "config_root_in_use"
    assert _code(workspace, other / "nested", [other]) == "config_root_in_use"
    assert _code(workspace, tmp_path, [other]) == "config_root_in_use"
    assert _code(workspace, tmp_path / "fresh", [other]) is None


def test_tilde_expansion(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    workspace = tmp_path / "ws"
    assert _code(workspace, "~/.artalized/projects/x") is None


def test_external_ignore_mode():
    assert parse_ignore_mode("external") is IgnoreMode.EXTERNAL
    assert validate_ignore_mode_for_root(IgnoreMode.EXTERNAL, True) is None
    assert (
        validate_ignore_mode_for_root(IgnoreMode.TRACKED, True) == "ignore_mode_external_required"
    )
    assert (
        validate_ignore_mode_for_root(IgnoreMode.EXTERNAL, False)
        == "ignore_mode_external_requires_external_root"
    )
    assert validate_ignore_mode_for_root(IgnoreMode.TRACKED, False) is None


def _db(path: Path, with_root: bool):
    conn = sqlite3.connect(path)
    extra = ", config_root TEXT" if with_root else ""
    conn.execute(f"CREATE TABLE projects (name TEXT, workspace_path TEXT, ignore_mode TEXT{extra})")
    if with_root:
        conn.execute("INSERT INTO projects VALUES ('a', '/w/a', 'external', '/ext/a')")
        conn.execute("INSERT INTO projects VALUES ('b', '/w/a/b', 'tracked', NULL)")
    else:
        conn.execute("INSERT INTO projects VALUES ('a', '/w/a', 'tracked')")
    conn.commit()
    conn.close()


def test_registered_projects_legacy_db(tmp_path):
    db = tmp_path / "s.db"
    _db(db, False)
    assert list_registered_projects(db)[0].config_root == "/w/a/.artalized"


def test_registered_projects_with_root_and_lookup(tmp_path):
    db = tmp_path / "s.db"
    _db(db, True)
    projects = {p.name: p for p in list_registered_projects(db)}
    assert projects["a"].config_root == "/ext/a"
    assert projects["b"].config_root == "/w/a/b/.artalized"
    assert find_registered_project(db, Path("/w/a/b/deep")).name == "b"
    assert find_registered_project(db, Path("/w/a/x")).name == "a"
    assert find_registered_project(db, Path("/elsewhere")) is None
    assert find_registered_project(None, Path("/w/a")) is None


def _repository_with_worktree(tmp_path: Path) -> tuple[Path, Path]:
    repository = tmp_path / "repository"
    repository.mkdir()
    return repository, add_linked_worktree(repository)


@pytest.fixture
def clean_registry(tmp_path):
    yield
    cr.unbind_config_root(tmp_path / "repository")


def test_a_linked_worktree_of_a_bound_workspace_resolves_to_its_external_root(
    tmp_path, clean_registry
):
    repository, worktree = _repository_with_worktree(tmp_path)
    cr.bind_config_root(repository, tmp_path / "external")
    try:
        assert cr.config_root(worktree) == (tmp_path / "external").resolve()
    finally:
        cr.unbind_config_root(repository)


def test_a_linked_worktree_of_a_registered_workspace_resolves_to_its_repository_root(
    tmp_path, clean_registry
):
    repository, worktree = _repository_with_worktree(tmp_path)
    cr.register_workspace(repository)
    assert cr.config_root(worktree) == repository.resolve() / ".artalized"


def test_a_linked_worktree_of_an_unknown_repository_keeps_its_own_default(tmp_path, clean_registry):
    _, worktree = _repository_with_worktree(tmp_path)
    assert cr.config_root(worktree) == worktree / ".artalized"


def test_a_worktree_with_its_own_binding_keeps_it(tmp_path, clean_registry):
    repository, worktree = _repository_with_worktree(tmp_path)
    cr.bind_config_root(repository, tmp_path / "external")
    cr.bind_config_root(worktree, tmp_path / "own")
    try:
        assert cr.config_root(worktree) == (tmp_path / "own").resolve()
    finally:
        cr.unbind_config_root(repository)
        cr.unbind_config_root(worktree)


def test_the_main_checkout_and_a_plain_directory_are_not_redirected(tmp_path, clean_registry):
    repository, _ = _repository_with_worktree(tmp_path)
    cr.register_workspace(repository)
    plain = tmp_path / "plain"
    plain.mkdir()
    assert cr.config_root(repository) == repository / ".artalized"
    assert cr.config_root(plain) == plain / ".artalized"


def test_unbinding_a_workspace_also_forgets_its_registration(tmp_path, clean_registry):
    repository, worktree = _repository_with_worktree(tmp_path)
    cr.register_workspace(repository)
    cr.unbind_config_root(repository)
    assert cr.config_root(worktree) == worktree / ".artalized"


def test_the_owner_of_a_worktree_is_read_once_until_the_registry_changes(
    tmp_path, clean_registry, monkeypatch
):
    repository, worktree = _repository_with_worktree(tmp_path)
    cr.register_workspace(repository)
    reads = []
    original = cr.linked_worktree_owner
    monkeypatch.setattr(
        cr, "linked_worktree_owner", lambda path: reads.append(path) or original(path)
    )
    cr.config_root(worktree)
    cr.config_root(worktree)
    assert len(reads) == 1
    cr.register_workspace(repository)
    cr.config_root(worktree)
    assert len(reads) == 2
