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

import pytest

from artalized_server.home_project import refused_workspace_reason
from artalized_server.projects import (
    HomeProjectImmutableError,
    ProjectCollisionError,
    ProjectNotFoundError,
    ProjectRegistry,
    RefusedWorkspaceError,
    derive_status,
)
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def store(tmp_path):
    s = SQLiteStateStore(db_path=tmp_path / "state.db")
    s.open()
    yield s
    s.close()


@pytest.fixture
def registry(store):
    return ProjectRegistry(store)


def test_register_persists_project(registry, store):
    project = registry.register(name="alpha", workspace_path="/abs/alpha")

    assert project.name == "alpha"
    assert project.workspace_path == "/abs/alpha"
    assert store.get_project(project.id).id == project.id


def test_register_returns_uuid_id(registry):
    project = registry.register(name="alpha", workspace_path="/abs/alpha")
    assert len(project.id) == 36
    assert project.id.count("-") == 4


def test_register_persists_owner_id_when_provided(registry, store):
    # REQ-SERVER-016 follow-on: the API captures session.user_sub at
    # registration time so the UI can gate agent-thread write access on
    # `currentUserId == project.ownerId`.
    project = registry.register(
        name="alpha",
        workspace_path="/abs/alpha",
        owner_id="demo",
    )
    assert project.owner_id == "demo"
    assert store.get_project(project.id).owner_id == "demo"


def test_register_owner_id_defaults_to_none(registry, store):
    # Callers that don't pass owner_id (legacy or unauthenticated paths)
    # get a NULL owner; the UI treats this as ownership-unknown.
    project = registry.register(name="alpha", workspace_path="/abs/alpha")
    assert project.owner_id is None
    assert store.get_project(project.id).owner_id is None


def test_register_duplicate_name_raises(registry):
    registry.register(name="shared", workspace_path="/abs/a")

    with pytest.raises(ProjectCollisionError) as excinfo:
        registry.register(name="shared", workspace_path="/abs/b")

    assert excinfo.value.field == "name"


def test_register_duplicate_workspace_path_raises(registry):
    registry.register(name="alpha", workspace_path="/abs/shared")

    with pytest.raises(ProjectCollisionError) as excinfo:
        registry.register(name="beta", workspace_path="/abs/shared")

    assert excinfo.value.field == "workspace_path"


def test_get_returns_project(registry):
    project = registry.register(name="alpha", workspace_path="/abs/alpha")
    assert registry.get(project.id).name == "alpha"


def test_get_raises_for_unknown(registry):
    with pytest.raises(ProjectNotFoundError):
        registry.get("nonexistent")


def test_get_by_name(registry):
    project = registry.register(name="lookup", workspace_path="/abs/lookup")

    assert registry.get_by_name("lookup").id == project.id
    assert registry.get_by_name("not-there") is None


def test_list_empty(registry):
    assert registry.list() == []


def test_list_returns_registered_projects(registry):
    first = registry.register(name="first", workspace_path="/abs/first")
    second = registry.register(name="second", workspace_path="/abs/second")

    results = registry.list()

    assert [p.id for p in results] == [first.id, second.id]


# ---------------------------------------------------------------------------
# REQ-UI-075 AC-002 — rename
# ---------------------------------------------------------------------------


def test_rename_updates_name_only(registry, store):
    project = registry.register(
        name="old-name",
        workspace_path="/abs/rename",
        owner_id="owner-1",
    )

    renamed = registry.rename(project.id, "new-name")

    assert renamed.name == "new-name"
    assert renamed.id == project.id
    assert renamed.workspace_path == project.workspace_path
    assert renamed.created_at == project.created_at
    assert renamed.owner_id == project.owner_id

    persisted = store.get_project(project.id)
    assert persisted.name == "new-name"
    assert persisted.id == project.id
    assert persisted.workspace_path == project.workspace_path
    assert persisted.created_at == project.created_at
    assert persisted.owner_id == project.owner_id


def test_rename_bumps_updated_at(registry):
    project = registry.register(name="old-name", workspace_path="/abs/rename-ts")

    renamed = registry.rename(project.id, "new-name")

    assert renamed.updated_at >= project.updated_at


def test_rename_unknown_project_raises(registry):
    with pytest.raises(ProjectNotFoundError):
        registry.rename("nonexistent", "new-name")


def test_rename_duplicate_name_raises(registry):
    registry.register(name="taken", workspace_path="/abs/taken")
    project = registry.register(name="mine", workspace_path="/abs/mine")

    with pytest.raises(ProjectCollisionError) as excinfo:
        registry.rename(project.id, "taken")

    assert excinfo.value.field == "name"
    # The rejected rename must not have partially applied.
    assert registry.get(project.id).name == "mine"


# REQ-SERVER-040: home project and workspace refusal


@pytest.fixture
def operator_home(tmp_path):
    home = tmp_path / "operator" / "home"
    home.mkdir(parents=True)
    return home


@pytest.fixture
def home_registry(store, operator_home):
    return ProjectRegistry(store, home_directory=operator_home)


def test_refusal_covers_home_root_ancestors_and_symlinks(operator_home):
    link = operator_home.parent / "link-to-home"
    link.symlink_to(operator_home)

    for refused in (
        str(operator_home),
        f"{operator_home}/",
        str(link),
        "/",
        str(operator_home.parent),
    ):
        assert refused_workspace_reason(refused, operator_home) is not None, refused


def test_refusal_accepts_descendants_and_unrelated_paths(operator_home, tmp_path):
    assert refused_workspace_reason(str(operator_home / "repo"), operator_home) is None
    assert refused_workspace_reason(str(tmp_path / "sibling"), operator_home) is None
    assert refused_workspace_reason(str(operator_home) + "-other", operator_home) is None


def test_register_raises_refusal_for_home_and_accepts_a_descendant(home_registry, operator_home):
    for refused in (str(operator_home), "/", str(operator_home.parent)):
        with pytest.raises(RefusedWorkspaceError):
            home_registry.register(name="refused", workspace_path=refused)

    assert (
        home_registry.register(name="ok", workspace_path=str(operator_home / "repo")).name == "ok"
    )


def test_ensure_home_project_is_idempotent_and_does_not_create_the_directory(
    home_registry, operator_home
):
    first = home_registry.ensure_home_project()
    second = home_registry.ensure_home_project()

    assert first is not None and second is not None
    assert first.id == second.id
    assert first.workspace_path == str(operator_home / ".artalized" / "home" / "workspace")
    assert home_registry.is_home_project(first)
    assert not (operator_home / ".artalized").exists()
    assert len(home_registry.list()) == 1


def test_ensure_home_project_skips_when_the_name_is_taken_elsewhere(home_registry):
    squatter = home_registry.register(name="home", workspace_path="/abs/elsewhere")

    assert home_registry.ensure_home_project() is None
    assert [project.id for project in home_registry.list()] == [squatter.id]


def test_rename_and_remove_of_the_home_project_are_immutable(home_registry):
    home = home_registry.ensure_home_project()

    with pytest.raises(HomeProjectImmutableError):
        home_registry.rename(home.id, "mine")
    with pytest.raises(HomeProjectImmutableError):
        home_registry.remove(home.id)
    with pytest.raises(HomeProjectImmutableError):
        home_registry.ensure_mutable(home.id, "removed")

    assert home_registry.get(home.id).name == "home"


def test_derive_status_reports_an_uncreated_home_workspace_as_idle(home_registry):
    home = home_registry.ensure_home_project()
    ordinary = home_registry.register(name="gone", workspace_path="/abs/gone")

    assert derive_status(home, [], home_registry.home_workspace) == "idle"
    assert derive_status(ordinary, [], home_registry.home_workspace) == "orphaned"
