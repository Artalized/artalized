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

"""Which workspace symlinks count as links the owner made (REQ-PIPELINE-154)."""

import subprocess
from pathlib import Path

import pytest

from artalized_pipeline import runner
from artalized_pipeline.agent_context import AgentContextError, resolve_instruction_files
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.owner_links import (
    RunOwnerLinks,
    discover_owner_links,
    owner_link_record,
    owner_links_from_snapshot,
    record_links_left_by_node,
    recorded_node_links,
    snapshot_owner_links_at_run_start,
)
from artalized_pipeline.repository_binding import (
    link_owner_links_into_worktree,
    mirror_owner_links_into_home,
    owner_link_binds,
)
from artalized_pipeline.repository_types import ReachScope


def _git(directory: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-c", "user.email=t@example.com", "-c", "user.name=t", *arguments],
        cwd=directory,
        check=True,
        capture_output=True,
    )


def _repository(path: Path) -> Path:
    path.mkdir(parents=True)
    _git(path, "init", "-q")
    (path / "planning").mkdir()
    (path / "planning" / "plan.md").write_text("plan\n")
    _git(path, "add", ".")
    _git(path, "commit", "-q", "-m", "init")
    return path


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    return _repository(tmp_path / "project")


@pytest.fixture
def external(tmp_path: Path) -> Path:
    return _repository(tmp_path / "planning-repo")


@pytest.fixture
def store(tmp_path: Path) -> IdentityStore:
    return IdentityStore(tmp_path / "state.db")


def test_untracked_link_counts_and_resolves_its_repository(workspace: Path, external: Path) -> None:
    (workspace / "linked-planning").symlink_to(external / "planning")

    links = discover_owner_links(workspace)

    assert [(link.link, link.target, link.root) for link in links] == [
        (
            workspace.resolve() / "linked-planning",
            (external / "planning").resolve(),
            external.resolve(),
        )
    ]
    assert links[0].git_dir == (external / ".git").resolve()


def test_link_into_no_repository_grants_the_target_directory(
    workspace: Path, tmp_path: Path
) -> None:
    plain = tmp_path / "plain"
    plain.mkdir()
    (workspace / "plain").symlink_to(plain)

    links = discover_owner_links(workspace)

    assert (links[0].root, links[0].git_dir) == (plain.resolve(), None)


def test_links_inside_an_ignored_tree_do_not_count_and_a_file_target_grants_only_the_file(
    workspace: Path, external: Path, tmp_path: Path
) -> None:
    host_file = tmp_path / "host-bin" / "python3"
    host_file.parent.mkdir()
    host_file.write_text("binary\n")
    (workspace / ".gitignore").write_text(".venv/\n")
    (workspace / ".venv" / "bin").mkdir(parents=True)
    (workspace / ".venv" / "bin" / "python").symlink_to(host_file)
    (workspace / "tool").symlink_to(host_file)

    links = discover_owner_links(workspace)

    assert [link.link.name for link in links] == ["tool"]
    assert set(links[0].reach_roots) == {host_file.resolve()}


def test_tracked_link_does_not_count(workspace: Path, external: Path) -> None:
    (workspace / "linked-planning").symlink_to(external / "planning")
    _git(workspace, "add", "linked-planning")
    _git(workspace, "commit", "-q", "-m", "link")

    assert discover_owner_links(workspace) == ()


def test_link_inside_a_linked_directory_is_not_found(workspace: Path, external: Path) -> None:
    (external / "planning" / "inner").symlink_to(external)
    (workspace / "linked-planning").symlink_to(external / "planning")

    assert [link.link.name for link in discover_owner_links(workspace)] == ["linked-planning"]


def test_node_created_link_does_not_count_this_run_or_a_later_one(
    workspace: Path, external: Path, store: IdentityStore
) -> None:
    with record_links_left_by_node(workspace, store, "run-1", "node-a"):
        (workspace / "made-by-node").symlink_to(external / "planning")
    (workspace / "owner").symlink_to(external / "planning")

    later_run = discover_owner_links(workspace, recorded_node_links(store, workspace))

    assert [link.link.name for link in later_run] == ["owner"]
    assert (workspace.resolve() / "made-by-node") in recorded_node_links(store, workspace)


def test_a_link_that_a_node_redirected_no_longer_counts(
    workspace: Path, external: Path, store: IdentityStore, tmp_path: Path
) -> None:
    link = workspace / "owner"
    link.symlink_to(external / "planning")
    other = tmp_path / "other"
    other.mkdir()

    with record_links_left_by_node(workspace, store, "run-1", "node-a"):
        link.unlink()
        link.symlink_to(other)

    assert discover_owner_links(workspace, recorded_node_links(store, workspace)) == ()


def test_a_link_whose_way_a_node_redirected_no_longer_counts(
    workspace: Path, external: Path, store: IdentityStore, tmp_path: Path
) -> None:
    (workspace / "folder").mkdir()
    (workspace / "folder" / "inner").symlink_to(external / "planning")
    (workspace / "owner").symlink_to(workspace / "folder" / "inner")
    other = tmp_path / "other"
    other.mkdir()

    with record_links_left_by_node(workspace, store, "run-1", "node-a"):
        (workspace / "folder" / "inner").unlink()
        (workspace / "folder" / "inner").symlink_to(other)

    assert discover_owner_links(workspace, recorded_node_links(store, workspace)) == ()


@pytest.mark.parametrize("private", ["", "..", ".ssh", ".artalized/packs", ".config"])
def test_a_link_to_private_data_of_the_owner_does_not_count(
    workspace: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    private: str,
) -> None:
    home = tmp_path / "users" / "home"
    (home / private).mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    (workspace / "linked").symlink_to(home / private)

    assert discover_owner_links(workspace) == ()
    assert "is not used by any step" in capsys.readouterr().err


def test_a_home_folder_kept_in_git_is_not_reached_through_a_folder_in_it(
    workspace: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _repository(tmp_path / "home")
    monkeypatch.setenv("HOME", str(home))
    (workspace / "linked").symlink_to(home / "planning")

    (link,) = discover_owner_links(workspace)

    assert link.reach_roots == ((home / "planning").resolve(),)


def test_link_left_by_a_failing_node_is_still_recorded(
    workspace: Path, external: Path, store: IdentityStore
) -> None:
    with pytest.raises(RuntimeError):
        with record_links_left_by_node(workspace, store, "run-1", "node-a"):
            (workspace / "made-by-node").symlink_to(external / "planning")
            raise RuntimeError("node failed")

    assert discover_owner_links(workspace, recorded_node_links(store, workspace)) == ()


def test_snapshot_is_taken_once_and_survives_a_record_round_trip(
    workspace: Path, external: Path
) -> None:
    (workspace / "linked-planning").symlink_to(external / "planning")
    snapshot = RunOwnerLinks()
    snapshot_owner_links_at_run_start(workspace, None, snapshot)
    (workspace / "late").symlink_to(external)

    snapshot_owner_links_at_run_start(workspace, None, snapshot)
    restored = owner_links_from_snapshot([owner_link_record(link) for link in snapshot.links])

    assert [link.link.name for link in snapshot.links] == ["linked-planning"]
    assert restored == snapshot.links


def _scope(workspace: Path) -> ReachScope:
    return ReachScope.for_workspace(workspace, owner_links=discover_owner_links(workspace))


def test_instruction_file_resolves_through_an_owner_link(workspace: Path, external: Path) -> None:
    (workspace / "plans").symlink_to(external)

    resolved = resolve_instruction_files(("plans/planning/plan.md",), _scope(workspace))

    assert [path.resolve() for path in resolved] == [(external / "planning" / "plan.md").resolve()]


def test_instruction_file_through_a_committed_link_is_refused_naming_the_link(
    workspace: Path, external: Path
) -> None:
    (workspace / "plans").symlink_to(external)
    _git(workspace, "add", "plans")
    _git(workspace, "commit", "-q", "-m", "link")

    with pytest.raises(AgentContextError) as refusal:
        resolve_instruction_files(("plans/planning/plan.md",), _scope(workspace))

    assert "plans" in str(refusal.value)
    assert str(external.resolve()) in str(refusal.value)


def test_owner_link_binds_target_repository_and_git_directory(
    workspace: Path, external: Path
) -> None:
    (workspace / "plans").symlink_to(external)
    links = discover_owner_links(workspace)

    binds = owner_link_binds(links)

    assert binds[external.resolve()] == external.resolve()
    assert binds[(external / ".git").resolve()] == (external / ".git").resolve()
    assert Path("/") not in binds


def test_home_relative_target_is_bound_at_the_same_place_under_the_step_home(
    tmp_path: Path, workspace: Path
) -> None:
    real_home = tmp_path / "home"
    repository = _repository(real_home / "code" / "planning-repo")
    (workspace / "plans").symlink_to(repository)
    step_home = tmp_path / "step-home"

    binds = owner_link_binds(discover_owner_links(workspace), real_home.resolve(), step_home)

    assert binds[step_home / "code" / "planning-repo"] == repository.resolve()
    assert binds[repository.resolve()] == repository.resolve()


def test_sandbox_off_links_the_home_relative_path_into_the_step_home(
    tmp_path: Path, workspace: Path
) -> None:
    real_home = tmp_path / "home"
    repository = _repository(real_home / "code" / "planning-repo")
    (workspace / "plans").symlink_to(repository)
    step_home = tmp_path / "step-home"

    mirror_owner_links_into_home(discover_owner_links(workspace), real_home.resolve(), step_home)

    assert (step_home / "code" / "planning-repo" / "planning" / "plan.md").read_text() == "plan\n"


def test_extension_policy_binds_the_owner_link_and_nothing_else_of_the_host(
    workspace: Path, external: Path, tmp_path: Path
) -> None:
    (workspace / "plans").symlink_to(external)
    links = discover_owner_links(workspace)

    policy = runner._extension_policy(
        workspace_root=workspace,
        exec_cwd=workspace,
        run_id="run-owner-links",
        home_dir=tmp_path / "step-home",
        owner_links=links,
    )

    assert set(policy.writable_binds) == {external.resolve(), (external / ".git").resolve()}
    assert not (tmp_path / "step-home").exists()


def test_a_worktree_run_resolves_the_link_without_relinking(
    workspace: Path, external: Path, tmp_path: Path
) -> None:
    (workspace / "plans").symlink_to(external)
    worktree = tmp_path / "worktree"
    _git(workspace, "worktree", "add", "-q", str(worktree), "-b", "feature")

    link_owner_links_into_worktree(discover_owner_links(workspace), workspace, worktree)

    assert (worktree / "plans" / "planning" / "plan.md").read_text() == "plan\n"
    assert [link.link for link in discover_owner_links(workspace)] == [
        workspace.resolve() / "plans"
    ]
