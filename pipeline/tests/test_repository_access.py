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

"""Repository grants reach a sandboxed node and nothing else (REQ-PIPELINE-153).

The sandbox tests run under the real bubblewrap, so they prove the mount table, not
only the argv: a granted node writes, runs git and sees its worktrees; an ungranted
node sees the repository as a missing path. The pack-gate tests run through startup
validation and the capability conveyance.
"""

import json
import sqlite3
import subprocess
from pathlib import Path

import pytest
import yaml

from artalized_pipeline import engine, repository_binding, sandbox
from artalized_pipeline.agent_context import (
    AgentContextError,
    render_instruction_files,
    resolve_agent_context_files,
    resolve_instruction_files,
    resolve_optional_instruction_files,
)
from artalized_pipeline.assistant_backends import claude_code
from artalized_pipeline.config_sources import RunConfigContext
from artalized_pipeline.models import PipelineNode
from artalized_pipeline.node_capabilities import (
    NodeCapabilities,
    convey,
    load_capability_policy,
)
from artalized_pipeline.repositories import grants_for_declaration
from artalized_pipeline.repository_binding import (
    grant_bound_paths,
    granted_directories,
    granted_readable_roots,
    repository_binds,
)
from artalized_pipeline.repository_types import ReachScope, RepositoryAccess
from artalized_pipeline.runner import _extension_policy
from artalized_pipeline.sandbox import sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(), reason="bubblewrap sandbox is not available on this host"
)

_GIT_IDENTITY = ("-c", "user.name=Test", "-c", "user.email=test@example.com")


def _git(*args: str, cwd: Path) -> None:
    subprocess.run(["git", *_GIT_IDENTITY, *args], cwd=cwd, check=True, capture_output=True)


def _planning_checkout(root: Path) -> Path:
    checkout = root / "planning"
    checkout.mkdir(parents=True)
    _git("init", "-q", "-b", "main", ".", cwd=checkout)
    (checkout / "README.md").write_text("planning\n", encoding="utf-8")
    _git("add", "README.md", cwd=checkout)
    _git("commit", "-q", "-m", "init", cwd=checkout)
    return checkout


def _declare(workspace: Path, entries: list[dict[str, str]]) -> None:
    config = workspace / ".artalized"
    config.mkdir(parents=True, exist_ok=True)
    (config / "repositories.json").write_text(json.dumps({"repositories": entries}))


@pytest.fixture
def host(tmp_path: Path) -> dict[str, Path]:
    """A workspace, a declared planning checkout and a host directory no grant covers."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    checkout = _planning_checkout(tmp_path)
    secret = tmp_path / "host-secret"
    secret.mkdir()
    (secret / "token.txt").write_text("secret\n", encoding="utf-8")
    _declare(workspace, [{"name": "client-planning", "path": str(checkout)}])
    return {"workspace": workspace, "checkout": checkout, "secret": secret, "root": tmp_path}


def _policy(host: dict[str, Path], *, granted: bool):
    grants = tuple(grants_for_declaration(host["workspace"]).values()) if granted else ()
    return _extension_policy(
        workspace_root=host["workspace"],
        exec_cwd=host["workspace"],
        run_id="repo-access-test",
        home_dir=host["root"] / "home",
        repository_grants=grants,
    )


def _sh(script: str, policy) -> subprocess.CompletedProcess:
    return sandbox.run_sandboxed(["sh", "-c", script], policy)


@requires_sandbox
def test_granted_node_writes_into_the_declared_checkout(host: dict[str, Path]) -> None:
    result = _sh(f"echo written > {host['checkout']}/from-node.txt", _policy(host, granted=True))

    assert result.returncode == 0, result.stderr
    assert (host["checkout"] / "from-node.txt").read_text() == "written\n"


@requires_sandbox
def test_ungranted_node_sees_the_declared_checkout_as_a_missing_path(host: dict[str, Path]) -> None:
    result = _sh(f"test -e {host['checkout']}/README.md", _policy(host, granted=False))

    assert result.returncode != 0


@requires_sandbox
def test_granted_node_cannot_see_a_host_directory_no_grant_covers(host: dict[str, Path]) -> None:
    result = _sh(f"cat {host['secret']}/token.txt", _policy(host, granted=True))

    assert result.returncode != 0
    assert "secret" not in result.stdout


@requires_sandbox
def test_granted_node_commits_in_its_checkout(host: dict[str, Path]) -> None:
    script = (
        f"git -C {host['checkout']} -c user.name=Test -c user.email=test@example.com "
        "commit -q --allow-empty -m 'from node' && git -C "
        f"{host['checkout']} log --oneline -1"
    )

    result = _sh(script, _policy(host, granted=True))

    assert result.returncode == 0, result.stderr
    assert "from node" in result.stdout


@requires_sandbox
def test_worktree_added_by_one_node_is_reachable_by_the_next_granted_node(
    host: dict[str, Path],
) -> None:
    checkout = host["checkout"]
    first = _sh(
        f"git -C {checkout} worktree add -q {checkout}/.worktrees/feature -b feature",
        _policy(host, granted=True),
    )
    second = _sh(
        f"git -C {checkout}/.worktrees/feature status --porcelain && "
        f"git -C {checkout} worktree remove {checkout}/.worktrees/feature",
        _policy(host, granted=True),
    )

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert not (checkout / ".worktrees" / "feature").exists()


@requires_sandbox
def test_worktree_present_at_run_start_outside_the_checkout_is_granted(
    host: dict[str, Path],
) -> None:
    outside = host["root"] / "outside-worktree"
    _git("worktree", "add", "-q", str(outside), "-b", "outside", cwd=host["checkout"])

    result = _sh(f"git -C {outside} status --porcelain", _policy(host, granted=True))

    assert result.returncode == 0, result.stderr


@requires_sandbox
def test_declared_spelling_through_a_symlink_is_bound_at_that_spelling(
    host: dict[str, Path],
) -> None:
    alias = host["root"] / "planning-alias"
    alias.symlink_to(host["checkout"], target_is_directory=True)
    _declare(host["workspace"], [{"name": "client-planning", "path": str(alias)}])

    result = _sh(f"echo via-alias > {alias}/alias.txt", _policy(host, granted=True))

    assert result.returncode == 0, result.stderr
    assert (host["checkout"] / "alias.txt").read_text() == "via-alias\n"


def _bind_argv(policy) -> list[str]:
    return sandbox.build_sandbox_argv(policy, ["/bin/true"], executable="/usr/bin/bwrap")


def _bound_by_flag(argv: list[str], flag: str) -> set[str]:
    return {argv[index + 1] for index, token in enumerate(argv) if token == flag}


def test_granted_checkout_is_bound_strictly_so_a_vanished_checkout_fails_the_node(
    host: dict[str, Path],
) -> None:
    """A granted checkout that is missing at dispatch fails the node, not a silent absence (REQ-PIPELINE-153)."""
    checkout = str(host["checkout"].resolve())

    argv = _bind_argv(_policy(host, granted=True))

    assert checkout in _bound_by_flag(argv, "--bind")
    assert checkout not in _bound_by_flag(argv, "--bind-try")


def test_worktree_removed_after_run_start_is_not_bound(host: dict[str, Path]) -> None:
    """A worktree a node removed since run start is no longer there to bind (REQ-PIPELINE-153)."""
    outside = host["root"] / "outside-worktree"
    _git("worktree", "add", "-q", str(outside), "-b", "outside", cwd=host["checkout"])
    grants = tuple(grants_for_declaration(host["workspace"]).values())
    recorded_worktrees = grants[0].worktrees
    assert recorded_worktrees, "the worktree present at run start must be recorded"
    _git("worktree", "remove", "--force", str(outside), cwd=host["checkout"])
    policy = _extension_policy(
        workspace_root=host["workspace"],
        exec_cwd=host["workspace"],
        run_id="repo-access-test",
        home_dir=host["root"] / "home",
        repository_grants=grants,
    )

    argv = _bind_argv(policy)

    assert not {str(worktree) for worktree in recorded_worktrees} & set(argv)


def test_granted_directories_reach_the_claude_session_as_add_dir_only(
    host: dict[str, Path],
) -> None:
    grants = tuple(grants_for_declaration(host["workspace"]).values())
    flags = claude_code._granted_directory_flags(grant_bound_paths(grants[0]))

    assert flags[0:2] == ["--add-dir", str(host["checkout"])]
    assert "--disallowedTools" not in flags
    assert all(flag != "--disallowedTools" for flag in flags)


def _bind_pairs(argv: list[str]) -> set[tuple[str, str]]:
    return {
        (argv[index + 1], argv[index + 2])
        for index, token in enumerate(argv[:-2])
        if token == "--bind"
    }


def test_spelled_alias_reaches_the_sandbox_and_the_session_from_one_mapping(
    host: dict[str, Path],
) -> None:
    """A checkout a symlink spells is reached at that spelling by the sandbox binds and the session's --add-dir alike (REQ-PIPELINE-153)."""
    alias = host["root"] / "planning-alias"
    alias.symlink_to(host["checkout"], target_is_directory=True)
    _declare(host["workspace"], [{"name": "client-planning", "path": str(alias)}])
    grants = tuple(grants_for_declaration(host["workspace"]).values())
    access = RepositoryAccess(granted=grants)

    flags = claude_code._granted_directory_flags(granted_directories(access))
    session_directories = {
        flags[index + 1] for index, flag in enumerate(flags) if flag == "--add-dir"
    }
    sandbox_binds = _bind_pairs(_bind_argv(_policy(host, granted=True)))

    assert repository_binds(grants)[alias] == host["checkout"].resolve()
    assert str(alias) in session_directories
    assert (str(host["checkout"].resolve()), str(alias)) in sandbox_binds


def test_a_repository_grant_conveys_no_credential_network_or_executable(
    host: dict[str, Path], monkeypatch
) -> None:
    """Filesystem reach only: the grant alone adds no credential, network or executable (REQ-PIPELINE-153)."""
    monkeypatch.setenv("SSH_AUTH_SOCK", "/tmp/not-conveyed.sock")
    grants = tuple(grants_for_declaration(host["workspace"]).values())
    access = RepositoryAccess(granted=grants)

    conveyed = convey(
        NodeCapabilities(repositories=("client-planning",)),
        load_capability_policy(),
        repository_access=access,
    )

    assert [grant.name for grant in conveyed.repositories] == ["client-planning"]
    assert conveyed.credentials == {}
    assert conveyed.network is False
    assert conveyed.executables == {}
    assert conveyed.publish_branch is None


def test_a_named_repository_without_a_resolved_access_is_withheld_not_dropped() -> None:
    """A node that names a repository with no resolved access is told so, never silently left without it."""
    conveyed = convey(
        NodeCapabilities(repositories=("client-planning",)),
        load_capability_policy(),
    )

    assert conveyed.repositories == ()
    assert "repository client-planning (not resolved for this execution)" in conveyed.withheld


# --- pack gating on the conveyed capabilities ---------------------------------------


def _pack_grant_db(path: Path, grants: list[tuple[str, str]]) -> Path:
    connection = sqlite3.connect(path)
    connection.execute(
        "CREATE TABLE pack_capability_grants (capability TEXT NOT NULL, pack TEXT NOT NULL)"
    )
    connection.executemany("INSERT INTO pack_capability_grants VALUES (?, ?)", grants)
    connection.commit()
    connection.close()
    return path


def _repository_pipeline(workspace: Path) -> Path:
    nodes = {
        "begin": {"type": "start", "run_lane": "main"},
        "write": {
            "type": "script",
            "script": "true",
            "capabilities": {"repositories": ["client-planning"]},
        },
    }
    path = workspace / "pipeline.yaml"
    path.write_text(yaml.safe_dump({"pipeline": {"id": "repo-flow", "nodes": nodes}}))
    return path


def _write_node(
    monkeypatch, workspace: Path, pack: str | None, db_path: Path | None
) -> tuple[PipelineNode, RepositoryAccess | None]:
    """The ``write`` node of the pipeline and the access startup resolved for it."""
    path = _repository_pipeline(workspace)
    monkeypatch.setattr(repository_binding, "pack_of_pipeline_path", lambda _root, _path: pack)
    config = engine.validate_pipeline_startup(
        workspace, path, db_path=db_path, run_config=RunConfigContext()
    )
    write = next(node for node in config.nodes if node.id == "write")
    return write, config.repository_access.get(write.id)


def test_project_pipeline_needs_only_the_node_declaration(
    host: dict[str, Path], monkeypatch
) -> None:
    node, access = _write_node(monkeypatch, host["workspace"], pack=None, db_path=None)

    assert [grant.name for grant in access.granted] == ["client-planning"]
    assert access.withheld == ()


def test_pack_pipeline_without_the_pack_grant_is_withheld_and_reported(
    host: dict[str, Path], monkeypatch
) -> None:
    db_path = _pack_grant_db(host["root"] / "state.db", [])
    node, access = _write_node(
        monkeypatch, host["workspace"], pack="artalized/reference", db_path=db_path
    )

    assert access.granted == ()
    conveyed = convey(
        node.capabilities,
        load_capability_policy(),
        workspace_root=host["workspace"],
        repository_access=access,
    )
    assert conveyed.repositories == ()
    assert any("client-planning" in entry for entry in conveyed.withheld)


def test_pack_pipeline_with_the_pack_grant_is_conveyed(host: dict[str, Path], monkeypatch) -> None:
    db_path = _pack_grant_db(host["root"] / "state.db", [("repositories", "artalized/reference")])
    node, access = _write_node(
        monkeypatch, host["workspace"], pack="artalized/reference", db_path=db_path
    )

    assert [grant.name for grant in access.granted] == ["client-planning"]


def test_pack_pipeline_refuses_without_a_state_database(host: dict[str, Path], monkeypatch) -> None:
    node, access = _write_node(
        monkeypatch, host["workspace"], pack="artalized/reference", db_path=None
    )

    assert access.granted == ()
    assert access.withheld


# --- linked instruction and context files (REQ-PIPELINE-153, AC-005) ----------------


def _linked_workspace(host: dict[str, Path]) -> Path:
    """A workspace whose ``requirements/`` and memory files link into the granted checkout."""
    checkout = host["checkout"]
    (checkout / "prd.md").write_text("---\ntitle: prd\n---\nthe product\n", encoding="utf-8")
    (checkout / "notes.md").write_text("optional notes\n", encoding="utf-8")
    (checkout / "CLAUDE.md").write_text("project memory\n", encoding="utf-8")
    rules = checkout / ".claude" / "rules"
    rules.mkdir(parents=True)
    (rules / "style.md").write_text("style rule\n", encoding="utf-8")
    workspace = host["workspace"]
    (workspace / "requirements").mkdir()
    (workspace / "requirements" / "prd.md").symlink_to(checkout / "prd.md")
    (workspace / "optional.md").symlink_to(checkout / "notes.md")
    (workspace / "CLAUDE.md").symlink_to(checkout / "CLAUDE.md")
    (workspace / ".claude").mkdir()
    (workspace / ".claude" / "rules").symlink_to(rules, target_is_directory=True)
    return workspace


def _granted_roots(host: dict[str, Path], *, granted: bool) -> tuple[Path, ...]:
    if not granted:
        return ()
    grants = tuple(grants_for_declaration(host["workspace"]).values())
    return granted_readable_roots(RepositoryAccess(granted=grants))


def test_instruction_file_linked_into_a_granted_repository_is_accepted_and_rendered(
    host: dict[str, Path],
) -> None:
    workspace = _linked_workspace(host)
    roots = _granted_roots(host, granted=True)

    paths = resolve_instruction_files(
        ("requirements/prd.md",), ReachScope.for_workspace(workspace, roots)
    )
    rendered = render_instruction_files(paths, workspace)

    assert paths == (workspace / "requirements" / "prd.md",)
    assert "# requirements/prd.md" in rendered
    assert "the product" in rendered


def test_optional_and_preset_files_linked_into_a_granted_repository_are_loaded(
    host: dict[str, Path],
) -> None:
    workspace = _linked_workspace(host)
    roots = _granted_roots(host, granted=True)

    optional = resolve_optional_instruction_files(
        ("optional.md",), ReachScope.for_workspace(workspace, roots)
    )
    context = resolve_agent_context_files(
        ("project_memory", "rules"), (), ReachScope.for_workspace(workspace, roots)
    )

    assert [path.name for source in optional for path in source.files] == ["optional.md"]
    loaded = {file.path.relative_to(workspace).as_posix() for file in context.files}
    assert "CLAUDE.md" in loaded
    assert ".claude/rules/style.md" in loaded


def test_ungranted_node_is_refused_the_linked_instruction_file_naming_file_and_target(
    host: dict[str, Path],
) -> None:
    workspace = _linked_workspace(host)

    with pytest.raises(AgentContextError) as refused:
        resolve_instruction_files(("requirements/prd.md",), ReachScope.for_workspace(workspace, ()))

    assert "requirements/prd.md" in str(refused.value)
    assert str((host["checkout"] / "prd.md").resolve()) in str(refused.value)
