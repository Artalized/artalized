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

"""REQ-PIPELINE-153: the project's declared repositories and the ``repositories`` capability key."""

import json
import sqlite3
import subprocess
from pathlib import Path

import pytest
import yaml

from artalized_pipeline import engine, repository_binding
from artalized_pipeline.config_sources import (
    ConfigSourcesError,
    RunConfigContext,
    parse_config_sources,
    read_source_snapshot,
)
from artalized_pipeline.engine import (
    PipelineStartupError,
    _record_resolved_config,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.node_capabilities import (
    CAPABILITY_REPOSITORIES,
    CapabilityDeclarationError,
    NodeCapabilities,
    parse_node_capabilities,
)
from artalized_pipeline.repositories import (
    RepositoryDeclarationError,
    load_repository_declaration,
)
from artalized_pipeline.repository_binding import (
    RunRepositories,
    resolve_repository_grants,
    snapshot_declaration_at_run_start,
)
from artalized_pipeline.repository_types import ReachScope
from artalized_pipeline.watchdog_repair import REPAIR_INPUT_NAMES


def _git_checkout(path: Path) -> Path:
    path.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", str(path)], check=True)
    return path


def _declare(workspace: Path, entries: object) -> Path:
    config = workspace / ".artalized"
    config.mkdir(parents=True, exist_ok=True)
    (config / "repositories.json").write_text(json.dumps({"repositories": entries}))
    return config


# --- the capability key -------------------------------------------------------


def test_repositories_key_parses_to_declared_names_in_order_without_duplicates() -> None:
    caps = parse_node_capabilities(
        "writer", {"repositories": ["client-planning", "other", "client-planning"]}
    )
    assert caps == NodeCapabilities(repositories=("client-planning", "other"))


def test_repositories_key_is_the_declarable_name() -> None:
    assert CAPABILITY_REPOSITORIES == "repositories"


def test_repositories_key_rejects_a_non_list() -> None:
    with pytest.raises(
        CapabilityDeclarationError, match="capabilities.repositories must be a list"
    ):
        parse_node_capabilities("writer", {"repositories": "client-planning"})


def test_repositories_key_rejects_an_empty_name() -> None:
    with pytest.raises(CapabilityDeclarationError, match="non-empty strings"):
        parse_node_capabilities("writer", {"repositories": [" "]})


def test_repositories_alone_is_a_real_request() -> None:
    assert bool(NodeCapabilities(repositories=("client-planning",)))
    assert not bool(NodeCapabilities())


# --- the declaration file -----------------------------------------------------


def test_no_declaration_file_declares_nothing(tmp_path: Path) -> None:
    assert load_repository_declaration(tmp_path) == {}


def test_in_tree_declaration_loads_name_and_checkout(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    other = _git_checkout(tmp_path / "planning")
    _declare(workspace, [{"name": "client-planning", "path": str(other)}])

    declared = load_repository_declaration(workspace)

    assert set(declared) == {"client-planning"}
    assert declared["client-planning"].path == other.resolve()
    assert declared["client-planning"].declared_path == str(other)


def test_tilde_path_expands_to_the_home_directory(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "home"
    _git_checkout(home / "planning")
    monkeypatch.setenv("HOME", str(home))
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _declare(workspace, [{"name": "planning", "path": "~/planning"}])

    assert load_repository_declaration(workspace)["planning"].path == (home / "planning").resolve()


def test_external_config_root_declaration_is_read(tmp_path: Path) -> None:
    from artalized_pipeline.config_root import bind_config_root, unbind_config_root

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    external = tmp_path / "external-config"
    external.mkdir()
    other = _git_checkout(tmp_path / "planning")
    (external / "repositories.json").write_text(
        json.dumps({"repositories": [{"name": "planning", "path": str(other)}]})
    )
    bind_config_root(workspace, external)
    try:
        assert set(load_repository_declaration(workspace)) == {"planning"}
    finally:
        unbind_config_root(workspace)


def test_relative_path_is_refused(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _declare(workspace, [{"name": "planning", "path": "planning"}])
    with pytest.raises(RepositoryDeclarationError, match="absolute or '~'-prefixed"):
        load_repository_declaration(workspace)


def test_duplicate_name_is_refused(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    other = _git_checkout(tmp_path / "planning")
    _declare(
        workspace,
        [{"name": "planning", "path": str(other)}, {"name": "planning", "path": str(other)}],
    )
    with pytest.raises(RepositoryDeclarationError, match="declared more than once"):
        load_repository_declaration(workspace)


def test_malformed_json_is_refused(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    (workspace / ".artalized").mkdir(parents=True)
    (workspace / ".artalized" / "repositories.json").write_text("{not json")
    with pytest.raises(RepositoryDeclarationError, match="not valid JSON"):
        load_repository_declaration(workspace)


def test_path_that_is_not_a_git_checkout_is_refused_naming_repository_and_path(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    plain = tmp_path / "plain"
    plain.mkdir()
    _declare(workspace, [{"name": "planning", "path": str(plain)}])
    with pytest.raises(RepositoryDeclarationError) as excinfo:
        load_repository_declaration(workspace)
    assert "planning" in str(excinfo.value)
    assert str(plain) in str(excinfo.value)


def test_checkout_that_contains_the_workspace_is_refused(tmp_path: Path) -> None:
    outer = _git_checkout(tmp_path / "outer")
    workspace = outer / "workspace"
    workspace.mkdir()
    _declare(workspace, [{"name": "outer", "path": str(outer)}])
    with pytest.raises(RepositoryDeclarationError, match="overlaps the workspace"):
        load_repository_declaration(workspace)


def test_checkout_inside_the_workspace_is_refused(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    inner = _git_checkout(workspace / "nested")
    _declare(workspace, [{"name": "nested", "path": str(inner)}])
    with pytest.raises(RepositoryDeclarationError, match="overlaps the workspace"):
        load_repository_declaration(workspace)


def test_gitfile_checkout_is_accepted_only_when_it_points_back(tmp_path: Path) -> None:
    """A linked worktree's ``.git`` file is accepted only with a back-link from its git dir."""
    main = _git_checkout(tmp_path / "main")
    subprocess.run(
        [
            "git",
            "-C",
            str(main),
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "--allow-empty",
            "-q",
            "-m",
            "init",
        ],
        check=True,
    )
    worktree = tmp_path / "wt"
    subprocess.run(["git", "-C", str(main), "worktree", "add", "-q", str(worktree)], check=True)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _declare(workspace, [{"name": "wt", "path": str(worktree)}])
    assert set(load_repository_declaration(workspace)) == {"wt"}

    # Rewritten metadata: the worktree's git dir no longer points back at it.
    gitdir = main / ".git" / "worktrees" / "wt" / "gitdir"
    gitdir.write_text(str(tmp_path / "elsewhere" / ".git") + "\n")
    with pytest.raises(RepositoryDeclarationError, match="not a git checkout"):
        load_repository_declaration(workspace)


# --- where the key may be declared --------------------------------------------


def test_script_and_agent_nodes_may_declare_repositories() -> None:
    from artalized_pipeline.engine import _parse_node, _validate_node_capabilities

    for node_spec in (
        {"type": "script", "script": "true", "capabilities": {"repositories": ["planning"]}},
        {"type": "agent", "contract": "x", "capabilities": {"repositories": ["planning"]}},
    ):
        errors: list[str] = []
        _validate_node_capabilities(_parse_node("writer", node_spec), errors)
        assert errors == []


def test_other_node_types_refuse_repositories() -> None:
    from artalized_pipeline.engine import _parse_node, _validate_node_capabilities

    node = _parse_node(
        "gate",
        {"type": "agent_router", "contract": "x", "capabilities": {"repositories": ["planning"]}},
    )
    errors: list[str] = []
    _validate_node_capabilities(node, errors)
    assert errors and "'capabilities' is only declarable" in errors[0]


def test_state_probe_refuses_repositories() -> None:
    from artalized_pipeline.engine import PipelineStartupError, _parse_state_probe

    with pytest.raises(PipelineStartupError, match="repositories"):
        _parse_state_probe(
            "watched", {"command": "true", "capabilities": {"repositories": ["planning"]}}
        )


# --- startup: the run's declaration and each node's grant (REQ-PIPELINE-153) --------


def _repository_pipeline(workspace: Path, requested: list[str] | None) -> Path:
    """A project pipeline whose one script node requests *requested* repositories (none when ``None``)."""
    script_node: dict = {"type": "script", "script": "true"}
    if requested is not None:
        script_node["capabilities"] = {"repositories": requested}
    nodes = {"begin": {"type": "start", "run_lane": "main"}, "write": script_node}
    path = workspace / "pipeline.yaml"
    workspace.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump({"pipeline": {"id": "repo-flow", "nodes": nodes}}))
    return path


def test_undeclared_repository_is_refused_at_startup_naming_node_and_repository(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "ws"
    _declare(workspace, [{"name": "client-planning", "path": str(_git_checkout(tmp_path / "p"))}])
    path = _repository_pipeline(workspace, ["other-repo"])

    with pytest.raises(PipelineStartupError) as refused:
        validate_pipeline_startup(workspace, path)

    assert "'write'" in str(refused.value)
    assert "other-repo" in str(refused.value)


def test_declared_repository_is_granted_to_the_node_that_names_it(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    checkout = _git_checkout(tmp_path / "planning")
    _declare(workspace, [{"name": "client-planning", "path": str(checkout)}])
    path = _repository_pipeline(workspace, ["client-planning"])

    config = validate_pipeline_startup(workspace, path)

    node = next(candidate for candidate in config.nodes if candidate.id == "write")
    access = config.repository_access.get(node.id)
    assert access is not None
    assert [grant.name for grant in access.granted] == ["client-planning"]
    assert access.granted[0].checkout == checkout.resolve()


def test_declared_path_that_is_not_a_checkout_is_refused_naming_repository_and_path(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "ws"
    plain = tmp_path / "plain"
    plain.mkdir()
    _declare(workspace, [{"name": "client-planning", "path": str(plain)}])
    path = _repository_pipeline(workspace, ["client-planning"])

    with pytest.raises(PipelineStartupError) as refused:
        validate_pipeline_startup(workspace, path, run_config=RunConfigContext())

    assert "client-planning" in str(refused.value)
    assert str(plain.resolve()) in str(refused.value)


def test_stale_declaration_does_not_stop_a_pipeline_that_names_no_repository(
    tmp_path: Path,
) -> None:
    """A declaration pointing at a missing path refuses only the pipelines that name it (REQ-PIPELINE-153)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [{"name": "client-planning", "path": str(tmp_path / "gone")}])
    path = _repository_pipeline(workspace, None)
    repositories = RunRepositories()

    config = validate_pipeline_startup(workspace, path, repositories=repositories)

    assert repositories.new is None
    assert all(node.id not in config.repository_access for node in config.nodes)


def test_stale_declaration_refuses_a_pipeline_that_names_the_repository(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    _declare(workspace, [{"name": "client-planning", "path": str(tmp_path / "gone")}])
    path = _repository_pipeline(workspace, ["client-planning"])

    with pytest.raises(PipelineStartupError) as refused:
        validate_pipeline_startup(workspace, path)

    assert "is not a git checkout" in str(refused.value)


def test_startup_validation_of_a_run_records_the_declaration_it_first_reads(tmp_path: Path) -> None:
    """The first startup validation that names a repository takes the run's snapshot (REQ-PIPELINE-153)."""
    workspace = tmp_path / "ws"
    checkout = _git_checkout(tmp_path / "planning")
    _declare(workspace, [{"name": "client-planning", "path": str(checkout)}])
    path = _repository_pipeline(workspace, ["client-planning"])
    repositories = RunRepositories()

    config = validate_pipeline_startup(workspace, path, repositories=repositories)

    assert repositories.new is not None
    assert set(repositories.new) == {"client-planning"}
    node = next(candidate for candidate in config.nodes if candidate.id == "write")
    access = config.repository_access.get(node.id)
    assert access is not None
    assert [grant.name for grant in access.granted] == ["client-planning"]


def test_declaration_read_at_run_start_is_not_widened_by_a_later_edit(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    first = _git_checkout(tmp_path / "planning")
    elsewhere = _git_checkout(tmp_path / "elsewhere")
    _declare(workspace, [{"name": "client-planning", "path": str(first)}])
    path = _repository_pipeline(workspace, ["client-planning"])
    run_start = RunRepositories()
    snapshot_declaration_at_run_start(workspace, run_start)
    recorded_at_start = run_start.new

    _declare(workspace, [{"name": "client-planning", "path": str(elsewhere)}])
    config = validate_pipeline_startup(
        workspace,
        path,
        repositories=RunRepositories(recorded=recorded_at_start),
    )

    node = next(candidate for candidate in config.nodes if candidate.id == "write")
    access = config.repository_access.get(node.id)
    assert access is not None
    assert access.granted[0].checkout == first.resolve()


def test_resolving_grants_reads_the_declaration_without_writing_the_run_context(
    tmp_path: Path,
) -> None:
    """Grant resolution is a pure reading: it leaves the run's snapshot slot untouched (REQ-PIPELINE-153)."""
    workspace = tmp_path / "ws"
    checkout = _git_checkout(tmp_path / "planning")
    _declare(workspace, [{"name": "client-planning", "path": str(checkout)}])
    repositories = RunRepositories()

    grants = resolve_repository_grants(workspace, repositories)

    assert set(grants) == {"client-planning"}
    assert repositories.new is None


def _raw_resolved_config(db_path: Path, run_id: str) -> str | None:
    connection = sqlite3.connect(db_path)
    try:
        row = connection.execute(
            "SELECT resolved_config FROM runs WHERE id = ?", (run_id,)
        ).fetchone()
    finally:
        connection.close()
    return row[0]


def _run_row(store: IdentityStore) -> str:
    branch = store.get_or_create_branch("repo-flow", "main")
    run = store.create_run(
        pipeline_id="repo-flow", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
    )
    return run["id"]


def test_run_that_declares_no_repositories_and_no_settings_writes_nothing_to_its_run_row(
    tmp_path: Path,
) -> None:
    """A run with no declaration, settings or budgets leaves ``runs.resolved_config`` unchanged (REQ-PIPELINE-153)."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    path = _repository_pipeline(workspace, None)
    store = IdentityStore(tmp_path / "identity.db")
    run_id = _run_row(store)
    repositories = RunRepositories()
    config = validate_pipeline_startup(workspace, path, repositories=repositories)
    assert repositories.new is None
    before = _raw_resolved_config(tmp_path / "identity.db", run_id)

    _record_resolved_config(config, workspace, run_id, store, RunConfigContext(), repositories)

    assert _raw_resolved_config(tmp_path / "identity.db", run_id) == before


def test_run_that_declares_a_repository_records_its_declaration_on_the_run_row(
    tmp_path: Path,
) -> None:
    """The positive control for the gate above: a non-empty declaration is recorded (REQ-PIPELINE-153)."""
    workspace = tmp_path / "ws"
    checkout = _git_checkout(tmp_path / "planning")
    _declare(workspace, [{"name": "client-planning", "path": str(checkout)}])
    path = _repository_pipeline(workspace, None)
    store = IdentityStore(tmp_path / "identity.db")
    run_id = _run_row(store)
    repositories = RunRepositories()
    snapshot_declaration_at_run_start(workspace, repositories)
    config = validate_pipeline_startup(workspace, path, repositories=repositories)

    _record_resolved_config(config, workspace, run_id, store, RunConfigContext(), repositories)

    recorded = json.loads(_raw_resolved_config(tmp_path / "identity.db", run_id) or "{}")
    assert set(recorded["repositories"]) == {"client-planning"}


def test_run_whose_declaration_is_empty_records_the_empty_snapshot_for_a_resume(
    tmp_path: Path,
) -> None:
    """An empty snapshot taken at run start is recorded as ``{}``, never left absent (REQ-PIPELINE-153, AC-002)."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    path = _repository_pipeline(workspace, None)
    store = IdentityStore(tmp_path / "identity.db")
    run_id = _run_row(store)
    repositories = RunRepositories()
    snapshot_declaration_at_run_start(workspace, repositories)
    config = validate_pipeline_startup(workspace, path, repositories=repositories)

    _record_resolved_config(config, workspace, run_id, store, RunConfigContext(), repositories)

    assert store.get_run_config_record(run_id)["repositories"] == {}


# --- a declaration refused at run start, recorded on the run (REQ-PIPELINE-156) -


def test_recorded_refusal_round_trips_through_the_run_row_and_is_never_cleared(
    tmp_path: Path,
) -> None:
    """A refusal taken at run start is recorded once; a later record neither replaces nor clears it."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    path = _repository_pipeline(workspace, None)
    store = IdentityStore(tmp_path / "identity.db")
    run_id = _run_row(store)
    config = validate_pipeline_startup(workspace, path, repositories=RunRepositories())

    _record_resolved_config(
        config,
        workspace,
        run_id,
        store,
        RunConfigContext(),
        RunRepositories(refused="first reason"),
    )
    _record_resolved_config(
        config,
        workspace,
        run_id,
        store,
        RunConfigContext(),
        RunRepositories(refused="second reason"),
    )
    _record_resolved_config(config, workspace, run_id, store, RunConfigContext(), RunRepositories())

    assert store.get_run_config_record(run_id)["repositories_refused"] == "first reason"
    assert engine._run_config_record(store, run_id)["repositories_refused"] == "first reason"


def test_run_row_without_a_refusal_reports_none(tmp_path: Path) -> None:
    store = IdentityStore(tmp_path / "identity.db")
    run_id = _run_row(store)

    assert store.get_run_config_record(run_id)["repositories_refused"] is None
    assert engine._run_config_record(store, run_id)["repositories_refused"] is None


def test_recorded_refusal_refuses_a_pipeline_naming_a_repository_without_reading_the_declaration(
    tmp_path: Path,
) -> None:
    """A valid declaration written after the refusal was recorded does not turn the refusal into a grant."""
    workspace = tmp_path / "ws"
    _declare(workspace, [{"name": "client-planning", "path": str(_git_checkout(tmp_path / "p"))}])
    path = _repository_pipeline(workspace, ["client-planning"])
    repositories = RunRepositories(refused="repositories.json is not valid JSON")

    with pytest.raises(PipelineStartupError, match="not valid JSON"):
        validate_pipeline_startup(workspace, path, repositories=repositories)
    assert repositories.new is None


def test_recorded_refusal_does_not_refuse_a_pipeline_naming_no_repository(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    path = _repository_pipeline(workspace, None)

    config = validate_pipeline_startup(
        workspace, path, repositories=RunRepositories(refused="repositories.json is not valid JSON")
    )

    assert config.repository_access == {}


def test_snapshot_at_run_start_reads_nothing_once_a_refusal_is_recorded(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    _declare(workspace, [{"name": "client-planning", "path": str(_git_checkout(tmp_path / "p"))}])
    repositories = RunRepositories(refused="repositories.json is not valid JSON")

    snapshot_declaration_at_run_start(workspace, repositories)

    assert repositories.new is None


# --- declared configuration files linked into a repository (REQ-PIPELINE-153, AC-005) --


_LINKED_SETTINGS = {"files": ["settings/tool.json"], "settings": {"mode": {"key": "mode"}}}


def _linked_settings_workspace(tmp_path: Path, target: Path) -> tuple[Path, object]:
    workspace = tmp_path / "ws"
    (workspace / "settings").mkdir(parents=True)
    (workspace / "settings" / "tool.json").symlink_to(target)
    return workspace, parse_config_sources({"config_sources": _LINKED_SETTINGS}, "demo")


def test_declared_configuration_file_linked_into_a_granted_repository_is_read(
    tmp_path: Path,
) -> None:
    checkout = _git_checkout(tmp_path / "planning")
    target = checkout / "tool.json"
    target.write_text(json.dumps({"mode": "granted"}), encoding="utf-8")
    workspace, sources = _linked_settings_workspace(tmp_path, target)

    snapshot = read_source_snapshot(
        ReachScope.for_workspace(workspace, (checkout.resolve(),)), sources
    )

    assert snapshot.values == {"mode": "granted"}


def test_declared_configuration_file_linked_into_an_ungranted_repository_is_refused_with_its_target(
    tmp_path: Path,
) -> None:
    checkout = _git_checkout(tmp_path / "planning")
    target = checkout / "tool.json"
    target.write_text(json.dumps({"mode": "x"}), encoding="utf-8")
    workspace, sources = _linked_settings_workspace(tmp_path, target)

    with pytest.raises(ConfigSourcesError) as refused:
        read_source_snapshot(ReachScope.for_workspace(workspace), sources)

    assert "settings/tool.json" in str(refused.value)
    assert str(target.resolve()) in str(refused.value)


def test_declared_configuration_file_linked_to_an_undeclared_location_stays_refused(
    tmp_path: Path,
) -> None:
    checkout = _git_checkout(tmp_path / "planning")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    target = elsewhere / "tool.json"
    target.write_text(json.dumps({"mode": "x"}), encoding="utf-8")
    workspace, sources = _linked_settings_workspace(tmp_path, target)

    with pytest.raises(ConfigSourcesError, match="resolves outside the workspace"):
        read_source_snapshot(ReachScope.for_workspace(workspace, (checkout.resolve(),)), sources)


def _repository_script_node(requested: list[str]) -> dict:
    return {"type": "script", "script": "true", "capabilities": {"repositories": requested}}


def _write_pipeline_file(path: Path, nodes: dict, **extra: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump({"pipeline": {"id": path.stem, "nodes": nodes, **extra}}))
    return path


def test_parent_and_nested_pipeline_naming_a_repository_read_the_declaration_once(
    tmp_path: Path, monkeypatch
) -> None:
    """One startup walk reads the declaration once, even when a nested pipeline names a repository too (REQ-PIPELINE-153, AC-002)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [{"name": "client-planning", "path": str(_git_checkout(tmp_path / "p"))}])
    _write_pipeline_file(
        workspace / ".artalized" / "pipelines" / "inner.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "write": _repository_script_node(["client-planning"]),
        },
    )
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "write": _repository_script_node(["client-planning"]),
            "call": {"type": "pipeline", "pipeline": "inner"},
        },
    )
    reads: list[Path] = []
    real_snapshot = repository_binding.declaration_snapshot

    def counting_snapshot(root: Path):
        reads.append(root)
        return real_snapshot(root)

    monkeypatch.setattr(repository_binding, "declaration_snapshot", counting_snapshot)
    repositories = RunRepositories()
    validate_pipeline_startup(workspace, parent, repositories=repositories)

    assert len(reads) == 1
    assert set(repositories.new or {}) == {"client-planning"}


def test_watchdog_repair_naming_a_repository_takes_the_snapshot_at_run_start(
    tmp_path: Path,
) -> None:
    """A parent naming no repository still snapshots at start when its repair pipeline names one, so an earlier node cannot widen the repair's grant (REQ-PIPELINE-153, AC-002)."""
    workspace = tmp_path / "ws"
    first = _git_checkout(tmp_path / "planning")
    elsewhere = _git_checkout(tmp_path / "elsewhere")
    _declare(workspace, [{"name": "client-planning", "path": str(first)}])
    repair_inputs = {
        name: {"type": "text", "label": name, "source": "external"} for name in REPAIR_INPUT_NAMES
    }
    repair = _write_pipeline_file(
        workspace / ".artalized" / "pipelines" / "repair.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "write": _repository_script_node(["client-planning"]),
        },
        inputs=repair_inputs,
    )
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "flaky": {"type": "script", "script": "true"},
        },
        watchdog={"pipeline": "repair", "max_attempts": 1},
    )
    repositories = RunRepositories()
    validate_pipeline_startup(workspace, parent, repositories=repositories)
    snapshot_at_start = repositories.new

    _declare(workspace, [{"name": "client-planning", "path": str(elsewhere)}])
    config = validate_pipeline_startup(
        workspace, repair, repositories=RunRepositories(recorded=snapshot_at_start)
    )

    assert snapshot_at_start is not None
    node = next(candidate for candidate in config.nodes if candidate.id == "write")
    assert config.repository_access[node.id].granted[0].checkout == first.resolve()


def test_watchdog_repair_with_a_stale_declaration_does_not_refuse_a_parent_naming_no_repository(
    tmp_path: Path,
) -> None:
    """A parent naming no repository starts even when its repair's declaration is malformed; the repair run refuses itself (REQ-PIPELINE-153, AMD-001)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    (workspace / ".artalized" / "repositories.json").write_text("{not json", encoding="utf-8")
    repair_inputs = {
        name: {"type": "text", "label": name, "source": "external"} for name in REPAIR_INPUT_NAMES
    }
    repair = _write_pipeline_file(
        workspace / ".artalized" / "pipelines" / "repair.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "write": _repository_script_node(["client-planning"]),
        },
        inputs=repair_inputs,
    )
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "flaky": {"type": "script", "script": "true"},
        },
        watchdog={"pipeline": "repair", "max_attempts": 1},
    )

    config = validate_pipeline_startup(workspace, parent, repositories=RunRepositories())
    with pytest.raises(PipelineStartupError, match="not valid JSON"):
        validate_pipeline_startup(workspace, repair, repositories=RunRepositories())

    assert config.repository_access == {}


def test_static_validation_without_a_run_record_never_loads_the_watchdog_repair_pipeline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A static validation with no run record takes no repair-tree snapshot, so it loads no repair pipeline for one; a run with a record does (REQ-PIPELINE-156, AC-003)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    repair = _write_pipeline_file(
        workspace / ".artalized" / "pipelines" / "repair.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "write": {"type": "script", "script": "true"},
        },
        inputs={
            name: {"type": "text", "label": name, "source": "external"}
            for name in REPAIR_INPUT_NAMES
        },
    )
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "flaky": {"type": "script", "script": "true"},
        },
        watchdog={"pipeline": "repair", "max_attempts": 1},
    )
    handed: list[list[str]] = []
    original_snapshot = engine.snapshot_repair_tree_declaration

    def recording_snapshot(
        configs: list, undetermined: bool, root: Path, run_repositories: RunRepositories
    ) -> None:
        handed.append([config.id for config in configs])
        original_snapshot(configs, undetermined, root, run_repositories)

    monkeypatch.setattr(engine, "snapshot_repair_tree_declaration", recording_snapshot)

    validate_pipeline_startup(workspace, parent, repositories=None)
    assert handed == []
    validate_pipeline_startup(workspace, parent, repositories=RunRepositories())
    assert handed == [[repair.stem]]


# --- one load per distinct watchdog repair pipeline (REQ-PIPELINE-156, AC-004) --


def _repair_inputs() -> dict[str, dict[str, str]]:
    return {
        name: {"type": "text", "label": name, "source": "external"} for name in REPAIR_INPUT_NAMES
    }


def _parent_with_watchdog(workspace: Path, repair_name: str) -> Path:
    return _write_pipeline_file(
        workspace / "pipeline.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "flaky": {"type": "script", "script": "true"},
        },
        watchdog={"pipeline": repair_name, "max_attempts": 1},
    )


def test_startup_validation_loads_the_watchdog_repair_pipeline_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The watchdog checks and the declaration snapshot share one load of the repair pipeline (REQ-PIPELINE-156, AC-004)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    repair = _write_pipeline_file(
        workspace / ".artalized" / "pipelines" / "repair.yaml",
        {
            "begin": {"type": "start", "run_lane": "main"},
            "write": {"type": "script", "script": "true"},
        },
        inputs=_repair_inputs(),
    )
    parent = _parent_with_watchdog(workspace, "repair")
    loads: list[Path] = []
    real_load = engine.load_pipeline_config

    def counting_load(path: Path, *args: object, **kwargs: object) -> object:
        loads.append(Path(path).resolve())
        return real_load(path, *args, **kwargs)

    monkeypatch.setattr(engine, "load_pipeline_config", counting_load)

    validate_pipeline_startup(workspace, parent, repositories=RunRepositories())

    assert loads.count(repair.resolve()) == 1


def test_watchdog_repair_pipeline_that_cannot_be_loaded_is_still_a_startup_error(
    tmp_path: Path,
) -> None:
    """A repair pipeline that does not load is reported by name, with or without a run record (REQ-PIPELINE-156, AC-004)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    repair = workspace / ".artalized" / "pipelines" / "repair.yaml"
    repair.parent.mkdir(parents=True, exist_ok=True)
    repair.write_text("pipeline: {id: repair, nodes: [not, a, mapping", encoding="utf-8")
    parent = _parent_with_watchdog(workspace, "repair")

    for repositories in (None, RunRepositories()):
        with pytest.raises(
            PipelineStartupError, match="watchdog: repair pipeline 'repair' cannot be loaded"
        ):
            validate_pipeline_startup(workspace, parent, repositories=repositories)


def test_watchdog_repair_pipeline_that_does_not_resolve_is_still_a_startup_error(
    tmp_path: Path,
) -> None:
    """An unknown repair pipeline name keeps its 'not found' startup error (REQ-PIPELINE-156, AC-004)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    parent = _parent_with_watchdog(workspace, "missing-repair")

    with pytest.raises(
        PipelineStartupError, match="watchdog: repair pipeline 'missing-repair' not found"
    ):
        validate_pipeline_startup(workspace, parent, repositories=RunRepositories())


# --- the repair trees a run can reach (REQ-PIPELINE-156, AC-001..AC-003) -------


def _start_only() -> dict[str, dict[str, str]]:
    return {"begin": {"type": "start", "run_lane": "main"}}


def _named_pipeline(workspace: Path, name: str, nodes: dict, **extra: object) -> Path:
    return _write_pipeline_file(
        workspace / ".artalized" / "pipelines" / f"{name}.yaml", nodes, **extra
    )


def _calls(name: str) -> dict:
    return {"type": "pipeline", "pipeline": name}


def _bind_outside_a_pack(workspace: Path, name: str) -> None:
    """A watchdog makes a pipeline need a binding, which a pipeline outside a pack declares itself."""
    bindings = workspace / ".artalized" / "bindings"
    bindings.mkdir(parents=True, exist_ok=True)
    (bindings / f"{name}.default.binding.yaml").write_text(
        yaml.safe_dump(
            {"binding": {"pipeline": name, "profile": "default", "ai_tool": "noop", "resolve": {}}}
        )
    )


def _snapshot_then_widen(
    workspace: Path, parent: Path, repair_tree_pipeline: Path, first: Path, elsewhere: Path
) -> Path:
    """Start the run on *parent*, rewrite the declaration, then start *repair_tree_pipeline* under the run's record."""
    repositories = RunRepositories()
    validate_pipeline_startup(workspace, parent, repositories=repositories)
    assert repositories.new is not None, "the run took no declaration snapshot at its start"
    _declare(workspace, [{"name": "client-planning", "path": str(elsewhere)}])
    config = validate_pipeline_startup(
        workspace, repair_tree_pipeline, repositories=RunRepositories(recorded=repositories.new)
    )
    node = next(candidate for candidate in config.nodes if candidate.id == "write")
    return config.repository_access[node.id].granted[0].checkout


def test_pipeline_nested_deep_inside_the_root_repair_pipeline_takes_the_snapshot_at_run_start(
    tmp_path: Path,
) -> None:
    """Only a pipeline two levels inside the root's repair pipeline names a repository (REQ-PIPELINE-156, AC-001)."""
    workspace = tmp_path / "ws"
    first = _git_checkout(tmp_path / "planning")
    elsewhere = _git_checkout(tmp_path / "elsewhere")
    _declare(workspace, [{"name": "client-planning", "path": str(first)}])
    deepest = _named_pipeline(
        workspace,
        "deepest",
        {**_start_only(), "write": _repository_script_node(["client-planning"])},
    )
    _named_pipeline(workspace, "middle", {**_start_only(), "call": _calls("deepest")})
    _named_pipeline(
        workspace, "repair", {**_start_only(), "call": _calls("middle")}, inputs=_repair_inputs()
    )
    parent = _parent_with_watchdog(workspace, "repair")

    assert _snapshot_then_widen(workspace, parent, deepest, first, elsewhere) == first.resolve()


@pytest.mark.parametrize("named_in", ["repair", "inside-repair"])
def test_repair_pipeline_of_a_nested_pipeline_takes_the_snapshot_at_run_start(
    tmp_path: Path, named_in: str
) -> None:
    """Only a nested pipeline's repair pipeline, or a pipeline inside it, names a repository (REQ-PIPELINE-156, AC-002)."""
    workspace = tmp_path / "ws"
    first = _git_checkout(tmp_path / "planning")
    elsewhere = _git_checkout(tmp_path / "elsewhere")
    _declare(workspace, [{"name": "client-planning", "path": str(first)}])
    writer = {**_start_only(), "write": _repository_script_node(["client-planning"])}
    if named_in == "repair":
        named = _named_pipeline(workspace, "nested-repair", writer, inputs=_repair_inputs())
    else:
        named = _named_pipeline(workspace, "inside-repair", writer)
        _named_pipeline(
            workspace,
            "nested-repair",
            {**_start_only(), "call": _calls("inside-repair")},
            inputs=_repair_inputs(),
        )
    _named_pipeline(
        workspace,
        "nested",
        {**_start_only(), "flaky": {"type": "script", "script": "true"}},
        watchdog={"pipeline": "nested-repair", "max_attempts": 1},
    )
    _bind_outside_a_pack(workspace, "nested")
    _named_pipeline(workspace, "middle", {**_start_only(), "call": _calls("nested")})
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml", {**_start_only(), "call": _calls("middle")}
    )

    assert _snapshot_then_widen(workspace, parent, named, first, elsewhere) == first.resolve()


def test_malformed_declaration_only_a_repair_tree_needs_is_recorded_as_the_run_refusal(
    tmp_path: Path,
) -> None:
    """The run starts, records the refusal, and the repair-tree pipeline stays refused after the file is fixed (REQ-PIPELINE-156, AC-003)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    (workspace / ".artalized" / "repositories.json").write_text("{not json", encoding="utf-8")
    inside = _named_pipeline(
        workspace,
        "inside-repair",
        {**_start_only(), "write": _repository_script_node(["client-planning"])},
    )
    _named_pipeline(
        workspace,
        "repair",
        {**_start_only(), "call": _calls("inside-repair")},
        inputs=_repair_inputs(),
    )
    parent = _parent_with_watchdog(workspace, "repair")
    repositories = RunRepositories()

    validate_pipeline_startup(workspace, parent, repositories=repositories)
    _declare(workspace, [{"name": "client-planning", "path": str(_git_checkout(tmp_path / "p"))}])

    assert repositories.refused is not None and "not valid JSON" in repositories.refused
    with pytest.raises(PipelineStartupError, match="not valid JSON"):
        validate_pipeline_startup(
            workspace, inside, repositories=RunRepositories(refused=repositories.refused)
        )


def test_unresolved_pipeline_reference_inside_a_repair_pipeline_takes_the_snapshot(
    tmp_path: Path,
) -> None:
    """A repair-tree reference that does not resolve at startup may name a repository, so the declaration is snapshotted (REQ-PIPELINE-156, AC-003, D-8)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    _named_pipeline(
        workspace,
        "repair",
        {**_start_only(), "call": _calls("not-yet-there")},
        inputs=_repair_inputs(),
    )
    parent = _parent_with_watchdog(workspace, "repair")
    repositories = RunRepositories()

    validate_pipeline_startup(workspace, parent, repositories=repositories)

    assert repositories.new == {}


def test_run_whose_reachable_pipelines_name_no_repository_never_reads_the_declaration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every repair-tree reference resolved and none names a repository: no read (REQ-PIPELINE-156, AC-003)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    _named_pipeline(
        workspace, "inside-repair", {**_start_only(), "write": {"type": "script", "script": "true"}}
    )
    _named_pipeline(
        workspace,
        "repair",
        {**_start_only(), "call": _calls("inside-repair")},
        inputs=_repair_inputs(),
    )
    parent = _parent_with_watchdog(workspace, "repair")
    reads: list[Path] = []
    monkeypatch.setattr(
        repository_binding, "declaration_snapshot", lambda root: reads.append(root) or {}
    )

    repositories = RunRepositories()
    validate_pipeline_startup(workspace, parent, repositories=repositories)

    assert reads == []
    assert repositories.new is None and repositories.refused is None


def test_repair_pipeline_shared_by_the_root_and_a_nested_pipeline_is_loaded_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The root and a nested pipeline name the same repair pipeline, which calls a pipeline naming a repository: one load (REQ-PIPELINE-156, AC-004)."""
    workspace = tmp_path / "ws"
    _declare(
        workspace, [{"name": "client-planning", "path": str(_git_checkout(tmp_path / "planning"))}]
    )
    _named_pipeline(
        workspace,
        "inside-repair",
        {**_start_only(), "write": _repository_script_node(["client-planning"])},
    )
    repair = _named_pipeline(
        workspace,
        "repair",
        {**_start_only(), "call": _calls("inside-repair")},
        inputs=_repair_inputs(),
    )
    _named_pipeline(
        workspace,
        "nested",
        {**_start_only(), "flaky": {"type": "script", "script": "true"}},
        watchdog={"pipeline": "repair", "max_attempts": 1},
    )
    _bind_outside_a_pack(workspace, "nested")
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml",
        {**_start_only(), "call": _calls("nested")},
        watchdog={"pipeline": "repair", "max_attempts": 1},
    )
    loads: list[Path] = []
    real_load = engine.load_pipeline_config

    def counting_load(path: Path, *args: object, **kwargs: object) -> object:
        loads.append(Path(path).resolve())
        return real_load(path, *args, **kwargs)

    monkeypatch.setattr(engine, "load_pipeline_config", counting_load)
    repositories = RunRepositories()

    validate_pipeline_startup(workspace, parent, repositories=repositories)

    assert loads.count(repair.resolve()) == 1
    assert set(repositories.new or {}) == {"client-planning"}


def test_generated_nested_pipeline_whose_repair_pack_is_absent_does_not_read_the_declaration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A generated pipeline's watchdog naming a pack the workspace lacks is switched off at its own startup, so it is not undetermined (REQ-PIPELINE-156, AMD-001)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    _named_pipeline(
        workspace,
        "nested",
        {**_start_only(), "flaky": {"type": "script", "script": "true"}},
        watchdog={"pipeline": "absent-pack:node-repair", "max_attempts": 1},
        provenance={
            "generator": "tools/generate_pipeline_from_manifest.py",
            "sources": ["acme:fragments/fixture"],
            "backport_handler": "acme-ops:backport",
        },
    )
    _bind_outside_a_pack(workspace, "nested")
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml", {**_start_only(), "call": _calls("nested")}
    )
    reads: list[Path] = []
    monkeypatch.setattr(
        repository_binding, "declaration_snapshot", lambda root: reads.append(root) or {}
    )

    repositories = RunRepositories()
    validate_pipeline_startup(workspace, parent, repositories=repositories)

    assert reads == []
    assert repositories.new is None and repositories.refused is None


def test_pipeline_nested_in_two_repair_pipelines_is_loaded_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two distinct repair pipelines call the same pipeline: the repair-tree walk loads it once, through the one repair loader (REQ-PIPELINE-156, AC-004, D-3)."""
    workspace = tmp_path / "ws"
    _declare(workspace, [])
    inside = _named_pipeline(
        workspace, "inside-repair", {**_start_only(), "write": {"type": "script", "script": "true"}}
    )
    _named_pipeline(
        workspace,
        "root-repair",
        {**_start_only(), "call": _calls("inside-repair")},
        inputs=_repair_inputs(),
    )
    _named_pipeline(
        workspace,
        "nested-repair",
        {**_start_only(), "call": _calls("inside-repair")},
        inputs=_repair_inputs(),
    )
    _named_pipeline(
        workspace,
        "nested",
        {**_start_only(), "flaky": {"type": "script", "script": "true"}},
        watchdog={"pipeline": "nested-repair", "max_attempts": 1},
    )
    _bind_outside_a_pack(workspace, "nested")
    parent = _write_pipeline_file(
        workspace / "pipeline.yaml",
        {**_start_only(), "call": _calls("nested")},
        watchdog={"pipeline": "root-repair", "max_attempts": 1},
    )
    loads_during_snapshot: list[Path] = []
    in_snapshot: list[bool] = []
    real_load = engine.load_pipeline_config
    real_snapshot = engine._snapshot_repair_trees

    def counting_load(path: Path, *args: object, **kwargs: object) -> object:
        if in_snapshot:
            loads_during_snapshot.append(Path(path).resolve())
        return real_load(path, *args, **kwargs)

    def flagged_snapshot(*args: object, **kwargs: object) -> None:
        in_snapshot.append(True)
        try:
            real_snapshot(*args, **kwargs)
        finally:
            in_snapshot.pop()

    monkeypatch.setattr(engine, "load_pipeline_config", counting_load)
    monkeypatch.setattr(engine, "_snapshot_repair_trees", flagged_snapshot)

    validate_pipeline_startup(workspace, parent, repositories=RunRepositories())

    assert loads_during_snapshot.count(inside.resolve()) == 1


@pytest.mark.parametrize(
    ("damaged", "reason"),
    [
        ({"worktrees": "/repo/feature"}, "'worktrees' must be a list, not str"),
        ({"git_dir": None}, "'repo' has no field 'git_dir'"),
    ],
    ids=["worktrees-not-a-list", "field-missing"],
)
def test_a_damaged_recorded_grant_is_refused(
    tmp_path: Path, damaged: dict[str, object], reason: str
) -> None:
    """A resumed run refuses to start on a corrupt record instead of reading a narrower grant (REQ-PIPELINE-153)."""
    workspace = tmp_path / "ws"
    pipeline = _repository_pipeline(workspace, ["repo"])
    record = {"declared_path": "/repo", "checkout": "/repo", "git_dir": "/repo/.git"}
    without_worktrees = RunRepositories(recorded={"repo": record})
    assert resolve_repository_grants(workspace, without_worktrees)["repo"].worktrees == ()
    recorded = {name: value for name, value in {**record, **damaged}.items() if value is not None}

    with pytest.raises(PipelineStartupError, match="Pipeline cannot start") as refusal:
        validate_pipeline_startup(
            workspace, pipeline, repositories=RunRepositories(recorded={"repo": recorded})
        )

    assert reason in str(refusal.value)
