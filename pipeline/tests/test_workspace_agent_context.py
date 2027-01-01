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

"""REQ-PIPELINE-124 AC-005: a workspace defaults agent-context sources for its isolated pipelines."""

import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    NodeHistoryStamper,
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.models import (
    effective_agent_context_origin,
    effective_context_sources,
    effective_instruction_files,
)
from artalized_pipeline.pipeline_overlay import overlay_snapshot_scope
from tests.test_pipeline_overlay import PACK, PIPELINE, _write_overlay, _write_pack_pipeline

WORKSPACE_FILE = ".artalized/agent-context.yaml"


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_contract(root, "c.impl")
    h.write_model_mapping(root)
    return root


def _agent(**fields) -> dict:
    return {"type": "agent", "contract": "c.impl", **fields}


def _write_default(workspace: Path, document: dict | str) -> Path:
    path = workspace / WORKSPACE_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(document if isinstance(document, str) else yaml.dump(document))
    return path


def _plain_pipeline(workspace: Path, nodes: dict, ai_tool: str = "claude", **fields) -> Path:
    contracts = workspace / ".artalized" / "contracts"
    contracts.mkdir(parents=True, exist_ok=True)
    (contracts / "c.impl.json").write_text(json.dumps({"input": {}, "output": {}}))
    h.write_binding(workspace, "test-pipeline", "default", {"c.impl": "c.impl"}, ai_tool=ai_tool)
    return h.write_pipeline(workspace, h.minimal_pipeline(nodes, **fields))


def _step(config):
    return next(node for node in config.nodes if node.id == "step")


class TestInheritance:
    def test_a_pipeline_declaring_nothing_picks_up_both_workspace_fields(self, workspace):
        _write_default(workspace, {"context_sources": ["rules"], "instruction_files": ["A.md"]})
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        config = load_pipeline_config(path, workspace_root=workspace)

        assert effective_context_sources(config, _step(config)) == ("rules",)
        assert effective_instruction_files(config, _step(config)) == ("A.md",)

    def test_no_file_means_no_default(self, workspace):
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        config = load_pipeline_config(path, workspace_root=workspace)

        assert effective_context_sources(config, _step(config)) is None
        assert effective_agent_context_origin(config, _step(config)) == {}

    def test_a_duplicated_name_is_collapsed_preserving_order(self, workspace):
        _write_default(workspace, {"context_sources": ["rules", "project_memory", "rules"]})
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        config = load_pipeline_config(path, workspace_root=workspace)

        assert effective_context_sources(config, _step(config)) == ("rules", "project_memory")

    def test_the_default_lives_under_an_externally_bound_config_root(self, workspace, tmp_path):
        from artalized_pipeline.config_root import bind_config_root, unbind_config_root

        external = tmp_path / "external-config"
        (external / "nodes").mkdir(parents=True)
        bind_config_root(workspace, external)
        try:
            (external / "agent-context.yaml").write_text("context_sources: [rules]\n")
            path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")
            config = load_pipeline_config(path, workspace_root=workspace)
        finally:
            unbind_config_root(workspace)

        assert effective_context_sources(config, _step(config)) == ("rules",)


class TestPrecedence:
    def _config(self, workspace, node_fields=None, **pipeline_fields):
        _write_default(workspace, {"context_sources": ["rules"], "instruction_files": ["W.md"]})
        path = _plain_pipeline(
            workspace,
            {"step": _agent(**(node_fields or {}))},
            agent_environment="isolated",
            **pipeline_fields,
        )
        config = load_pipeline_config(path, workspace_root=workspace)
        return config, _step(config)

    def test_a_pipeline_value_beats_the_workspace_default(self, workspace):
        config, node = self._config(workspace, context_sources=["local_memory"])

        assert effective_context_sources(config, node) == ("local_memory",)
        assert effective_instruction_files(config, node) == ("W.md",)

    def test_a_node_value_beats_both(self, workspace):
        config, node = self._config(
            workspace,
            {"context_sources": ["project_memory"], "instruction_files": ["N.md"]},
            context_sources=["local_memory"],
            instruction_files=["P.md"],
        )

        assert effective_context_sources(config, node) == ("project_memory",)
        assert effective_instruction_files(config, node) == ("N.md",)

    @pytest.mark.parametrize("level", ["pipeline", "node"])
    def test_an_empty_list_wins_and_loads_none(self, workspace, level):
        node_fields = {"context_sources": []} if level == "node" else None
        pipeline_fields = {"context_sources": []} if level == "pipeline" else {}
        config, node = self._config(workspace, node_fields, **pipeline_fields)

        assert effective_context_sources(config, node) == ()
        assert effective_agent_context_origin(config, node)["context_sources"]["level"] == level

    def test_an_overlay_pipeline_entry_beats_the_workspace_default(self, workspace):
        _write_default(workspace, {"context_sources": ["rules"]})
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"context_sources": ["local_memory"]})

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        assert effective_context_sources(config, _step(config)) == ("local_memory",)

    def test_an_overlay_node_entry_beats_a_pipeline_value_and_the_workspace_default(
        self, workspace
    ):
        _write_default(workspace, {"context_sources": ["rules"]})
        pack_file = _write_pack_pipeline(
            workspace, {"step": _agent()}, context_sources=["local_memory"]
        )
        _write_overlay(workspace, {"nodes": {"step": {"context_sources": []}}})

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        assert effective_context_sources(config, _step(config)) == ()


class TestAmbientPipeline:
    def test_the_default_is_neither_applied_nor_refused(self, workspace):
        _write_default(workspace, {"context_sources": ["rules"], "instruction_files": ["none.md"]})
        path = _plain_pipeline(
            workspace,
            {"step": _agent()},
            agent_environment="ambient",
            agent_environment_reason="the node needs the project's own settings",
        )

        config = load_pipeline_config(path, workspace_root=workspace)
        validate_pipeline_startup(workspace, path)

        assert effective_context_sources(config, _step(config)) is None
        assert effective_instruction_files(config, _step(config)) is None

    def test_a_malformed_default_does_not_stop_an_ambient_pipeline(self, workspace):
        _write_default(workspace, "- not\n- a mapping\n")
        path = _plain_pipeline(
            workspace,
            {"step": _agent()},
            agent_environment="ambient",
            agent_environment_reason="the node needs the project's own settings",
        )

        validate_pipeline_startup(workspace, path)


class TestStartupRefusals:
    @pytest.mark.parametrize(
        ("text", "message"),
        [
            ("- a\n- b\n", "must be a mapping"),
            ("context_sources: [rules\n", "is not valid YAML"),
            ("mcp_servers: [x]\n", "entry 'mcp_servers' is not a known field"),
            ("context_sources: not-a-list\n", "entry 'context_sources' must be a list"),
            ("instruction_files: [1]\n", "entry 'instruction_files' must be a list"),
            ("context_sources: [home_dir]\n", "entry 'context_sources': context source 'home_dir'"),
        ],
    )
    def test_a_malformed_file_is_refused_naming_the_file(self, workspace, text, message):
        _write_default(workspace, text)
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        with pytest.raises(PipelineStartupError, match=f"{WORKSPACE_FILE}.*{message}"):
            validate_pipeline_startup(workspace, path)

    def test_a_mock_ai_tool_refuses_an_unknown_preset_too(self, workspace):
        _write_default(workspace, {"context_sources": ["nope"]})
        path = _plain_pipeline(
            workspace,
            {"step": _agent()},
            ai_tool="noop",
            agent_environment="isolated",
        )

        with pytest.raises(PipelineStartupError, match="'nope' is not a known preset"):
            validate_pipeline_startup(workspace, path)

    def test_an_unmatched_default_instruction_file_is_refused_under_claude(self, workspace):
        _write_default(workspace, {"instruction_files": ["MISSING.md"]})
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        with pytest.raises(
            PipelineStartupError,
            match=rf"node 'step': instruction file 'MISSING.md' matches no file.*"
            rf"workspace default {WORKSPACE_FILE}",
        ):
            validate_pipeline_startup(workspace, path)

    def test_a_matched_default_instruction_file_and_any_preset_start(self, workspace):
        (workspace / "A.md").write_text("rule\n")
        _write_default(workspace, {"instruction_files": ["A.md"], "context_sources": ["rules"]})
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        validate_pipeline_startup(workspace, path)

    def test_a_pipeline_that_declares_its_own_value_ignores_a_bad_default_entry(self, workspace):
        (workspace / "A.md").write_text("rule\n")
        _write_default(workspace, {"instruction_files": ["MISSING.md"]})
        path = _plain_pipeline(
            workspace,
            {"step": _agent()},
            agent_environment="isolated",
            instruction_files=["A.md"],
        )

        validate_pipeline_startup(workspace, path)

    def test_a_backend_without_session_control_skips_the_default_but_refuses_a_declaration(
        self, workspace
    ):
        _write_default(workspace, {"context_sources": ["rules"], "instruction_files": ["x.md"]})
        defaulted = _plain_pipeline(
            workspace, {"step": _agent()}, ai_tool="other-cli", agent_environment="isolated"
        )

        with h.register_cli_double("other-cli"):
            validate_pipeline_startup(workspace, defaulted)

            declared = _plain_pipeline(
                workspace,
                {"step": _agent(context_sources=["rules"])},
                ai_tool="other-cli",
                agent_environment="isolated",
            )
            with pytest.raises(PipelineStartupError, match="'context_sources' is only valid"):
                validate_pipeline_startup(workspace, declared)


class TestSnapshot:
    def test_an_edit_after_the_run_scope_opens_reaches_no_later_load(self, workspace):
        _write_default(workspace, {"context_sources": ["rules"]})
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        with overlay_snapshot_scope(workspace):
            _write_default(workspace, {"context_sources": ["local_memory"]})
            (workspace / WORKSPACE_FILE).write_text("not: [valid")
            during = load_pipeline_config(path, workspace_root=workspace)

        assert effective_context_sources(during, _step(during)) == ("rules",)

    def test_a_file_created_mid_run_is_not_picked_up(self, workspace):
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")

        with overlay_snapshot_scope(workspace):
            _write_default(workspace, {"context_sources": ["rules"]})
            during = load_pipeline_config(path, workspace_root=workspace)
        later = load_pipeline_config(path, workspace_root=workspace)

        assert effective_context_sources(during, _step(during)) is None
        assert effective_context_sources(later, _step(later)) == ("rules",)


class TestDefinitionHash:
    def _hash(self, workspace, path) -> str:
        config = validate_pipeline_startup(workspace, path)
        stamper = NodeHistoryStamper(
            config, workspace, None, "test-pipeline", None, "test-pipeline"
        )
        return stamper.definition_hash(_step(config))

    def test_it_differs_when_only_the_workspace_default_differs(self, workspace):
        (workspace / "A.md").write_text("rule\n")
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")
        without = self._hash(workspace, path)
        _write_default(workspace, {"context_sources": ["rules"]})
        first = self._hash(workspace, path)
        _write_default(workspace, {"context_sources": ["rules"], "instruction_files": ["A.md"]})
        second = self._hash(workspace, path)

        assert len({without, first, second}) == 3

    def test_a_node_that_declares_its_own_value_ignores_the_default(self, workspace):
        path = _plain_pipeline(
            workspace,
            {"step": _agent(context_sources=["local_memory"])},
            agent_environment="isolated",
        )
        without = self._hash(workspace, path)
        _write_default(workspace, {"context_sources": ["rules"]})

        assert self._hash(workspace, path) == without


def _run(workspace: Path, path: Path, pipeline_id: str, identity_store: IdentityStore) -> str:
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id, branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
    )
    with patch("artalized_pipeline.engine.execute_node", return_value=("out", None)):
        run_pipeline(
            pipeline_id,
            path,
            workspace,
            h.make_store(workspace),
            run_id=run["id"],
            identity_store=identity_store,
        )
    return run["id"]


def _recorded(identity_store: IdentityStore, run_id: str) -> dict | None:
    raw = identity_store.get_run(run_id)["agent_context_sources"]
    return json.loads(raw) if raw is not None else None


class TestRunRecord:
    @pytest.mark.parametrize(
        ("level", "pack_fields", "pack_node", "overlay", "default"),
        [
            ("node", {}, {"context_sources": ["rules"]}, None, None),
            (
                "overlay:node",
                {},
                {},
                {"nodes": {"step": {"context_sources": ["rules"]}}},
                None,
            ),
            ("pipeline", {"context_sources": ["rules"]}, {}, None, None),
            ("overlay:pipeline", {}, {}, {"context_sources": ["rules"]}, None),
            ("workspace", {}, {}, None, {"context_sources": ["rules"]}),
        ],
    )
    def test_the_row_lists_each_nodes_sources_with_the_level_they_came_from(
        self, workspace, level, pack_fields, pack_node, overlay, default
    ):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent(**pack_node)}, **pack_fields)
        if overlay:
            _write_overlay(workspace, overlay)
        if default:
            _write_default(workspace, default)
        identity_store = h.make_identity_store(workspace)

        run_id = _run(workspace, pack_file, PIPELINE, identity_store)

        assert _recorded(identity_store, run_id) == {
            PIPELINE: {"step": {"context_sources": {"value": ["rules"], "level": level}}}
        }

    def test_both_fields_and_an_explicit_empty_list_are_recorded(self, workspace):
        (workspace / "A.md").write_text("rule\n")
        _write_default(workspace, {"instruction_files": ["A.md"]})
        path = _plain_pipeline(
            workspace,
            {"step": _agent(context_sources=[])},
            agent_environment="isolated",
        )
        identity_store = h.make_identity_store(workspace)

        run_id = _run(workspace, path, "test-pipeline", identity_store)

        assert _recorded(identity_store, run_id) == {
            "test-pipeline": {
                "step": {
                    "context_sources": {"value": [], "level": "node"},
                    "instruction_files": {"value": ["A.md"], "level": "workspace"},
                }
            }
        }

    def test_a_mock_ai_tool_records_its_declared_sources(self, workspace):
        path = _plain_pipeline(
            workspace,
            {"step": _agent(context_sources=["project_memory"])},
            ai_tool="noop",
            agent_environment="isolated",
        )
        identity_store = h.make_identity_store(workspace)

        run_id = _run(workspace, path, "test-pipeline", identity_store)

        assert _recorded(identity_store, run_id) == {
            "test-pipeline": {
                "step": {"context_sources": {"value": ["project_memory"], "level": "node"}}
            }
        }

    def test_a_run_whose_nodes_have_no_effective_source_records_nothing(self, workspace):
        path = _plain_pipeline(workspace, {"step": _agent()}, agent_environment="isolated")
        identity_store = h.make_identity_store(workspace)

        run_id = _run(workspace, path, "test-pipeline", identity_store)

        assert _recorded(identity_store, run_id) is None

    def test_an_ambient_run_records_nothing(self, workspace):
        path = _plain_pipeline(
            workspace,
            {"step": _agent()},
            agent_environment="ambient",
            agent_environment_reason="the node needs the project's own settings",
        )
        identity_store = h.make_identity_store(workspace)

        run_id = _run(workspace, path, "test-pipeline", identity_store)

        assert _recorded(identity_store, run_id) is None

    def test_a_nested_pipeline_is_recorded_beside_the_parent(self, workspace):
        _write_default(workspace, {"context_sources": ["rules"]})
        _write_pack_pipeline(workspace, {"inner": _agent()}, pipeline="child")
        parent = _write_pack_pipeline(
            workspace,
            {"call": {"type": "pipeline", "pipeline": f"{PACK}:child"}, "step": _agent()},
            pipeline="parent",
        )
        identity_store = h.make_identity_store(workspace)

        run_id = _run(workspace, parent, "parent", identity_store)

        recorded = _recorded(identity_store, run_id)
        assert recorded is not None
        assert set(recorded) == {"parent", "child"}
        assert recorded["child"]["inner"]["context_sources"]["level"] == "workspace"

    def test_recording_a_pipeline_twice_replaces_its_entry_and_keeps_the_others(self, workspace):
        identity_store = h.make_identity_store(workspace)
        branch = identity_store.get_or_create_branch("p", "main")
        run = identity_store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        entry = {"a": {"context_sources": {"value": ["rules"], "level": "node"}}}

        identity_store.record_run_agent_context_sources(run["id"], {"p": entry, "q": entry})
        identity_store.record_run_agent_context_sources(
            run["id"], {"p": {"b": {"context_sources": {"value": [], "level": "pipeline"}}}}
        )

        assert _recorded(identity_store, run["id"]) == {
            "p": {"b": {"context_sources": {"value": [], "level": "pipeline"}}},
            "q": entry,
        }

    def test_an_unknown_run_is_refused(self, workspace):
        with pytest.raises(ValueError, match="does not exist"):
            h.make_identity_store(workspace).record_run_agent_context_sources("missing", {})

    def test_the_migration_adds_the_column_to_an_older_database_and_is_idempotent(self, workspace):
        database = workspace / "identity.db"
        IdentityStore(database)
        with sqlite3.connect(database) as conn:
            conn.execute("ALTER TABLE runs DROP COLUMN agent_context_sources")

        IdentityStore(database)
        IdentityStore(database)

        with sqlite3.connect(database) as conn:
            columns = [row[1] for row in conn.execute("PRAGMA table_info(runs)")]
        assert columns.count("agent_context_sources") == 1
