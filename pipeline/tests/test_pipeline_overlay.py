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

"""REQ-PIPELINE-120: a project overlays agent-context fields onto a pack pipeline."""

import hashlib
import json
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
from artalized_pipeline.models import (
    effective_context_sources,
    effective_instruction_files,
    effective_mcp_servers,
    effective_tools,
)
from artalized_pipeline.pipeline_overlay import (
    overlay_file_path,
    overlay_problems,
    overlay_snapshot_scope,
)

PACK = "overlay-pack"
PIPELINE = "overlaid"
OVERLAY_RELATIVE = f".artalized/overlays/{PACK}/{PIPELINE}.yaml"


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    """A workspace with an empty home so the developer's own MCP servers never leak in."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    (root / ".mcp.json").write_text(
        json.dumps({"mcpServers": {"playwright": {"command": "pw"}, "jira": {"command": "jira"}}})
    )
    h.write_contract(root, "c.impl")
    h.write_model_mapping(root)
    return root


def _agent(**fields) -> dict:
    return {"type": "agent", "contract": "c.impl", **fields}


def _write_pack_pipeline(
    workspace: Path, nodes: dict, pipeline: str = PIPELINE, pack: str = PACK, **fields
) -> Path:
    """Write ``<authored pack source>/<pack>/pipelines/<pipeline>.yaml`` plus its binding."""
    pipelines = workspace / ".artalized" / "packs" / pack / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    pack_contract = workspace / ".artalized" / "packs" / pack / "nodes" / "c.impl"
    pack_contract.mkdir(parents=True, exist_ok=True)
    (pack_contract / "contract.json").write_text(json.dumps({"input": {}, "output": {}}))
    (pack_contract / "context.md").write_text("# context\n")
    pack_contracts = workspace / ".artalized" / "packs" / pack / "contracts"
    pack_contracts.mkdir(parents=True, exist_ok=True)
    (pack_contracts / "c.impl.json").write_text(json.dumps({"input": {}, "output": {}}))
    h.write_binding(workspace, pipeline, "default", {"c.impl": "c.impl"})
    document = {"pipeline": {"id": pipeline, "agent_environment": "isolated", "nodes": nodes}}
    document["pipeline"].update(fields)
    path = pipelines / f"{pipeline}.yaml"
    path.write_text(yaml.dump(document))
    return path


def _write_overlay(
    workspace: Path, document: dict | str, pipeline: str = PIPELINE, pack: str = PACK
) -> Path:
    path = overlay_file_path(workspace, pack, pipeline)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(document if isinstance(document, str) else yaml.dump(document))
    return path


def _nodes(config) -> dict:
    return {node.id: node for node in config.nodes}


class TestMerge:
    def test_a_node_entry_replaces_that_nodes_list_and_leaves_other_nodes_alone(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace,
            {
                "verify": _agent(mcp_servers=["jira"], tools=["Read", "Bash"]),
                "other": _agent(mcp_servers=["jira"]),
            },
        )
        _write_overlay(
            workspace,
            {
                "nodes": {
                    "verify": {
                        "mcp_servers": ["playwright"],
                        "instruction_files": ["AGENTS.md"],
                        "tools": ["Read"],
                    }
                }
            },
        )

        config = load_pipeline_config(pack_file, workspace_root=workspace)
        nodes = _nodes(config)

        assert effective_mcp_servers(config, nodes["verify"]) == ("playwright",)
        assert effective_instruction_files(config, nodes["verify"]) == ("AGENTS.md",)
        assert effective_tools(config, nodes["verify"]) == ("Read",)
        assert effective_mcp_servers(config, nodes["other"]) == ("jira",)
        assert config.applied_overlay.changed_node_ids == ("verify",)

    def test_an_overlay_sets_pipeline_and_node_level_context_sources(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace,
            {"inherits": _agent(), "targeted": _agent(), "own": _agent(context_sources=["rules"])},
            context_sources=["project_memory"],
        )
        _write_overlay(
            workspace,
            {
                "context_sources": ["project_memory", "local_memory"],
                "nodes": {"targeted": {"context_sources": []}},
            },
        )

        config = load_pipeline_config(pack_file, workspace_root=workspace)
        nodes = _nodes(config)

        assert config.context_sources == ("project_memory", "local_memory")
        assert effective_context_sources(config, nodes["inherits"]) == (
            "project_memory",
            "local_memory",
        )
        assert effective_context_sources(config, nodes["targeted"]) == ()
        assert effective_context_sources(config, nodes["own"]) == ("rules",)
        assert config.applied_overlay.changed_node_ids == ("inherits", "targeted")

    def test_a_pipeline_entry_changes_only_the_nodes_that_invoke_an_ai_tool(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace,
            {
                "begin": {"type": "start", "run_lane": "main"},
                "step": _agent(input={"text": "${nodes.begin.output}"}),
            },
        )
        _write_overlay(workspace, {"tools": ["Read"]})

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        assert config.applied_overlay.changed_node_ids == ("step",)

    def test_a_pipeline_entry_replaces_the_pipeline_default_and_is_never_appended(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace, {"step": _agent()}, mcp_servers=["jira"], instruction_files=["A.md"]
        )
        _write_overlay(workspace, {"mcp_servers": ["playwright"], "instruction_files": []})

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        assert config.mcp_servers == ("playwright",)
        assert config.instruction_files == ()
        assert effective_mcp_servers(config, _nodes(config)["step"]) == ("playwright",)

    def test_a_pipeline_level_tools_entry_defaults_nodes_that_declare_no_tools(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace,
            {"inherits": _agent(), "own": _agent(tools=["Bash"]), "none": _agent(tools=[])},
        )
        _write_overlay(workspace, {"tools": ["Read", "Grep"]})

        config = load_pipeline_config(pack_file, workspace_root=workspace)
        nodes = _nodes(config)

        assert effective_tools(config, nodes["inherits"]) == ("Read", "Grep")
        assert effective_tools(config, nodes["own"]) == ("Bash",)
        assert effective_tools(config, nodes["none"]) == ()

    def test_a_pipeline_without_an_overlay_is_untouched(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()}, mcp_servers=["jira"])

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        assert config.applied_overlay is None
        assert config.mcp_servers == ("jira",)

    def test_a_pipeline_outside_every_pack_takes_no_overlay(self, workspace):
        _write_overlay(workspace, "this is not even yaml: [", pipeline="pipeline", pack="workspace")
        path = h.write_pipeline(
            workspace, h.minimal_pipeline({"step": _agent()}, agent_environment="isolated")
        )

        assert load_pipeline_config(path, workspace_root=workspace).applied_overlay is None

    def test_an_overlay_naming_a_pipeline_that_is_not_installed_blocks_nothing(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"nodes": {"ghost": {"tools": []}}}, pipeline="not-installed")

        assert load_pipeline_config(pack_file, workspace_root=workspace).applied_overlay is None

    def test_loading_never_rewrites_the_pack_file(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"mcp_servers": ["playwright"]})
        before = pack_file.read_bytes()

        validate_pipeline_startup(workspace, pack_file)

        assert pack_file.read_bytes() == before


class TestFieldChanges:
    """REQ-UI-119: the overlay records, per changed node and field, base and effective values."""

    @staticmethod
    def _changes(config) -> list[dict]:
        return [change.to_record() for change in config.applied_overlay.field_changes]

    def test_a_pipeline_level_entry_marks_each_inheriting_node_with_base_none(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent(), "override": _agent()})
        _write_overlay(
            workspace,
            {
                "mcp_servers": ["playwright"],
                "tools": ["Read", "Bash"],
                "nodes": {"override": {"tools": ["Read"]}},
            },
        )

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        changes = sorted(self._changes(config), key=lambda c: (c["node_id"], c["field"]))
        assert changes == [
            {
                "node_id": "override",
                "field": "mcp_servers",
                "entry": "mcp_servers",
                "scope": "pipeline",
                "base": None,
                "effective": ["playwright"],
            },
            {
                "node_id": "override",
                "field": "tools",
                "entry": "nodes.override.tools",
                "scope": "node",
                "base": None,
                "effective": ["Read"],
            },
            {
                "node_id": "step",
                "field": "mcp_servers",
                "entry": "mcp_servers",
                "scope": "pipeline",
                "base": None,
                "effective": ["playwright"],
            },
            {
                "node_id": "step",
                "field": "tools",
                "entry": "tools",
                "scope": "pipeline",
                "base": None,
                "effective": ["Read", "Bash"],
            },
        ]

    def test_the_base_is_the_value_the_pack_declared_for_the_node(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace,
            {"verify": _agent(mcp_servers=["jira"]), "plain": _agent()},
            mcp_servers=["playwright"],
        )
        _write_overlay(
            workspace,
            {"nodes": {"verify": {"mcp_servers": ["playwright"]}, "plain": {"mcp_servers": []}}},
        )

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        by_node = {change["node_id"]: change for change in self._changes(config)}
        assert by_node["verify"]["base"] == ["jira"]
        assert by_node["verify"]["effective"] == ["playwright"]
        assert by_node["plain"]["base"] == ["playwright"]
        assert by_node["plain"]["effective"] == []

    def test_an_entry_a_node_overrides_in_the_pack_changes_nothing_and_is_not_marked(
        self, workspace
    ):
        pack_file = _write_pack_pipeline(
            workspace, {"own": _agent(tools=["Read"]), "inherits": _agent()}
        )
        _write_overlay(workspace, {"tools": ["Grep"]})

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        assert [change["node_id"] for change in self._changes(config)] == ["inherits"]
        assert config.applied_overlay.changed_node_ids == ("inherits",)

    def test_a_context_sources_entry_is_marked_like_the_other_fields(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"nodes": {"step": {"context_sources": ["rules"]}}})

        config = load_pipeline_config(pack_file, workspace_root=workspace)

        assert self._changes(config) == [
            {
                "node_id": "step",
                "field": "context_sources",
                "entry": "nodes.step.context_sources",
                "scope": "node",
                "base": None,
                "effective": ["rules"],
            }
        ]

    def test_the_record_names_the_pack_and_pipeline_and_carries_the_changes(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"tools": ["Read"]})

        config = load_pipeline_config(pack_file, workspace_root=workspace)
        record = config.applied_overlay.to_record()

        assert record["pack"] == PACK
        assert record["pipeline"] == PIPELINE
        assert record["field_changes"] == self._changes(config)


class TestNestedPipeline:
    def test_the_overlay_applies_when_the_pipeline_runs_as_a_nested_pipeline_node(self, workspace):
        child = _write_pack_pipeline(workspace, {"inner": _agent()}, pipeline="child")
        child_bytes = child.read_bytes()
        _write_overlay(
            workspace,
            {"mcp_servers": ["playwright"], "nodes": {"inner": {"tools": ["Read"]}}},
            pipeline="child",
        )
        parent = _write_pack_pipeline(
            workspace,
            {"call": {"type": "pipeline", "pipeline": f"{PACK}:child"}},
            pipeline="parent",
        )
        seen: list[tuple] = []

        def capture(node, pipeline_config, *args, **kwargs):
            seen.append(
                (
                    pipeline_config.id,
                    effective_mcp_servers(pipeline_config, node),
                    effective_tools(pipeline_config, node),
                )
            )
            return ("out", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=capture):
            run_pipeline("parent", parent, workspace, h.make_store(workspace))

        assert seen == [("child", ("playwright",), ("Read",))]
        assert child.read_bytes() == child_bytes


class TestRefusals:
    def _refused(self, workspace, document, match, **pipeline_fields):
        pack_file = _write_pack_pipeline(
            workspace,
            {"step": _agent(), "gate": {"type": "script", "script": "true"}},
            **pipeline_fields,
        )
        _write_overlay(workspace, document)
        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(workspace, pack_file)
        message = str(refusal.value)
        assert OVERLAY_RELATIVE in message
        assert match in message

    def test_an_unknown_node_id_is_refused_naming_file_and_entry(self, workspace):
        self._refused(workspace, {"nodes": {"ghost": {"tools": []}}}, "nodes.ghost")

    @pytest.mark.parametrize(
        "field",
        [
            "edges",
            "when",
            "fan_out",
            "model",
            "context",
            "base_session",
            "agent_environment",
            "type",
        ],
    )
    def test_a_field_outside_the_overlayable_set_is_refused_at_node_level(self, workspace, field):
        self._refused(workspace, {"nodes": {"step": {field: "x"}}}, f"nodes.step.{field}")

    @pytest.mark.parametrize(
        "field",
        [
            "nodes_override",
            "edges",
            "when",
            "fan_out",
            "model",
            "context",
            "base_session",
            "agent_environment",
            "unknown_key",
        ],
    )
    def test_a_field_outside_the_overlayable_set_is_refused_at_pipeline_level(
        self, workspace, field
    ):
        self._refused(workspace, {field: "x"}, f"'{field}'")

    def test_a_node_declared_by_the_overlay_is_refused_as_an_unknown_node(self, workspace):
        self._refused(
            workspace,
            {"nodes": {"added": {"type": "agent", "contract": "c.impl"}}},
            "nodes.added",
        )

    def test_a_node_that_invokes_no_ai_tool_is_refused(self, workspace):
        self._refused(workspace, {"nodes": {"gate": {"tools": ["Read"]}}}, "nodes.gate")

    def test_an_mcp_server_configured_nowhere_is_refused_naming_the_entry(self, workspace):
        self._refused(
            workspace,
            {"nodes": {"step": {"mcp_servers": ["slack"]}}},
            "nodes.step.mcp_servers",
        )

    def test_the_unconfigured_server_refusal_holds_on_a_stand_in_tool(self, workspace):
        h.write_binding(workspace, PIPELINE, "default", {"c.impl": "c.impl"}, ai_tool="mock")
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        h.write_binding(workspace, PIPELINE, "default", {"c.impl": "c.impl"}, ai_tool="mock")
        _write_overlay(workspace, {"mcp_servers": ["slack"]})

        with pytest.raises(PipelineStartupError, match="mcp_servers.*slack"):
            validate_pipeline_startup(workspace, pack_file)

    def test_an_unknown_context_source_is_refused_naming_file_and_entry(self, workspace):
        self._refused(
            workspace,
            {"nodes": {"step": {"context_sources": ["secrets"]}}},
            "nodes.step.context_sources",
        )

    def test_an_unknown_pipeline_level_context_source_is_refused(self, workspace):
        self._refused(workspace, {"context_sources": ["secrets"]}, "'context_sources'")

    @pytest.mark.parametrize("key", ["mcp_servers", "instruction_files", "context_sources"])
    def test_a_pipeline_level_declaration_on_an_ambient_pipeline_is_refused(self, workspace, key):
        self._refused(
            workspace,
            {key: ["rules" if key == "context_sources" else "playwright"]},
            f"'{key}'",
            agent_environment="ambient",
            agent_environment_reason="Needs a project skill that isolation removes.",
        )

    @pytest.mark.parametrize("key", ["mcp_servers", "instruction_files", "context_sources"])
    def test_a_node_level_declaration_on_an_ambient_pipeline_is_refused(self, workspace, key):
        self._refused(
            workspace,
            {"nodes": {"step": {key: ["rules" if key == "context_sources" else "playwright"]}}},
            f"nodes.step.{key}",
            agent_environment="ambient",
            agent_environment_reason="Needs a project skill that isolation removes.",
        )

    def test_a_tools_overlay_on_an_ambient_pipeline_is_allowed(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace,
            {"step": _agent()},
            agent_environment="ambient",
            agent_environment_reason="Needs a project skill that isolation removes.",
        )
        _write_overlay(workspace, {"tools": ["Read"]})

        assert validate_pipeline_startup(workspace, pack_file).tools == ("Read",)

    def test_a_non_list_value_is_refused(self, workspace):
        self._refused(workspace, {"tools": "Read"}, "'tools' must be a list")

    def test_malformed_yaml_is_refused_naming_the_file(self, workspace):
        self._refused(workspace, "tools: [", "not valid YAML")


class TestDefinitionHash:
    def _hashes(self, workspace, pack_file) -> dict[str, str]:
        config = validate_pipeline_startup(workspace, pack_file)
        stamper = NodeHistoryStamper(config, workspace, PACK, PIPELINE, None, PIPELINE)
        return {node.id: stamper.definition_hash(node) for node in config.nodes}

    def test_a_node_level_overlay_changes_that_nodes_hash_only(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"a": _agent(), "b": _agent()})
        without = self._hashes(workspace, pack_file)

        _write_overlay(workspace, {"nodes": {"a": {"mcp_servers": ["playwright"]}}})
        with_overlay = self._hashes(workspace, pack_file)

        assert with_overlay["a"] != without["a"]
        assert with_overlay["b"] == without["b"]

    def test_a_pipeline_level_value_a_node_inherits_changes_its_hash(self, workspace):
        pack_file = _write_pack_pipeline(
            workspace, {"inherits": _agent(), "own": _agent(mcp_servers=["jira"])}
        )
        _write_overlay(workspace, {"mcp_servers": ["jira"]})
        first = self._hashes(workspace, pack_file)

        _write_overlay(workspace, {"mcp_servers": ["playwright"]})
        second = self._hashes(workspace, pack_file)

        assert second["inherits"] != first["inherits"]
        assert second["own"] == first["own"]

    def test_a_pipeline_level_context_sources_value_a_node_inherits_changes_its_hash(
        self, workspace
    ):
        pack_file = _write_pack_pipeline(
            workspace, {"inherits": _agent(), "own": _agent(context_sources=["rules"])}
        )
        without = self._hashes(workspace, pack_file)

        _write_overlay(workspace, {"context_sources": ["project_memory"]})
        first = self._hashes(workspace, pack_file)
        _write_overlay(workspace, {"context_sources": ["local_memory"]})
        second = self._hashes(workspace, pack_file)

        assert first["inherits"] != without["inherits"]
        assert second["inherits"] != first["inherits"]
        assert second["own"] == without["own"]

    def test_a_pipeline_level_tools_entry_changes_the_hash_of_inheriting_nodes(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        without = self._hashes(workspace, pack_file)

        _write_overlay(workspace, {"tools": ["Read"]})

        assert self._hashes(workspace, pack_file)["step"] != without["step"]


class TestRunRecord:
    def _run(self, workspace, pack_file, identity_store):
        branch = identity_store.get_or_create_branch(PIPELINE, "main")
        run = identity_store.create_run(
            pipeline_id=PIPELINE, branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        with patch("artalized_pipeline.engine.execute_node", return_value=("out", None)):
            run_pipeline(
                PIPELINE,
                pack_file,
                workspace,
                h.make_store(workspace),
                run_id=run["id"],
                identity_store=identity_store,
            )
        return run["id"]

    def test_the_run_records_file_hash_and_changed_node_ids(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent(), "idle": _agent()})
        overlay = _write_overlay(workspace, {"nodes": {"step": {"mcp_servers": ["playwright"]}}})
        identity_store = h.make_identity_store(workspace)

        run_id = self._run(workspace, pack_file, identity_store)

        recorded = json.loads(identity_store.get_run(run_id)["applied_overlays"])
        assert recorded == [
            {
                "file": OVERLAY_RELATIVE,
                "content_hash": hashlib.sha256(overlay.read_bytes()).hexdigest(),
                "changed_node_ids": ["step"],
                "pack": PACK,
                "pipeline": PIPELINE,
                "field_changes": [
                    {
                        "node_id": "step",
                        "field": "mcp_servers",
                        "entry": "nodes.step.mcp_servers",
                        "scope": "node",
                        "base": None,
                        "effective": ["playwright"],
                    }
                ],
            }
        ]

    def test_a_run_without_an_overlay_records_nothing(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        identity_store = h.make_identity_store(workspace)

        run_id = self._run(workspace, pack_file, identity_store)

        assert identity_store.get_run(run_id)["applied_overlays"] is None

    def test_a_nested_pipelines_overlay_is_recorded_beside_the_parents(self, workspace):
        _write_pack_pipeline(workspace, {"inner": _agent()}, pipeline="child")
        child_overlay = _write_overlay(
            workspace, {"nodes": {"inner": {"mcp_servers": ["playwright"]}}}, pipeline="child"
        )
        parent = _write_pack_pipeline(
            workspace,
            {"call": {"type": "pipeline", "pipeline": f"{PACK}:child"}, "step": _agent()},
            pipeline="parent",
        )
        parent_overlay = _write_overlay(
            workspace, {"nodes": {"step": {"tools": ["Read"]}}}, pipeline="parent"
        )
        identity_store = h.make_identity_store(workspace)
        branch = identity_store.get_or_create_branch("parent", "main")
        run = identity_store.create_run(
            pipeline_id="parent", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )

        with patch("artalized_pipeline.engine.execute_node", return_value=("out", None)):
            run_pipeline(
                "parent",
                parent,
                workspace,
                h.make_store(workspace),
                run_id=run["id"],
                identity_store=identity_store,
            )

        recorded = json.loads(identity_store.get_run(run["id"])["applied_overlays"])
        assert {entry["file"]: entry for entry in recorded} == {
            str(overlay_file_path(workspace, PACK, "parent").relative_to(workspace)): {
                "file": str(overlay_file_path(workspace, PACK, "parent").relative_to(workspace)),
                "content_hash": hashlib.sha256(parent_overlay.read_bytes()).hexdigest(),
                "changed_node_ids": ["step"],
                "pack": PACK,
                "pipeline": "parent",
                "field_changes": [
                    {
                        "node_id": "step",
                        "field": "tools",
                        "entry": "nodes.step.tools",
                        "scope": "node",
                        "base": None,
                        "effective": ["Read"],
                    }
                ],
            },
            str(overlay_file_path(workspace, PACK, "child").relative_to(workspace)): {
                "file": str(overlay_file_path(workspace, PACK, "child").relative_to(workspace)),
                "content_hash": hashlib.sha256(child_overlay.read_bytes()).hexdigest(),
                "changed_node_ids": ["inner"],
                "pack": PACK,
                "pipeline": "child",
                "field_changes": [
                    {
                        "node_id": "inner",
                        "field": "mcp_servers",
                        "entry": "nodes.inner.mcp_servers",
                        "scope": "node",
                        "base": None,
                        "effective": ["playwright"],
                    }
                ],
            },
        }

    def test_the_pack_file_is_byte_identical_after_a_run(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"mcp_servers": ["playwright"], "tools": ["Read"]})
        before = pack_file.read_bytes()

        self._run(workspace, pack_file, h.make_identity_store(workspace))

        assert pack_file.read_bytes() == before


class TestInFlightImmutability:
    def test_an_edit_during_a_run_reaches_neither_its_nested_pipelines_nor_its_record(
        self, workspace
    ):
        _write_pack_pipeline(workspace, {"inner": _agent()}, pipeline="child")
        overlay = _write_overlay(workspace, {"mcp_servers": ["playwright"]}, pipeline="child")
        # Independent nodes run in sorted id order, so the editing node runs
        # before the nested pipeline starts.
        parent = _write_pack_pipeline(
            workspace,
            {
                "a_edit": {"type": "script", "script": "echo ok"},
                "b_call": {"type": "pipeline", "pipeline": f"{PACK}:child"},
            },
            pipeline="parent",
        )
        seen: list[tuple] = []

        def capture(node, pipeline_config, *args, **kwargs):
            if node.id == "a_edit":
                overlay.write_text(yaml.dump({"mcp_servers": ["jira"]}))
            else:
                seen.append(effective_mcp_servers(pipeline_config, node))
            return ("out", None)

        with patch("artalized_pipeline.engine.execute_node", side_effect=capture):
            run_pipeline("parent", parent, workspace, h.make_store(workspace))

        assert overlay.read_text() == yaml.dump({"mcp_servers": ["jira"]})
        assert seen == [("playwright",)]

    def test_the_next_run_takes_the_edited_overlay(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"mcp_servers": ["playwright"]})
        with overlay_snapshot_scope(workspace):
            first = load_pipeline_config(pack_file, workspace_root=workspace)
        _write_overlay(workspace, {"mcp_servers": ["jira"]})
        with overlay_snapshot_scope(workspace):
            second = load_pipeline_config(pack_file, workspace_root=workspace)

        assert first.mcp_servers == ("playwright",)
        assert second.mcp_servers == ("jira",)

    def test_a_scope_ignores_an_edit_and_a_file_created_after_it_opened(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"step": _agent()})
        _write_overlay(workspace, {"mcp_servers": ["playwright"]})
        with overlay_snapshot_scope(workspace):
            _write_overlay(workspace, {"mcp_servers": ["jira"]})
            edited = load_pipeline_config(pack_file, workspace_root=workspace)
        overlay_file_path(workspace, PACK, PIPELINE).unlink()
        with overlay_snapshot_scope(workspace):
            _write_overlay(workspace, {"mcp_servers": ["jira"]}, pipeline="other")
            created = load_pipeline_config(pack_file, workspace_root=workspace)

        assert edited.mcp_servers == ("playwright",)
        assert created.applied_overlay is None


class TestOverlayProblems:
    """REQ-CLI-030: the one rule set, in its collecting form, the engine's refusal is the first of."""

    def test_the_engine_refuses_with_the_first_problem_of_the_collected_list(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"verify": _agent()})
        overlay = _write_overlay(
            workspace,
            {"nodes": {"verify": {"model": ["x"]}, "gone": {"tools": ["Read"]}}, "bogus": []},
        )
        config = load_pipeline_config(pack_file, workspace_root=workspace, defer_overlay=True)

        problems = overlay_problems(config, workspace, overlay, overlay.read_text())

        assert len(problems) == 3
        with pytest.raises(PipelineStartupError) as refusal:
            load_pipeline_config(pack_file, workspace_root=workspace)
        assert str(refusal.value) == f"Pipeline cannot start — {problems[0]}"

    def test_deferring_the_overlay_returns_the_pipeline_as_the_pack_ships_it(self, workspace):
        pack_file = _write_pack_pipeline(workspace, {"verify": _agent(mcp_servers=["jira"])})
        _write_overlay(workspace, {"nodes": {"verify": {"mcp_servers": ["playwright"]}}})

        config = load_pipeline_config(pack_file, workspace_root=workspace, defer_overlay=True)

        assert effective_mcp_servers(config, _nodes(config)["verify"]) == ("jira",)
        assert config.applied_overlay is None
