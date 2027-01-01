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

"""Engine-provided settings, dotted gate ids and list settings (REQ-PIPELINE-144).

The fixture pack ``demo`` maps ``git.remote`` (a dotted id), ``cats`` (a list) and
``requirements_branch`` to workspace keys, and runs on the mock backend, so ``engine.assistant``
is ``artalized-mock-agent``.
"""

import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from artalized_pipeline.config_sources import RunConfigContext
from artalized_pipeline.engine import (
    PipelineStartupError,
    _resolving_publish_branch,
    _validate_publish_branch_config_references,
    run_pipeline,
    validate_config_payload,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.node_capabilities import NodeCapabilities, PublishBranchRequest
from artalized_pipeline.state import SQLiteStateStore

MOCK_BACKEND = "artalized-mock-agent"
SOURCES = {
    "files": [".tool/a.json"],
    "settings": {
        "git.remote": {"key": "git.remote", "values": ["github", "gitlab", "none"]},
        "cats": {"key": "requirements.categories"},
        "requirements_branch": {"key": "requirements.branch"},
    },
}
DEFAULTS = {
    "git.remote": "github",
    "cats": ["feature", "bug"],
    "requirements_branch": "requirements",
}
PROMPT = """Backend ${config.engine.assistant}, remote ${git.remote}, categories ${cats}.
<!-- if: engine.assistant == "artalized-mock-agent" -->
On the mock backend.
<!-- fi -->
"""


def _write_json(path: Path, document: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document))


def _make_pack(workspace: Path, nodes: dict, defaults: dict | None = None) -> Path:
    pack = workspace / ".artalized" / "packs" / "demo"
    (pack / "pipelines").mkdir(parents=True)
    manifest = {"name": "demo", "ai_tool": MOCK_BACKEND, "config_sources": SOURCES}
    _write_json(pack / "manifest.json", manifest)
    _write_json(pack / "pipelines" / "p.config.json", DEFAULTS if defaults is None else defaults)
    document = {"pipeline": {"id": "p", "nodes": nodes}}
    (pack / "pipelines" / "p.yaml").write_text(yaml.dump(document))
    return pack / "pipelines" / "p.yaml"


def _run(workspace: Path, pipeline: Path) -> tuple[IdentityStore, dict, list]:
    store = IdentityStore(workspace / "identity.db")
    branch = store.get_or_create_branch("p", "main")
    run = store.create_run(
        pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
    )
    executed: list = []

    def fake_execute(node, *args, **kwargs):
        executed.append(node)
        return ('{"verdict": "ok"}', None)

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            "p",
            pipeline,
            workspace,
            SQLiteStateStore(workspace / "state.db"),
            run_id=run["id"],
            identity_store=store,
        )
    return store, run, executed


class TestDottedGateIds:
    def test_a_gate_names_a_dotted_setting_id_and_follows_the_workspace_value(self, tmp_path):
        pipeline = _make_pack(
            tmp_path,
            {
                "review": {"type": "agent", "prompt": "plain"},
                "publish": {
                    "type": "agent",
                    "prompt": "gitlab only",
                    "when": "config.git.remote == 'gitlab' && config.cats",
                },
            },
        )

        _, _, executed_default = _run(tmp_path, pipeline)
        _write_json(tmp_path / ".tool" / "a.json", {"git": {"remote": "gitlab"}})
        _, _, executed_gitlab = _run(tmp_path, pipeline)

        assert [node.id for node in executed_default] == ["review"]
        assert sorted(node.id for node in executed_gitlab) == ["publish", "review"]


class TestEngineAssistant:
    def test_a_gate_a_region_and_a_site_read_the_backend_and_the_run_records_it(self, tmp_path):
        pipeline = _make_pack(
            tmp_path,
            {
                "review": {"type": "agent", "prompt": PROMPT},
                "mock_only": {
                    "type": "agent",
                    "prompt": "gated",
                    "when": f"config.engine.assistant == '{MOCK_BACKEND}'",
                },
                "claude_only": {
                    "type": "agent",
                    "prompt": "gated",
                    "when": "config.engine.assistant == 'claude'",
                },
            },
        )

        store, run, executed = _run(tmp_path, pipeline)

        assert sorted(node.id for node in executed) == ["mock_only", "review"]
        assert next(n for n in executed if n.id == "review").prompt == (
            f"Backend {MOCK_BACKEND}, remote github, categories feature, bug.\n\n"
            f"On the mock backend.\n"
        )
        assert store.get_run_resolved_config(run["id"])["p"]["engine.assistant"] == {
            "value": MOCK_BACKEND,
            "origin": "engine",
        }

    def test_a_literal_naming_no_registered_backend_is_refused_at_startup(self, tmp_path):
        pipeline = _make_pack(
            tmp_path,
            {
                "cursor": {
                    "type": "agent",
                    "prompt": '<!-- if: engine.assistant == "cursor" -->\nx\n<!-- fi -->',
                    "when": "config.engine.assistant == 'cursor'",
                }
            },
        )

        with pytest.raises(PipelineStartupError) as refusal:
            validate_pipeline_startup(tmp_path, pipeline)

        assert "node 'cursor'" in str(refusal.value)
        assert "'cursor'" in str(refusal.value) and "claude" in str(refusal.value)
        assert "region 1" in str(refusal.value)

    def test_the_reserved_namespace_is_refused_as_a_declaration_a_source_and_an_override(
        self, tmp_path
    ):
        declared = _make_pack(
            tmp_path, {"a": {"type": "agent", "prompt": "x"}}, {"engine.assistant": "x"}
        )
        with pytest.raises(PipelineStartupError, match=r"engine\.assistant.*reserved"):
            validate_pipeline_startup(tmp_path, declared)

        config = validate_pipeline_startup(
            tmp_path / "other",
            _make_pack(tmp_path / "other", {"a": {"type": "agent", "prompt": "x"}}),
        )
        assert any(
            "read-only" in problem
            for problem in validate_config_payload(config, {"engine.assistant": "claude"})
        )

        manifest_path = tmp_path / "other" / ".artalized" / "packs" / "demo" / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["config_sources"]["settings"]["engine.assistant"] = {"key": "a.b"}
        _write_json(manifest_path, manifest)
        with pytest.raises(PipelineStartupError, match=r"engine\.assistant.*reserved"):
            validate_pipeline_startup(
                tmp_path / "other",
                tmp_path / "other" / ".artalized" / "packs" / "demo" / "pipelines" / "p.yaml",
            )


class TestDottedReferenceInInput:
    def test_a_dotted_reference_in_input_resolves_to_the_runs_value_and_an_undeclared_one_is_refused(
        self, tmp_path
    ):
        def step_with(input_map: dict) -> dict:
            return {
                "review": {"type": "agent", "prompt": "plain"},
                "step": {"type": "script", "script": "echo hi", "input": input_map},
            }

        pipeline = _make_pack(
            tmp_path,
            step_with({"remote": "${config.git.remote}", "backend": "${config.engine.assistant}"}),
        )
        _write_json(tmp_path / ".tool" / "a.json", {"git": {"remote": "gitlab"}})

        _, run, _ = _run(tmp_path, pipeline)
        recorded = SQLiteStateStore(tmp_path / "state.db").list_variables(
            run["id"], "nodes.step.input"
        )
        pipeline.write_text(
            yaml.dump(
                {"pipeline": {"id": "p", "nodes": step_with({"remote": "${config.git.remot}"})}}
            )
        )
        with pytest.raises(PipelineStartupError) as refused:
            validate_pipeline_startup(tmp_path, pipeline, run_config=RunConfigContext())

        assert recorded == {"remote": "gitlab", "backend": MOCK_BACKEND}
        message = str(refused.value)
        assert "node 'step'" in message and "param 'remote'" in message
        assert "'${config.git.remot}'" in message

    def test_a_pipeline_that_needs_no_backend_reads_the_engine_assistant_as_empty(self, tmp_path):
        pipeline = _make_pack(
            tmp_path,
            {
                "step": {
                    "type": "script",
                    "script": "echo hi",
                    "input": {"backend": "${config.engine.assistant}"},
                }
            },
        )

        _, run, _ = _run(tmp_path, pipeline)

        recorded = SQLiteStateStore(tmp_path / "state.db").list_variables(
            run["id"], "nodes.step.input"
        )
        assert recorded == {"backend": ""}


class TestListSettings:
    def test_a_list_renders_as_the_upstream_text_in_every_site_and_a_workspace_list_wins(
        self, tmp_path
    ):
        defaults = {**DEFAULTS, "cats": ["feature", True, 2]}
        pipeline = _make_pack(
            tmp_path, {"review": {"type": "agent", "prompt": "${cats}|${config.cats}"}}, defaults
        )

        store, run, executed = _run(tmp_path, pipeline)
        _write_json(tmp_path / ".tool" / "a.json", {"requirements": {"categories": ["x", "y"]}})
        _, _, executed_workspace = _run(tmp_path, pipeline)

        # Upstream flatten_config: ", ".join(str(item)), so a boolean item reads as Python's "True".
        assert executed[0].prompt == "feature, True, 2|feature, True, 2\n"
        assert executed_workspace[0].prompt == "x, y|x, y\n"
        assert store.get_run_resolved_config(run["id"])["p"]["cats"]["value"] == "feature, True, 2"


class TestPublishBranchReference:
    def test_a_config_reference_resolves_from_the_run_and_an_undeclared_one_is_refused(
        self, tmp_path
    ):
        pipeline = _make_pack(tmp_path, {"publish": {"type": "agent", "prompt": "x"}})
        _write_json(tmp_path / ".tool" / "a.json", {"requirements": {"branch": "reqs"}})
        config = validate_pipeline_startup(tmp_path, pipeline, run_config=RunConfigContext())
        node = replace(
            config.nodes[0],
            capabilities=NodeCapabilities(
                publish_branch=PublishBranchRequest("${config.requirements_branch}", True)
            ),
        )
        runtime_config = {key: setting.value for key, setting in config.resolved_config.items()}

        resolved = _resolving_publish_branch(
            node, {}, lambda *_: None, runtime_config=runtime_config
        )
        errors: list[str] = []
        _validate_publish_branch_config_references(
            replace(
                node,
                capabilities=NodeCapabilities(
                    publish_branch=PublishBranchRequest("${config.requirements_brnch}", True)
                ),
            ),
            config,
            errors,
        )

        assert resolved.capabilities.publish_branch.branch == "reqs"
        assert len(errors) == 1 and "requirements_brnch" in errors[0] and "'publish'" in errors[0]
