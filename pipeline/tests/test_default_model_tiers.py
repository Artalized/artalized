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

"""REQ-PLATFORM-075 AC 1: a fresh project with no ``llm_model_mapping.json``
runs a pipeline whose nodes declare ``haiku``, ``sonnet`` and ``opus``.

The platform supplies a default model id per tier; the project file only
overrides alias by alias, and the engine never writes it. The resolved id is
asserted from the run record's ``served_model`` column, using the same
argv-echoing CLI double as ``test_served_model_run_record.py``.
"""

import json
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.model_mapping import DEFAULT_MODEL_IDS, ModelMappingError
from tests._helpers import register_cli_double

_CONTRACT_NAME = "svc.run"
_PIPELINE_ID = "default-tier-test"

_FAKE_AI_TOOL_SCRIPT = (
    "#!/usr/bin/env python3\n"
    "import json\n"
    "import sys\n"
    "argv = sys.argv[1:]\n"
    'served = argv[argv.index("--model") + 1] if "--model" in argv else "none"\n'
    'print(json.dumps({"type": "result", "result": served, "model": served}))\n'
)


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double("fake-ai-tool"):
        yield


def _mapping_path(workspace: Path) -> Path:
    return workspace / ".artalized" / "llm_model_mapping.json"


def _fresh_project(e2e_harness, monkeypatch) -> Path:
    """Build a project workspace that holds no model mapping file at all."""
    workspace = e2e_harness.workspace_root
    _mapping_path(workspace).unlink()
    bin_dir = workspace / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "fake-ai-tool"
    tool.write_text(_FAKE_AI_TOOL_SCRIPT)
    tool.chmod(0o755)
    (workspace / ".artalized" / "nodes" / _CONTRACT_NAME).mkdir(parents=True, exist_ok=True)
    contracts_dir = workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{_CONTRACT_NAME}.json").write_text(
        json.dumps({"name": _CONTRACT_NAME, "output": {}})
    )
    bindings_dir = workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    (bindings_dir / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": _PIPELINE_ID,
                    "profile": "default",
                    "ai_tool": "fake-ai-tool",
                    "resolve": {_CONTRACT_NAME: _CONTRACT_NAME},
                }
            }
        )
    )
    monkeypatch.setenv("PATH", f"{bin_dir}:/usr/bin:/bin")
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    return workspace


def _write_three_tier_pipeline(workspace: Path) -> Path:
    nodes = {
        tier: {"type": "agent", "contract": _CONTRACT_NAME, "model": tier}
        for tier in ("haiku", "sonnet", "opus")
    }
    config = {
        "pipeline": {
            "id": _PIPELINE_ID,
            "binding_profile": "default",
            "agent_environment": "ambient",
            "agent_environment_reason": "The fake AI tool cannot isolate.",
            "nodes": nodes,
        }
    }
    path = workspace / f"{_PIPELINE_ID}.yaml"
    path.write_text(yaml.dump(config))
    return path


def _served_models(result) -> dict[str, str]:
    return {
        (run.get("short_id") or run["node_id"]): run["served_model"] for run in result.node_runs()
    }


class TestDefaultModelTiers:
    def test_fresh_project_runs_every_tier_on_its_platform_default(
        self, e2e_harness, monkeypatch
    ) -> None:
        workspace = _fresh_project(e2e_harness, monkeypatch)
        pipeline_path = _write_three_tier_pipeline(workspace)

        validate_pipeline_startup(workspace, pipeline_path, binding_profile="default")
        result = e2e_harness.run(_PIPELINE_ID, pipeline_path, binding_profile="default")

        assert _served_models(result) == dict(DEFAULT_MODEL_IDS)
        assert not _mapping_path(workspace).exists()

    def test_project_override_changes_only_its_alias(self, e2e_harness, monkeypatch) -> None:
        workspace = _fresh_project(e2e_harness, monkeypatch)
        pipeline_path = _write_three_tier_pipeline(workspace)
        _mapping_path(workspace).write_text(json.dumps({"sonnet": "override-sonnet"}))

        result = e2e_harness.run(_PIPELINE_ID, pipeline_path, binding_profile="default")

        assert _served_models(result) == {
            **DEFAULT_MODEL_IDS,
            "sonnet": "override-sonnet",
        }

    def test_unknown_alias_is_still_refused(self, e2e_harness, monkeypatch) -> None:
        workspace = _fresh_project(e2e_harness, monkeypatch)
        pipeline_path = _write_three_tier_pipeline(workspace)
        config = yaml.safe_load(pipeline_path.read_text())
        config["pipeline"]["nodes"]["haiku"]["model"] = "gpt-x"
        pipeline_path.write_text(yaml.dump(config))

        with pytest.raises(PipelineStartupError, match="gpt-x"):
            validate_pipeline_startup(workspace, pipeline_path, binding_profile="default")

    @pytest.mark.parametrize("content", ["{not json", "[]", '{"sonnet": 5}'])
    def test_malformed_override_file_fails_fast(
        self, e2e_harness, monkeypatch, content: str
    ) -> None:
        workspace = _fresh_project(e2e_harness, monkeypatch)
        pipeline_path = _write_three_tier_pipeline(workspace)
        _mapping_path(workspace).write_text(content)

        with pytest.raises((ModelMappingError, PipelineStartupError)):
            validate_pipeline_startup(workspace, pipeline_path, binding_profile="default")


def _write_model_when_pipeline(workspace: Path, extra_nodes: dict) -> Path:
    def switched(literal: str) -> dict:
        return {
            "type": "agent",
            "contract": _CONTRACT_NAME,
            "model": "opus",
            "model_when": {"when": f"nodes.profile.picked == '{literal}'", "model": "haiku"},
            "input": {"after": "${nodes.profile.picked}"},
        }

    nodes = {
        "profile": {"type": "script", "script": "echo folded", "outputs": {"picked": "stdout"}},
        "holds": switched("folded"),
        "does_not_hold": switched("isolated"),
        "each": {
            "type": "fan-out",
            "items": ["one"],
            "input": {"after": "${nodes.profile.picked}"},
        },
        "in_branch": switched("folded") | {"input": {"item": "${nodes.each.output}"}},
        "joined": {"type": "merge", "input": {"after": "${nodes.in_branch.output}"}},
        **extra_nodes,
    }
    path = _write_three_tier_pipeline(workspace)
    config = yaml.safe_load(path.read_text())
    config["pipeline"]["nodes"] = nodes
    path.write_text(yaml.dump(config))
    return path


class TestModelWhen:
    def test_the_condition_picks_the_tier_at_dispatch(self, e2e_harness, monkeypatch) -> None:
        workspace = _fresh_project(e2e_harness, monkeypatch)

        path = _write_model_when_pipeline(workspace, {})
        result = e2e_harness.run(_PIPELINE_ID, path, binding_profile="default")

        served = _served_models(result)
        assert served["holds"] == DEFAULT_MODEL_IDS["haiku"]
        assert served["does_not_hold"] == DEFAULT_MODEL_IDS["opus"]
        assert served["in_branch"] == DEFAULT_MODEL_IDS["haiku"]

    def test_a_node_may_not_inherit_a_tier_that_is_chosen_during_the_run(
        self, e2e_harness, monkeypatch
    ) -> None:
        workspace = _fresh_project(e2e_harness, monkeypatch)
        heir = {
            "type": "agent",
            "contract": _CONTRACT_NAME,
            "context": "shared",
            "input": {"after": "${nodes.holds.output}"},
        }

        with pytest.raises(PipelineStartupError, match="declare 'model:' on this node"):
            validate_pipeline_startup(
                workspace, _write_model_when_pipeline(workspace, {"heir": heir})
            )
