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

"""Implicit contract-to-own-pack resolution at pipeline startup.

A binding file earns its keep only where a pack offers alternative
implementations. Where the mapping would be the identity, the pipeline ships no
binding file and startup resolves each contract to
``<the pipeline's own pack>:<contract name>``, taking the executable from the
pack manifest. These tests pin the resolution outcomes and the two refusals that
keep the fallback from being silent: a requested-but-absent profile, and a
pipeline that has no pack to resolve into.
"""

import json
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup

PACK = "example-pack"


def _write_model_mapping(workspace: Path) -> None:
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True, exist_ok=True)
    (artalized / "llm_model_mapping.json").write_text(json.dumps({"sonnet": "claude-sonnet-5-5"}))


def _write_pack_manifest(workspace: Path, ai_tool: str | None = "claude") -> None:
    pack_root = workspace / ".artalized" / "packs" / PACK
    pack_root.mkdir(parents=True, exist_ok=True)
    manifest: dict = {"name": PACK, "supported_artalized_version": ">=0.1.0"}
    if ai_tool is not None:
        manifest["ai_tool"] = ai_tool
    (pack_root / "manifest.json").write_text(json.dumps(manifest))


def _write_pack_node(workspace: Path, node_name: str) -> None:
    """Create the node directory a resolved `<pack>:<node>` reference needs."""
    node_dir = workspace / ".artalized" / "packs" / PACK / "nodes" / node_name
    node_dir.mkdir(parents=True, exist_ok=True)
    (node_dir / "contract.json").write_text(json.dumps({"name": node_name}))


def _pipeline_body(pipeline_id: str, contracts: list[str], **kwargs) -> dict:
    nodes: dict = {"begin": {"type": "start", "run_lane": "main"}}
    for index, contract in enumerate(contracts):
        nodes[f"run{index}"] = {
            "type": "agent",
            "contract": contract,
            "model": "sonnet",
        }
    body: dict = {"id": pipeline_id, "nodes": nodes}
    body.update(kwargs)
    return {"pipeline": body}


def _write_pack_pipeline(workspace: Path, pipeline_id: str, contracts: list[str], **kwargs) -> Path:
    pipelines_dir = workspace / ".artalized" / "packs" / PACK / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    path = pipelines_dir / f"{pipeline_id}.yaml"
    path.write_text(yaml.dump(_pipeline_body(pipeline_id, contracts, **kwargs)))
    for contract in contracts:
        _write_pack_node(workspace, contract)
    return path


def _write_user_pipeline(workspace: Path, pipeline_id: str, contracts: list[str]) -> Path:
    pipelines_dir = workspace / ".artalized" / "pipelines"
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    path = pipelines_dir / f"{pipeline_id}.yaml"
    path.write_text(yaml.dump(_pipeline_body(pipeline_id, contracts)))
    return path


def _write_binding(
    workspace: Path,
    pipeline_id: str,
    profile: str,
    resolve: dict[str, str] | None = None,
    ai_tool: str | None = "claude",
    streaming: bool | None = None,
) -> Path:
    """Write a `<pipeline>.<profile>.binding.yaml`.

    ``ai_tool=None`` and ``resolve=None`` omit those keys entirely rather than
    writing an empty/null value, so a test can write a binding that declares
    only what it changes (REQ-PIPELINE-069) -- the shape a hand-authored file
    omitting a key actually takes.
    """
    body: dict = {"pipeline": pipeline_id, "profile": profile}
    if ai_tool is not None:
        body["ai_tool"] = ai_tool
    if resolve is not None:
        body["resolve"] = resolve
    if streaming is not None:
        body["streaming"] = streaming
    bindings = workspace / ".artalized" / "bindings"
    bindings.mkdir(parents=True, exist_ok=True)
    path = bindings / f"{pipeline_id}.{profile}.binding.yaml"
    path.write_text(yaml.dump({"binding": body}))
    return path


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    _write_model_mapping(tmp_path)
    _write_pack_manifest(tmp_path)
    return tmp_path


class TestAbsentBindingResolvesToOwnPack:
    def test_pipeline_with_no_binding_file_starts(self, workspace: Path):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])

        config = validate_pipeline_startup(workspace, path)

        assert config.nodes[1].skill == f"{PACK}:analyse"

    def test_binding_present_but_omitting_a_contract_resolves_implicitly(self, workspace: Path):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse", "review"])
        _write_binding(workspace, "wrapper", "default", {"analyse": f"{PACK}:other-analyse"})
        _write_pack_node(workspace, "other-analyse")

        config = validate_pipeline_startup(workspace, path)

        skills = {node.id: node.skill for node in config.nodes if node.skill}
        assert skills == {
            "run0": f"{PACK}:other-analyse",
            "run1": f"{PACK}:review",
        }

    def test_logic_node_contract_resolves_implicitly(self, workspace: Path):
        pipelines_dir = workspace / ".artalized" / "packs" / PACK / "pipelines"
        pipelines_dir.mkdir(parents=True, exist_ok=True)
        path = pipelines_dir / "gated.yaml"
        path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "gated",
                        "nodes": {
                            "begin": {"type": "start", "run_lane": "main"},
                            "decide": {
                                "type": "agent_router",
                                "contract": "route",
                                "model": "sonnet",
                                "additional_context": "pick a branch",
                            },
                        },
                    }
                }
            )
        )
        _write_pack_node(workspace, "route")

        config = validate_pipeline_startup(workspace, path)

        assert config.nodes[1].skill == f"{PACK}:route"


class TestExplicitBindingTakesPrecedence:
    def test_explicit_entry_wins_over_implicit_resolution(self, workspace: Path):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(workspace, "wrapper", "default", {"analyse": "other-pack:deep-analyse"})
        node_dir = workspace / ".artalized" / "packs" / "other-pack" / "nodes" / "deep-analyse"
        node_dir.mkdir(parents=True, exist_ok=True)

        config = validate_pipeline_startup(workspace, path)

        assert config.nodes[1].skill == "other-pack:deep-analyse"

    def test_mock_profile_resolves_and_passes_the_mock_agent_guard(self, workspace: Path):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"], binding_profile="mock")
        _write_binding(
            workspace,
            "wrapper",
            "mock",
            {"analyse": "mock:analyse"},
            ai_tool="artalized-mock-agent",
        )
        mock_dir = workspace / ".artalized" / "mock-workflows"
        mock_dir.mkdir(parents=True, exist_ok=True)
        (mock_dir / "analyse.yaml").write_text(yaml.dump({"steps": []}))

        config = validate_pipeline_startup(workspace, path)

        assert config.ai_tool == "artalized-mock-agent"
        assert config.nodes[1].skill == "mock:analyse"

    def test_mock_profile_omitting_a_contract_is_refused(self, workspace: Path):
        """An implicit reference is never `mock:<name>`, so the guard must fire."""
        path = _write_pack_pipeline(
            workspace, "wrapper", ["analyse", "review"], binding_profile="mock"
        )
        _write_binding(
            workspace,
            "wrapper",
            "mock",
            {"analyse": "mock:analyse"},
            ai_tool="artalized-mock-agent",
        )
        mock_dir = workspace / ".artalized" / "mock-workflows"
        mock_dir.mkdir(parents=True, exist_ok=True)
        (mock_dir / "analyse.yaml").write_text(yaml.dump({"steps": []}))

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        assert "requires" in str(exc.value)
        assert f"{PACK}:review" in str(exc.value)


class TestMissingRequestedProfileStillFails:
    def test_requesting_a_profile_the_pipeline_does_not_ship_is_refused(self, workspace: Path):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(workspace, "wrapper", "default", {"analyse": f"{PACK}:analyse"})

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path, binding_profile="staging")

        message = str(exc.value)
        assert "does not ship binding profile 'staging'" in message
        assert "'default'" in message

    def test_a_pipeline_shipping_no_profile_resolves_under_any_request(self, workspace: Path):
        """The refusal above must not swallow the absent-binding case."""
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])

        config = validate_pipeline_startup(workspace, path, binding_profile="staging")

        assert config.nodes[1].skill == f"{PACK}:analyse"


class TestPackManifestSuppliesAiTool:
    def test_manifest_ai_tool_is_used_for_implicit_resolution(self, workspace: Path):
        _write_pack_manifest(workspace, ai_tool="artalized-mock-agent")
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        mock_dir = workspace / ".artalized" / "mock-workflows"
        mock_dir.mkdir(parents=True, exist_ok=True)

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        # The manifest tool reached resolution: the mock-agent guard is what
        # refuses the non-`mock:` implicit reference.
        assert "artalized-mock-agent" in str(exc.value)

    def test_an_explicit_bindings_ai_tool_wins_over_the_manifest(self, workspace: Path):
        _write_pack_manifest(workspace, ai_tool="artalized-mock-agent")
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(
            workspace,
            "wrapper",
            "default",
            {"analyse": f"{PACK}:analyse"},
            ai_tool="claude",
        )

        config = validate_pipeline_startup(workspace, path)

        assert config.ai_tool == "claude"

    def test_a_pack_declaring_no_ai_tool_is_refused(self, workspace: Path):
        _write_pack_manifest(workspace, ai_tool=None)
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        assert "declares no non-empty 'ai_tool'" in str(exc.value)

    def test_a_malformed_manifest_is_refused_with_its_own_cause(self, workspace: Path):
        """A truncated manifest must not be reported as a missing key."""
        manifest = workspace / ".artalized" / "packs" / PACK / "manifest.json"
        manifest.write_text('{"name": "example-pack", "ai_tool": "cla')
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        message = str(exc.value)
        assert "is not valid JSON" in message
        assert "declares no non-empty 'ai_tool'" not in message

    def test_a_manifest_that_is_not_an_object_is_refused_with_its_own_cause(self, workspace: Path):
        manifest = workspace / ".artalized" / "packs" / PACK / "manifest.json"
        manifest.write_text('["example-pack"]')
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        message = str(exc.value)
        assert "must contain a JSON object" in message
        assert "declares no non-empty 'ai_tool'" not in message


class TestPipelineOutsideAnyPackIsRefused:
    def test_user_namespace_pipeline_with_no_binding_is_refused(self, workspace: Path):
        path = _write_user_pipeline(workspace, "homegrown", ["analyse"])

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        message = str(exc.value)
        assert "lives outside any pack" in message
        assert "requires an explicit binding" in message

    def test_a_partial_binding_names_the_binding_file_it_omits_the_contract_from(
        self, workspace: Path
    ):
        """An operator who already wrote a binding is told which entry is missing."""
        path = _write_user_pipeline(workspace, "homegrown", ["analyse", "review"])
        _write_binding(workspace, "homegrown", "default", {"analyse": f"{PACK}:analyse"})
        _write_pack_node(workspace, "analyse")

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        message = str(exc.value)
        assert "contract 'review' is not mapped in binding" in message
        assert "homegrown.default.binding.yaml" in message
        assert "requires an explicit binding" not in message

    def test_user_namespace_pipeline_with_a_binding_still_starts(self, workspace: Path):
        path = _write_user_pipeline(workspace, "homegrown", ["analyse"])
        _write_binding(workspace, "homegrown", "default", {"analyse": f"{PACK}:analyse"})
        _write_pack_node(workspace, "analyse")

        config = validate_pipeline_startup(workspace, path)

        assert config.nodes[1].skill == f"{PACK}:analyse"


class TestImplicitResolutionIsReported:
    def test_one_log_line_per_implicitly_resolved_contract(self, workspace: Path, capsys):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse", "review"])

        validate_pipeline_startup(workspace, path)

        lines = [
            line
            for line in capsys.readouterr().err.splitlines()
            if line.startswith("binding:") and "resolved implicitly" in line
        ]
        assert len(lines) == 2
        assert "node 'run0' contract 'analyse'" in lines[0]
        assert f"resolved implicitly to '{PACK}:analyse'" in lines[0]
        assert "node 'run1' contract 'review'" in lines[1]
        assert f"resolved implicitly to '{PACK}:review'" in lines[1]

    def test_an_explicitly_bound_contract_emits_no_line(self, workspace: Path, capsys):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(workspace, "wrapper", "default", {"analyse": f"{PACK}:analyse"})

        validate_pipeline_startup(workspace, path)

        assert "resolved implicitly" not in capsys.readouterr().err


class TestBindingOmittingAiToolInheritsFromManifest:
    """REQ-PIPELINE-069 AC-001/AC-002: a binding that omits `ai_tool` inherits
    it from the pipeline's owning pack manifest, exactly like a pipeline that
    ships no binding at all."""

    def test_binding_omitting_ai_tool_inherits_pack_manifest_ai_tool(self, workspace: Path):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(
            workspace,
            "wrapper",
            "default",
            resolve={"analyse": f"{PACK}:analyse"},
            ai_tool=None,
        )

        config = validate_pipeline_startup(workspace, path)

        assert config.ai_tool == "claude"
        assert config.nodes[1].skill == f"{PACK}:analyse"

    def test_binding_declaring_only_streaming_is_valid(self, workspace: Path):
        """No `ai_tool`, no `resolve`: the run applies the runtime value and
        resolves every contract through the identity default."""
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(
            workspace,
            "wrapper",
            "default",
            resolve=None,
            ai_tool=None,
            streaming=True,
        )

        config = validate_pipeline_startup(workspace, path)

        assert config.ai_tool == "claude"
        assert config.streaming is True
        assert config.nodes[1].skill == f"{PACK}:analyse"


class TestStartupReportsResolutionLayers:
    """REQ-PIPELINE-069 AC-003: startup reports the effective ai_tool,
    streaming and thinking_budget_tokens together with the layer each was
    resolved from."""

    def test_reports_pack_manifest_layer_when_no_binding_ships(self, workspace: Path, capsys):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])

        validate_pipeline_startup(workspace, path)

        err = capsys.readouterr().err
        assert "resolved ai_tool='claude' (from pack manifest)" in err
        assert "streaming=False (from built-in default)" in err
        assert "thinking_budget_tokens=0 (from built-in default)" in err

    def test_reports_binding_file_layer_when_binding_declares_ai_tool(
        self, workspace: Path, capsys
    ):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(
            workspace,
            "wrapper",
            "default",
            resolve={"analyse": f"{PACK}:analyse"},
            ai_tool="claude",
            streaming=True,
        )

        validate_pipeline_startup(workspace, path)

        err = capsys.readouterr().err
        assert "resolved ai_tool='claude' (from binding file)" in err
        assert "streaming=True (from binding file)" in err
        assert "thinking_budget_tokens=0 (from built-in default)" in err

    def test_reports_pack_manifest_layer_when_binding_omits_ai_tool(self, workspace: Path, capsys):
        path = _write_pack_pipeline(workspace, "wrapper", ["analyse"])
        _write_binding(
            workspace,
            "wrapper",
            "default",
            resolve=None,
            ai_tool=None,
            streaming=True,
        )

        validate_pipeline_startup(workspace, path)

        err = capsys.readouterr().err
        assert "resolved ai_tool='claude' (from pack manifest)" in err
        assert "streaming=True (from binding file)" in err


class TestNonPackBindingMustDeclareAiTool:
    """REQ-PIPELINE-069 AC-004: a pipeline outside any pack has no manifest to
    inherit `ai_tool` from, so a binding that omits it is refused by name,
    not left to fail some other way."""

    def test_binding_omitting_ai_tool_outside_any_pack_is_refused(self, workspace: Path):
        path = _write_user_pipeline(workspace, "homegrown", ["analyse"])
        _write_binding(
            workspace,
            "homegrown",
            "default",
            resolve={"analyse": f"{PACK}:analyse"},
            ai_tool=None,
        )
        _write_pack_node(workspace, "analyse")

        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(workspace, path)

        message = str(exc.value)
        assert "omits 'ai_tool'" in message
        assert "lives outside any pack" in message
        assert "homegrown.default.binding.yaml" in message
