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

"""Tests for the binding loader / contract loader (REQ-PIPELINE-039)."""

import json
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.binding import (
    Binding,
    BindingValidationError,
    list_binding_profiles,
    load_binding,
    load_contract,
    mock_workflow_exists,
    parse_pack_workflow,
    resolve_contract_reference,
)


def _write_binding(
    workspace: Path,
    pipeline_id: str,
    profile: str,
    body: dict,
) -> Path:
    bindings = workspace / ".artalized" / "bindings"
    bindings.mkdir(parents=True, exist_ok=True)
    path = bindings / f"{pipeline_id}.{profile}.binding.yaml"
    path.write_text(yaml.dump({"binding": body}))
    return path


def _write_contract_json(workspace: Path, name: str, body: dict) -> Path:
    contracts = workspace / ".artalized" / "contracts"
    contracts.mkdir(parents=True, exist_ok=True)
    path = contracts / f"{name}.json"
    path.write_text(json.dumps(body))
    return path


# ---------------------------------------------------------------------------
# load_binding
# ---------------------------------------------------------------------------


class TestLoadBinding:
    def test_loads_minimal_binding(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        binding = load_binding(tmp_path, "dev", "default")

        assert binding.pipeline == "dev"
        assert binding.profile == "default"
        assert binding.ai_tool == "claude"
        assert binding.resolve == {"analyse": "acme:analyse"}
        # AC-001: streaming defaults to False (blocking) when the flag is absent.
        assert binding.streaming is False

    def test_streaming_flag_true(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "streaming": True,
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        binding = load_binding(tmp_path, "dev", "default")

        assert binding.streaming is True

    def test_streaming_flag_false_explicit(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "streaming": False,
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        binding = load_binding(tmp_path, "dev", "default")

        assert binding.streaming is False

    def test_streaming_non_boolean_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "streaming": "yes",
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "'binding.streaming' must be a boolean" in str(exc.value)

    def test_thinking_budget_default_zero(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        binding = load_binding(tmp_path, "dev", "default")

        assert binding.thinking_budget_tokens == 0

    def test_thinking_budget_positive(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "thinking_budget_tokens": 8000,
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        binding = load_binding(tmp_path, "dev", "default")

        assert binding.thinking_budget_tokens == 8000

    def test_thinking_budget_negative_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "thinking_budget_tokens": -1,
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "'binding.thinking_budget_tokens' must be a non-negative" in str(exc.value)

    def test_thinking_budget_non_integer_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "thinking_budget_tokens": True,
                "resolve": {"analyse": "acme:analyse"},
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "'binding.thinking_budget_tokens' must be a non-negative" in str(exc.value)

    def test_missing_file_raises(self, tmp_path: Path) -> None:
        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "Binding file missing" in str(exc.value)

    def test_top_level_must_have_binding_key(self, tmp_path: Path) -> None:
        bindings = tmp_path / ".artalized" / "bindings"
        bindings.mkdir(parents=True)
        (bindings / "dev.default.binding.yaml").write_text(yaml.dump({"other_key": {}}))

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "top-level 'binding:' key" in str(exc.value)

    def test_mismatched_pipeline_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "wrong",
                "profile": "default",
                "ai_tool": "claude",
                "resolve": {},
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "binding.pipeline" in str(exc.value)

    def test_mismatched_profile_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "mock",
                "ai_tool": "claude",
                "resolve": {},
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "binding.profile" in str(exc.value)

    def test_empty_ai_tool_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "",
                "resolve": {},
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "ai_tool" in str(exc.value)

    def test_omitted_ai_tool_parses_as_none(self, tmp_path: Path) -> None:
        """REQ-PIPELINE-069 AC-001/AC-002: a binding may declare no 'ai_tool'
        at all -- distinct from declaring it as an empty string, which still
        raises. Inheriting from the pack manifest is the caller's job."""
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "streaming": True,
            },
        )

        binding = load_binding(tmp_path, "dev", "default")

        assert binding.ai_tool is None
        assert binding.resolve == {}
        assert binding.streaming is True
        assert binding.streaming_declared is True
        assert binding.thinking_budget_declared is False

    def test_resolve_non_mapping_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "resolve": [],
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "resolve" in str(exc.value)

    def test_resolve_with_empty_value_raises(self, tmp_path: Path) -> None:
        _write_binding(
            tmp_path,
            "dev",
            "default",
            {
                "pipeline": "dev",
                "profile": "default",
                "ai_tool": "claude",
                "resolve": {"analyse": ""},
            },
        )

        with pytest.raises(BindingValidationError) as exc:
            load_binding(tmp_path, "dev", "default")
        assert "non-empty" in str(exc.value)


# ---------------------------------------------------------------------------
# load_contract
# ---------------------------------------------------------------------------


class TestLoadContract:
    def test_loads_full_contract(self, tmp_path: Path) -> None:
        _write_contract_json(
            tmp_path,
            "analyse",
            {
                "name": "analyse",
                "input": "text",
                "output": {"report": {"type": "string"}},
                "description": "Analyse text input",
                "tools": ["write_draft", "write_output"],
            },
        )

        contract = load_contract(tmp_path, "analyse")

        assert contract.name == "analyse"
        assert contract.input == "text"
        assert contract.input_schema == {}
        assert contract.output["report"].type == "string"
        assert contract.description == "Analyse text input"
        assert contract.tools == ["write_draft", "write_output"]

    def test_typed_input_schema_parses(self, tmp_path: Path) -> None:
        # REQ-PIPELINE-053 AC-001: a typed 'input' mapping mirrors the output
        # field shape and is parsed by the same schema machinery -- the
        # legacy bare-string 'input' name stays None for a typed contract.
        _write_contract_json(
            tmp_path,
            "gate",
            {
                "name": "gate",
                "input": {
                    "processed_output": {"type": "string"},
                    "priority": {"type": "number", "required": False},
                },
                "output": {"branch_key": {"type": "string"}},
            },
        )

        contract = load_contract(tmp_path, "gate")

        assert contract.input is None
        assert contract.input_schema["processed_output"].type == "string"
        assert contract.input_schema["processed_output"].required is True
        assert contract.input_schema["priority"].type == "number"
        assert contract.input_schema["priority"].required is False

    def test_typed_input_schema_malformed_raises(self, tmp_path: Path) -> None:
        # AC-001: the typed form is parsed by the output-field schema
        # machinery, so the same malformed-spec errors apply.
        _write_contract_json(
            tmp_path,
            "gate",
            {"name": "gate", "input": {"processed_output": {"type": "not-a-type"}}},
        )

        with pytest.raises(BindingValidationError) as exc:
            load_contract(tmp_path, "gate")
        assert "input" in str(exc.value)

    def test_non_string_non_dict_input_raises(self, tmp_path: Path) -> None:
        # bug-002: a malformed 'input' value that is neither a string (legacy
        # bare name) nor a mapping (typed schema) must fail fast at load time,
        # symmetric with parse_output_schema's explicit rejection of a
        # malformed 'output' value -- not be silently treated as "no input
        # declared".
        _write_contract_json(
            tmp_path,
            "malformed",
            {"name": "malformed", "input": ["text"]},
        )

        with pytest.raises(BindingValidationError) as exc:
            load_contract(tmp_path, "malformed")
        assert "input" in str(exc.value)

    def test_numeric_input_raises(self, tmp_path: Path) -> None:
        # bug-002: same as above for a bare number.
        _write_contract_json(
            tmp_path,
            "malformed-number",
            {"name": "malformed-number", "input": 1},
        )

        with pytest.raises(BindingValidationError) as exc:
            load_contract(tmp_path, "malformed-number")
        assert "input" in str(exc.value)

    def test_legacy_scalar_output_rejected(self, tmp_path: Path) -> None:
        _write_contract_json(
            tmp_path,
            "legacy",
            {"name": "legacy", "input": "text", "output": "report"},
        )

        with pytest.raises(BindingValidationError) as exc:
            load_contract(tmp_path, "legacy")
        assert "output schema" in str(exc.value)

    def test_missing_file_raises(self, tmp_path: Path) -> None:
        with pytest.raises(BindingValidationError) as exc:
            load_contract(tmp_path, "missing")
        assert "Contract file missing" in str(exc.value)

    def test_tools_must_be_list(self, tmp_path: Path) -> None:
        _write_contract_json(
            tmp_path,
            "x",
            {"name": "x", "tools": "not-a-list"},
        )

        with pytest.raises(BindingValidationError) as exc:
            load_contract(tmp_path, "x")
        assert "tools" in str(exc.value)

    def test_optional_fields_default_to_none(self, tmp_path: Path) -> None:
        _write_contract_json(tmp_path, "bare", {"name": "bare"})

        contract = load_contract(tmp_path, "bare")
        assert contract.input is None
        assert contract.input_schema == {}
        assert contract.output == {}
        assert contract.description is None
        assert contract.tools == []


# ---------------------------------------------------------------------------
# list_binding_profiles
# ---------------------------------------------------------------------------


class TestListBindingProfiles:
    def test_empty_when_no_bindings_dir(self, tmp_path: Path) -> None:
        assert list_binding_profiles(tmp_path, "dev") == []

    def test_returns_profiles_for_pipeline(self, tmp_path: Path) -> None:
        bindings = tmp_path / ".artalized" / "bindings"
        bindings.mkdir(parents=True)
        for name in (
            "dev.default.binding.yaml",
            "dev.mock.binding.yaml",
            "dev.staging.binding.yaml",
            "other.default.binding.yaml",
        ):
            (bindings / name).write_text("binding: {}\n")

        assert list_binding_profiles(tmp_path, "dev") == [
            "default",
            "mock",
            "staging",
        ]

    def test_ignores_non_matching_files(self, tmp_path: Path) -> None:
        bindings = tmp_path / ".artalized" / "bindings"
        bindings.mkdir(parents=True)
        (bindings / "README.md").write_text("notes")
        (bindings / "dev.binding.yaml").write_text("not a profile")
        (bindings / "dev.default.binding.yaml").write_text("binding: {}\n")

        assert list_binding_profiles(tmp_path, "dev") == ["default"]


# ---------------------------------------------------------------------------
# parse_pack_workflow
# ---------------------------------------------------------------------------


class TestParsePackWorkflow:
    def test_parses_valid(self) -> None:
        assert parse_pack_workflow("mock:analyse") == ("mock", "analyse")

    def test_rejects_missing_colon(self) -> None:
        with pytest.raises(BindingValidationError):
            parse_pack_workflow("noseparator")

    def test_rejects_empty_pack(self) -> None:
        with pytest.raises(BindingValidationError):
            parse_pack_workflow(":analyse")

    def test_rejects_empty_workflow(self) -> None:
        with pytest.raises(BindingValidationError):
            parse_pack_workflow("mock:")


# ---------------------------------------------------------------------------
# mock_workflow_exists
# ---------------------------------------------------------------------------


class TestMockWorkflowExists:
    def test_returns_true_when_file_present(self, tmp_path: Path) -> None:
        mw = tmp_path / ".artalized" / "mock-workflows"
        mw.mkdir(parents=True)
        (mw / "analyse.yaml").write_text("name: analyse\n")
        assert mock_workflow_exists(tmp_path, "analyse")

    def test_returns_false_when_file_absent(self, tmp_path: Path) -> None:
        assert not mock_workflow_exists(tmp_path, "analyse")


# REQ-UI-117 AC-002: the one contract-to-reference rule the engine and the
# editor's Open skill share.
class TestResolveContractReference:
    def test_explicit_binding_entry_wins(self):
        binding = Binding(
            pipeline="p",
            profile="default",
            resolve={"flow.step": "pack-a:flow/step"},
        )
        assert resolve_contract_reference("flow.step", "pack-b", binding) == "pack-a:flow/step"

    def test_missing_entry_falls_back_to_the_pipelines_own_pack(self):
        binding = Binding(pipeline="p", profile="default", resolve={})
        assert resolve_contract_reference("flow.step", "pack-b", binding) == "pack-b:flow.step"

    def test_no_binding_resolves_into_the_pipelines_own_pack(self):
        assert resolve_contract_reference("flow.step", "pack-b", None) == "pack-b:flow.step"

    def test_pack_qualified_contract_keeps_its_own_pack(self):
        assert resolve_contract_reference("other:flow/step", "pack-b", None) == "other:flow/step"

    def test_no_entry_and_no_pack_is_unresolvable(self):
        assert resolve_contract_reference("flow.step", None, None) is None
