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

"""Unit coverage for the pack contract diff that classifies an update."""

import json
from pathlib import Path

from artalized_pipeline.pack_contract_diff import (
    CONTRACT_UNREADABLE,
    INPUT_DECLARATION_CHANGED,
    NODE_REMOVED,
    OUTPUT_FIELD_NEWLY_REQUIRED,
    OUTPUT_FIELD_REMOVED,
    OUTPUT_TYPE_NARROWED,
    diff_pack_contracts,
    read_installed_contracts,
    read_source_contracts,
)


def _write_installed_contract(pack_root: Path, node: str, contract: dict | str) -> None:
    """Write a node contract into an installed pack namespace."""
    node_dir = pack_root / "nodes" / node
    node_dir.mkdir(parents=True, exist_ok=True)
    body = contract if isinstance(contract, str) else json.dumps(contract)
    (node_dir / "contract.json").write_text(body)


def _write_flat_source_contract(pack_dir: Path, node: str, contract: dict | str) -> None:
    """Write a node contract into a pack source's flat `contracts/` directory."""
    contracts_dir = pack_dir / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    body = contract if isinstance(contract, str) else json.dumps(contract)
    (contracts_dir / f"{node}.json").write_text(body)


def _diff(tmp_path: Path, installed: dict, incoming: dict):
    """Diff one node's before/after contract through the on-disk readers."""
    pack_root = tmp_path / "workspace" / ".artalized" / "packs" / "alpha"
    source = tmp_path / "source" / "alpha"
    _write_installed_contract(pack_root, "review", installed)
    _write_flat_source_contract(source, "review", incoming)
    return diff_pack_contracts(
        "alpha",
        "1.0.0",
        "2.0.0",
        read_installed_contracts(pack_root),
        read_source_contracts(source),
    )


def _contract(output: dict, declared_input: str = "text") -> dict:
    return {"name": "review", "input": declared_input, "output": output}


class TestBreakingChanges:
    """Every change kind AC-002 calls breaking is detected as such."""

    def test_removed_output_field_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"score": {"type": "number"}, "note": {"type": "string"}}),
            _contract({"score": {"type": "number"}}),
        )

        assert diff.is_breaking()
        assert [change.kind for change in diff.breaking] == [OUTPUT_FIELD_REMOVED]
        assert "note" in diff.breaking[0].detail

    def test_narrowed_output_type_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"score": {"type": "string"}}),
            _contract({"score": {"type": "number"}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_TYPE_NARROWED]
        assert "string -> number" in diff.breaking[0].detail

    def test_constraining_a_free_type_into_an_enum_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"decision": {"type": "string"}}),
            _contract({"decision": {"type": "enum", "values": ["yes", "no"]}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_TYPE_NARROWED]

    def test_dropping_an_enum_value_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"decision": {"type": "enum", "values": ["yes", "no", "defer"]}}),
            _contract({"decision": {"type": "enum", "values": ["yes", "no"]}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_TYPE_NARROWED]

    def test_retyping_an_enum_to_object_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"decision": {"type": "enum", "values": ["yes", "no"]}}),
            _contract({"decision": {"type": "object"}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_TYPE_NARROWED]

    def test_retyping_an_enum_to_list_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"decision": {"type": "enum", "values": ["yes", "no"]}}),
            _contract({"decision": {"type": "list"}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_TYPE_NARROWED]

    def test_retyping_a_numeric_enum_to_string_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"score": {"type": "enum", "values": [1, 2]}}),
            _contract({"score": {"type": "string"}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_TYPE_NARROWED]

    def test_optional_field_turning_required_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"note": {"type": "string", "required": False}}),
            _contract({"note": {"type": "string"}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_FIELD_NEWLY_REQUIRED]
        assert "optional into required" in diff.breaking[0].detail

    def test_added_required_field_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"score": {"type": "number"}}),
            _contract({"score": {"type": "number"}, "verdict": {"type": "string"}}),
        )

        assert [change.kind for change in diff.breaking] == [OUTPUT_FIELD_NEWLY_REQUIRED]
        assert "new and required" in diff.breaking[0].detail

    def test_changed_input_declaration_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"score": {"type": "number"}}, declared_input="text"),
            _contract({"score": {"type": "number"}}, declared_input="diff"),
        )

        assert [change.kind for change in diff.breaking] == [INPUT_DECLARATION_CHANGED]

    def test_removed_input_declaration_is_breaking(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"score": {"type": "number"}}, declared_input="text"),
            {"name": "review", "output": {"score": {"type": "number"}}},
        )

        assert [change.kind for change in diff.breaking] == [INPUT_DECLARATION_CHANGED]

    def test_removed_node_is_breaking(self, tmp_path):
        pack_root = tmp_path / "ws" / ".artalized" / "packs" / "alpha"
        source = tmp_path / "src" / "alpha"
        _write_installed_contract(pack_root, "review", _contract({}))
        _write_installed_contract(pack_root, "summarize", _contract({}))
        _write_flat_source_contract(source, "review", _contract({}))

        diff = diff_pack_contracts(
            "alpha",
            "1.0.0",
            "2.0.0",
            read_installed_contracts(pack_root),
            read_source_contracts(source),
        )

        assert [change.kind for change in diff.breaking] == [NODE_REMOVED]
        assert diff.breaking[0].node == "summarize"

    def test_every_affected_node_and_kind_appears_in_the_summary(self, tmp_path):
        pack_root = tmp_path / "ws" / ".artalized" / "packs" / "alpha"
        source = tmp_path / "src" / "alpha"
        _write_installed_contract(pack_root, "review", _contract({"note": {"type": "string"}}))
        _write_installed_contract(pack_root, "score", _contract({"value": {"type": "string"}}))
        _write_flat_source_contract(source, "review", _contract({}))
        _write_flat_source_contract(source, "score", _contract({"value": {"type": "number"}}))

        diff = diff_pack_contracts(
            "alpha",
            "1.0.0",
            "2.0.0",
            read_installed_contracts(pack_root),
            read_source_contracts(source),
        )
        summary = diff.summary()

        assert "review" in summary
        assert "score" in summary
        assert OUTPUT_FIELD_REMOVED in summary
        assert OUTPUT_TYPE_NARROWED in summary


class TestCompatibleChanges:
    """Everything AC-002 calls compatible leaves the verdict empty."""

    def test_description_edit_is_compatible(self, tmp_path):
        installed = _contract({"score": {"type": "number"}})
        installed["description"] = "before"
        incoming = _contract({"score": {"type": "number"}})
        incoming["description"] = "after"

        diff = _diff(tmp_path, installed, incoming)

        assert not diff.is_breaking()
        assert diff.summary() == ""

    def test_added_optional_output_field_is_compatible(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"score": {"type": "number"}}),
            _contract(
                {
                    "score": {"type": "number"},
                    "note": {"type": "string", "required": False},
                }
            ),
        )

        assert not diff.is_breaking()

    def test_required_field_turning_optional_is_compatible(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"note": {"type": "string"}}),
            _contract({"note": {"type": "string", "required": False}}),
        )

        assert not diff.is_breaking()

    def test_relaxing_an_enum_into_its_base_type_is_compatible(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"decision": {"type": "enum", "values": ["yes", "no"]}}),
            _contract({"decision": {"type": "string"}}),
        )

        assert not diff.is_breaking()

    def test_adding_an_enum_value_is_compatible(self, tmp_path):
        diff = _diff(
            tmp_path,
            _contract({"decision": {"type": "enum", "values": ["yes", "no"]}}),
            _contract({"decision": {"type": "enum", "values": ["yes", "no", "defer"]}}),
        )

        assert not diff.is_breaking()

    def test_added_node_is_compatible(self, tmp_path):
        pack_root = tmp_path / "ws" / ".artalized" / "packs" / "alpha"
        source = tmp_path / "src" / "alpha"
        _write_installed_contract(pack_root, "review", _contract({}))
        _write_flat_source_contract(source, "review", _contract({}))
        _write_flat_source_contract(source, "summarize", _contract({}))

        diff = diff_pack_contracts(
            "alpha",
            "1.0.0",
            "2.0.0",
            read_installed_contracts(pack_root),
            read_source_contracts(source),
        )

        assert not diff.is_breaking()

    def test_a_pack_with_no_contracts_at_all_is_compatible(self, tmp_path):
        pack_root = tmp_path / "ws" / ".artalized" / "packs" / "alpha"
        pack_root.mkdir(parents=True)
        source = tmp_path / "src" / "alpha"
        source.mkdir(parents=True)

        diff = diff_pack_contracts(
            "alpha",
            "1.0.0",
            "2.0.0",
            read_installed_contracts(pack_root),
            read_source_contracts(source),
        )

        assert not diff.is_breaking()


class TestUnclassifiableContracts:
    """A contract that cannot be compared fails closed, but only when it changed."""

    def test_a_changed_unparseable_contract_is_breaking(self, tmp_path):
        diff = _diff(tmp_path, _contract({"score": {"type": "number"}}), "{not json")

        assert [change.kind for change in diff.breaking] == [CONTRACT_UNREADABLE]

    def test_an_unchanged_unparseable_contract_refuses_nothing(self, tmp_path):
        diff = _diff(tmp_path, "{not json", "{not json")

        assert not diff.is_breaking()


class TestContractReaders:
    """The readers mirror the layouts deploy writes from and to."""

    def test_a_node_bundle_wins_over_a_flat_contract_of_the_same_name(self, tmp_path):
        source = tmp_path / "src" / "alpha"
        _write_flat_source_contract(source, "review", _contract({}, "flat"))
        bundle = source / "nodes" / "review"
        bundle.mkdir(parents=True)
        (bundle / "contract.json").write_text(json.dumps(_contract({}, "bundle")))

        contracts = read_source_contracts(source)

        assert contracts["review"].input == "bundle"

    def test_a_node_bundle_without_a_contract_erases_the_flat_one(self, tmp_path):
        source = tmp_path / "src" / "alpha"
        _write_flat_source_contract(source, "review", _contract({}, "flat"))
        bundle = source / "nodes" / "review"
        bundle.mkdir(parents=True)
        (bundle / "node.yaml").write_text("name: review\n")

        assert read_source_contracts(source) == {}

    def test_a_bundle_that_drops_its_contract_reads_as_a_removed_node(self, tmp_path):
        pack_root = tmp_path / "ws" / ".artalized" / "packs" / "alpha"
        source = tmp_path / "src" / "alpha"
        _write_installed_contract(pack_root, "review", _contract({}))
        _write_flat_source_contract(source, "review", _contract({}))
        bundle = source / "nodes" / "review"
        bundle.mkdir(parents=True)
        (bundle / "node.yaml").write_text("name: review\n")

        diff = diff_pack_contracts(
            "alpha",
            "1.0.0",
            "2.0.0",
            read_installed_contracts(pack_root),
            read_source_contracts(source),
        )

        assert [change.kind for change in diff.breaking] == [NODE_REMOVED]

    def test_an_uninstalled_pack_reads_as_no_contracts(self, tmp_path):
        assert read_installed_contracts(tmp_path / "absent") == {}

    def test_a_node_without_a_contract_is_skipped(self, tmp_path):
        pack_root = tmp_path / "ws" / ".artalized" / "packs" / "alpha"
        (pack_root / "nodes" / "scripted").mkdir(parents=True)
        (pack_root / "nodes" / "scripted" / "node.yaml").write_text("name: scripted\n")

        assert read_installed_contracts(pack_root) == {}
