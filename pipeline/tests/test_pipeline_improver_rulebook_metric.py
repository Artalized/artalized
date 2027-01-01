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

"""Unit tests for the pipeline improver's rulebook-violation metric (bug-009).

`improver_measure._count_rulebook_violations` used to hardcode a single (and
subtly wrong) R1-only check regardless of which rulebook was actually
supplied. These tests exercise the fix directly against the real shipped
rulebook and against a trimmed custom one, without spinning up a measurement
run.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-improver"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_measure as measure_mod  # noqa: E402

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_RULEBOOK = (
    _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "rulebook.md"
)


def _write_pipeline(tmp_path: Path, nodes: dict, *, binding_profile: str | None = None) -> Path:
    import yaml

    doc: dict = {"pipeline": {"id": "x", "nodes": nodes}}
    if binding_profile is not None:
        doc["pipeline"]["binding_profile"] = binding_profile
    path = tmp_path / "target.yaml"
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    return path


class TestR1LabelDistinctFromId:
    def test_missing_label_is_a_violation(self, tmp_path: Path) -> None:
        path = _write_pipeline(tmp_path, {"a": {"type": "script"}}, binding_profile="mock")
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 1

    def test_label_equal_to_id_is_still_a_violation(self, tmp_path: Path) -> None:
        """The original bug: a label equal to the node's own id was never checked."""
        path = _write_pipeline(
            tmp_path, {"a": {"type": "script", "label": "a"}}, binding_profile="mock"
        )
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 1

    def test_label_distinct_from_id_passes(self, tmp_path: Path) -> None:
        path = _write_pipeline(
            tmp_path, {"a": {"type": "script", "label": "Node A"}}, binding_profile="mock"
        )
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 0


class TestRuleAppliesOnlyWhenSupplied:
    def test_editing_custom_rulebook_changes_the_measured_metric(self, tmp_path: Path) -> None:
        """A user-supplied rulebook must be able to move this metric -- the original bug
        made every rulebook-category hypothesis compare 0 against 0 regardless of which
        rules the caller actually supplied."""
        pipeline_path = _write_pipeline(tmp_path, {"a": {"type": "script", "label": "a"}})

        rulebook_without_r1 = tmp_path / "rulebook.md"
        rulebook_without_r1.write_text("R5. Set binding_profile explicitly.\n", encoding="utf-8")
        assert (
            measure_mod._count_rulebook_violations(pipeline_path, rulebook_without_r1) == 1
        )  # R5 only

        rulebook_with_r1 = tmp_path / "rulebook2.md"
        rulebook_with_r1.write_text(
            "R1. Every node declares a label distinct from its id.\n"
            "R5. Set binding_profile explicitly.\n",
            encoding="utf-8",
        )
        assert (
            measure_mod._count_rulebook_violations(pipeline_path, rulebook_with_r1) == 2
        )  # R1 + R5

    def test_no_rulebook_given_applies_every_static_check(self, tmp_path: Path) -> None:
        pipeline_path = _write_pipeline(tmp_path, {"a": {"type": "script", "label": "a"}})
        assert measure_mod._count_rulebook_violations(pipeline_path, None) == 2  # R1 + R5


class TestR5BindingProfile:
    def test_unset_binding_profile_is_a_violation(self, tmp_path: Path) -> None:
        path = _write_pipeline(tmp_path, {"a": {"type": "script", "label": "Node A"}})
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 1

    def test_explicit_binding_profile_passes(self, tmp_path: Path) -> None:
        path = _write_pipeline(
            tmp_path, {"a": {"type": "script", "label": "Node A"}}, binding_profile="mock"
        )
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 0


class TestR3AgentTypedOutputs:
    """bug-019: the engine parses an agent's typed schema from `outputs:`, never `output:`,
    and a contract-based agent (`contract:` set) sources its schema from the contract file
    rather than declaring `outputs:` inline at all."""

    def test_inline_agent_node_with_untyped_outputs_is_a_violation(self, tmp_path: Path) -> None:
        path = _write_pipeline(
            tmp_path,
            {"a": {"type": "agent", "label": "Node A", "outputs": {"result": "text"}}},
            binding_profile="mock",
        )
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 1

    def test_inline_agent_node_with_typed_outputs_passes(self, tmp_path: Path) -> None:
        path = _write_pipeline(
            tmp_path,
            {"a": {"type": "agent", "label": "Node A", "outputs": {"result": {"type": "string"}}}},
            binding_profile="mock",
        )
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 0

    def test_contract_based_agent_node_is_compliant_with_no_inline_outputs(
        self, tmp_path: Path
    ) -> None:
        """The original bug: a contract agent has no `outputs:` key at all (the engine
        rejects one on a contract-based node), so every contract agent counted as a
        violation, and the only 'fix' the metric responded to was a no-op or invalid key."""
        path = _write_pipeline(
            tmp_path,
            {"a": {"type": "agent", "label": "Node A", "contract": "some-contract"}},
            binding_profile="mock",
        )
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 0


class TestR8PlaceholderIds:
    def test_placeholder_pipeline_id_is_a_violation(self, tmp_path: Path) -> None:
        import yaml

        doc = {
            "pipeline": {
                "id": "todo",
                "binding_profile": "mock",
                "nodes": {"a": {"type": "script", "label": "Node A"}},
            }
        }
        path = tmp_path / "target.yaml"
        path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 1

    def test_descriptive_pipeline_id_passes(self, tmp_path: Path) -> None:
        path = _write_pipeline(
            tmp_path, {"a": {"type": "script", "label": "Node A"}}, binding_profile="mock"
        )
        assert measure_mod._count_rulebook_violations(path, _DEFAULT_RULEBOOK) == 0


if __name__ == "__main__":  # pragma: no cover
    import pytest

    raise SystemExit(pytest.main([__file__, "-q"]))


def _guard_pipeline(tmp_path: Path, name: str, nodes: dict) -> Path:
    import yaml

    path = tmp_path / name
    path.write_text(
        yaml.safe_dump({"pipeline": {"id": "x", "nodes": nodes}}, sort_keys=False), encoding="utf-8"
    )
    return path


_PRINCIPLES_TEXT = "Never merge without approval. Always report the chosen strategy."
_PRINCIPLES = {"type": "agent", "label": "Principles", "prompt": _PRINCIPLES_TEXT}
_WORKER = {
    "type": "agent",
    "label": "Worker",
    "prompt": "Do the work.",
    "outputs": {"result": {"type": "text"}},
}


class TestR9RuleGuard:
    """R9: a node that declares no output and states rules is never dropped without its text."""

    def _violations(
        self, tmp_path: Path, variant_nodes: dict, rulebook: Path | None = None
    ) -> list:
        original = _guard_pipeline(
            tmp_path, "original.yaml", {"principles": _PRINCIPLES, "worker": _WORKER}
        )
        variant = _guard_pipeline(tmp_path, "variant.yaml", variant_nodes)
        return measure_mod._rule_guard_violations(variant, original, tmp_path, rulebook, False)

    def test_removed_no_output_node_is_a_violation_naming_rule_and_node(
        self, tmp_path: Path
    ) -> None:
        violations = self._violations(tmp_path, {"worker": _WORKER}, _DEFAULT_RULEBOOK)
        assert [(v["rule"], v["node"]) for v in violations] == [("R9", "principles")]

    def test_emptied_node_is_a_violation(self, tmp_path: Path) -> None:
        emptied = dict(_PRINCIPLES, prompt="")
        violations = self._violations(
            tmp_path, {"principles": emptied, "worker": _WORKER}, _DEFAULT_RULEBOOK
        )
        assert [v["node"] for v in violations] == ["principles"]

    def test_text_carried_onto_another_node_is_not_a_violation(self, tmp_path: Path) -> None:
        carrying = dict(_WORKER, additional_context=f"Rules:\n  {_PRINCIPLES_TEXT}")
        assert self._violations(tmp_path, {"worker": carrying}, _DEFAULT_RULEBOOK) == []

    def test_unchanged_pipeline_is_not_a_violation(self, tmp_path: Path) -> None:
        assert (
            self._violations(
                tmp_path, {"principles": _PRINCIPLES, "worker": _WORKER}, _DEFAULT_RULEBOOK
            )
            == []
        )

    def test_removed_node_that_declares_an_output_is_not_a_violation(self, tmp_path: Path) -> None:
        original = _guard_pipeline(
            tmp_path, "original.yaml", {"principles": _PRINCIPLES, "worker": _WORKER}
        )
        variant = _guard_pipeline(tmp_path, "variant.yaml", {"principles": _PRINCIPLES})
        assert (
            measure_mod._rule_guard_violations(
                variant, original, tmp_path, _DEFAULT_RULEBOOK, False
            )
            == []
        )

    def test_custom_rulebook_without_r9_does_not_apply_it(self, tmp_path: Path) -> None:
        rulebook = tmp_path / "rulebook.md"
        rulebook.write_text("R1. Every node declares a label.\n", encoding="utf-8")
        assert self._violations(tmp_path, {"worker": _WORKER}, rulebook) == []

    def test_harness_measurement_is_not_compared(self, tmp_path: Path) -> None:
        original = _guard_pipeline(
            tmp_path, "original.yaml", {"principles": _PRINCIPLES, "worker": _WORKER}
        )
        variant = _guard_pipeline(tmp_path, "variant.yaml", {"worker": _WORKER})
        assert (
            measure_mod._rule_guard_violations(variant, original, tmp_path, _DEFAULT_RULEBOOK, True)
            == []
        )

    def test_prompt_file_text_is_the_rule_text(self, tmp_path: Path) -> None:
        prompts = tmp_path / "packs" / "demo" / "prompts"
        prompts.mkdir(parents=True)
        (prompts / "rules.md").write_text(_PRINCIPLES_TEXT, encoding="utf-8")
        filed = {
            "type": "agent",
            "label": "Principles",
            "prompt_file": "demo:prompts/rules.md",
            "additional_context": "Applies to every node.",
        }
        inline = {**filed, "prompt": _PRINCIPLES_TEXT}
        del inline["prompt_file"]
        with_file = _guard_pipeline(tmp_path, "file.yaml", {"principles": filed, "worker": _WORKER})
        with_text = _guard_pipeline(
            tmp_path, "text.yaml", {"principles": inline, "worker": _WORKER}
        )
        dropped = _guard_pipeline(
            tmp_path,
            "dropped.yaml",
            {"worker": dict(_WORKER, additional_context="Applies to every node.")},
        )

        def violating_nodes(variant: Path, original: Path) -> list[str]:
            violations = measure_mod._rule_guard_violations(
                variant, original, tmp_path, _DEFAULT_RULEBOOK, False
            )
            return [violation["node"] for violation in violations]

        assert violating_nodes(dropped, with_file) == ["principles"]
        assert violating_nodes(with_file, with_text) == []
        assert violating_nodes(with_text, with_file) == []

    def test_contract_bundle_text_is_the_rule_text(self, tmp_path: Path) -> None:
        self._assert_bundle_text_is_the_rule_text(tmp_path, Path("packs") / "demo")

    def test_installed_pack_bundle_text_is_the_rule_text(self, tmp_path: Path) -> None:
        self._assert_bundle_text_is_the_rule_text(
            tmp_path, Path(".artalized") / "packs-fetched" / "demo"
        )

    def _assert_bundle_text_is_the_rule_text(self, tmp_path: Path, pack_root: Path) -> None:
        bundle = tmp_path / pack_root / "nodes" / "family" / "principles"
        bundle.mkdir(parents=True)
        (bundle / "context.md").write_text(
            "Intro\n<!-- FRAGMENT-REFERENCE-PLACEHOLDER -->\n", encoding="utf-8"
        )
        (bundle / "node.yaml").write_text("fragment: grp/principles.md\n", encoding="utf-8")
        fragments = tmp_path / ".hidden" / "fragments" / "grp"
        fragments.mkdir(parents=True)
        (fragments / "principles.md").write_text("Rule one.\nRule two.\n", encoding="utf-8")
        contracts = tmp_path / pack_root / "contracts"
        contracts.mkdir()
        (contracts / "family.principles.json").write_text('{"output": {}}', encoding="utf-8")

        contract_node = {"type": "agent", "label": "Principles", "contract": "family.principles"}
        original = _guard_pipeline(
            tmp_path, "original.yaml", {"principles": contract_node, "worker": _WORKER}
        )
        dropped = _guard_pipeline(tmp_path, "dropped.yaml", {"worker": _WORKER})
        carried = _guard_pipeline(
            tmp_path,
            "carried.yaml",
            {"worker": dict(_WORKER, additional_context="Intro Rule one. Rule two.")},
        )
        assert [
            v["node"]
            for v in measure_mod._rule_guard_violations(dropped, original, tmp_path, None, False)
        ] == ["principles"]
        assert measure_mod._rule_guard_violations(carried, original, tmp_path, None, False) == []
