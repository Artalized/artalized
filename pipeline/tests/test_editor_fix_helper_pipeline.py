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

"""Unit tests for the editor fix helper's driver steps (REQ-UI-104 task 03)."""

from __future__ import annotations

import hashlib
import json
import sys
import uuid
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "editor-fix-helper" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import fix_helper_pipeline  # noqa: E402

_PIPELINE_REL = ".artalized/pipelines/demo.yaml"
_BROKEN = "pipeline:\n  id: demo\n  tags: null\n"
_FIXED = "pipeline:\n  id: demo\n  tags: []\n"


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class _Harness:
    def __init__(self, workspace: Path, tmp_path: Path, monkeypatch) -> None:
        self.workspace = workspace
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch

    def seed(self, relative: str, text: str) -> Path:
        path = self.workspace / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def run(
        self, step: str, inputs: dict[str, str], context: str | None = None
    ) -> tuple[int, dict]:
        input_file = self.tmp_path / f"in-{uuid.uuid4().hex}.json"
        output_file = self.tmp_path / f"out-{uuid.uuid4().hex}.json"
        input_file.write_text(json.dumps(inputs), encoding="utf-8")
        self.monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(self.workspace))
        self.monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        self.monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
        if context is None:
            self.monkeypatch.delenv("ARTALIZED_ADDITIONAL_CONTEXT", raising=False)
        else:
            self.monkeypatch.setenv("ARTALIZED_ADDITIONAL_CONTEXT", context)
        code = fix_helper_pipeline.main([step])
        output = json.loads(output_file.read_text(encoding="utf-8")) if output_file.exists() else {}
        return code, output

    def render_inputs(self, **overrides: str) -> dict[str, str]:
        base = {
            "target_path": _PIPELINE_REL,
            "base_text": _BROKEN,
            "base_sha256": _sha(_BROKEN),
            "document": _BROKEN,
            "error_class": "schema_validation",
            "error_message": "x",
            "summary": "s",
            "field": "pipeline.tags",
            "rationale": "r",
            "proposed_content": "",
            "edit": "",
        }
        base.update(overrides)
        return base


@pytest.fixture()
def harness(tmp_path, monkeypatch) -> _Harness:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    return _Harness(workspace.resolve(), tmp_path, monkeypatch)


def _stage_inputs(**overrides: str) -> dict[str, str]:
    base = {
        "error_class": "schema_validation",
        "error_message": "m",
        "target_path": _PIPELINE_REL,
        "document": "",
    }
    base.update(overrides)
    return base


class TestStage:
    def test_reads_target_and_hashes_bytes(self, harness) -> None:
        harness.seed(_PIPELINE_REL, _BROKEN)
        code, out = harness.run("stage", _stage_inputs())
        assert code == 0
        assert out["base_text"] == _BROKEN
        assert out["base_sha256"] == _sha(_BROKEN)
        assert out["document"] == _BROKEN
        assert out["target_path"] == _PIPELINE_REL

    def test_unsaved_document_is_kept_and_absent_target_is_marked(self, harness) -> None:
        code, out = harness.run("stage", _stage_inputs(document="unsaved: 1\n"))
        assert code == 0
        assert out["document"] == "unsaved: 1\n"
        assert out["base_sha256"] == "absent"
        assert out["base_text"] == ""

    @pytest.mark.parametrize(
        "target",
        [
            "",
            "/etc/passwd",
            "../outside.yaml",
            "a/../../outside.yaml",
            "artalized:pipelines/x.yaml",
            ".artalized/packs/artalized/pipelines/x.yaml",
            ".artalized/packs-fetched/artalized/pipelines/x.yaml",
        ],
    )
    def test_refuses_unsafe_targets(self, harness, target: str) -> None:
        code, out = harness.run("stage", _stage_inputs(target_path=target))
        assert code != 0
        assert out == {}

    def test_refuses_unknown_error_class(self, harness) -> None:
        code, _ = harness.run("stage", _stage_inputs(error_class="bogus"))
        assert code != 0

    def test_refuses_symlink_escape(self, harness, tmp_path) -> None:
        outside = tmp_path / "outside.yaml"
        outside.write_text("x", encoding="utf-8")
        link = harness.workspace / "link.yaml"
        link.symlink_to(outside)
        code, _ = harness.run("stage", _stage_inputs(target_path="link.yaml"))
        assert code != 0

    def test_refuses_symlink_into_pack_location(self, harness) -> None:
        pack_dir = harness.workspace / ".artalized" / "packs-fetched" / "p"
        pack_dir.mkdir(parents=True)
        (pack_dir / "x.yaml").write_text("x", encoding="utf-8")
        (harness.workspace / "alias.yaml").symlink_to(pack_dir / "x.yaml")
        code, _ = harness.run("stage", _stage_inputs(target_path="alias.yaml"))
        assert code != 0

    def test_read_only_class_requires_editable_copy(self, harness) -> None:
        harness.seed("other/x.yaml", "x")
        refused, _ = harness.run(
            "stage", _stage_inputs(error_class="read_only_pack", target_path="other/x.yaml")
        )
        harness.seed(_PIPELINE_REL, _BROKEN)
        accepted, _ = harness.run("stage", _stage_inputs(error_class="read_only_pack"))
        assert refused != 0
        assert accepted == 0


_TAGS_FIX = [{"op": "replace_text", "old": "tags: null", "new": "tags: []"}]


def _edit_as_a_contract_conforming_agent_delivers_it(operations: list) -> str:
    """Return `render`'s `edit` input for an agent that writes `operations` as the contract declares.

    The value must first pass the node-exit validation the engine applies to the
    propose agent's writes. `write_output` then stores a non-string value as its
    JSON encoding, and `$ARTALIZED_INPUT_FILE` carries that stored text verbatim.
    """
    from artalized_pipeline.binding import load_contract
    from artalized_pipeline.output_schema import validate_outputs

    contract = load_contract(_REPO_ROOT, "fix-helper-propose", own_pack="artalized")
    validate_outputs(
        contract.output,
        {"summary": "s", "field": "f", "rationale": "r", "edit": operations},
        "propose",
    )
    return json.dumps(operations)


class TestRenderContractShape:
    def test_applies_the_edit_a_contract_conforming_agent_produces(self, harness) -> None:
        edit = _edit_as_a_contract_conforming_agent_delivers_it(_TAGS_FIX)
        code, out = harness.run("render", harness.render_inputs(edit=edit))
        assert code == 0
        assert json.loads(out["proposal"])["proposed_content"] == _FIXED

    def test_double_encoded_edit_is_refused_with_a_clear_message(self, harness, capsys) -> None:
        double_encoded = json.dumps(json.dumps(_TAGS_FIX))
        code, out = harness.run("render", harness.render_inputs(edit=double_encoded))
        assert code != 0
        assert out == {}
        assert "edit must be a list of operations" in capsys.readouterr().err

    @pytest.mark.parametrize("edit", [json.dumps(_TAGS_FIX[0]), json.dumps(json.dumps(_TAGS_FIX))])
    def test_json_that_is_not_a_list_never_counts_as_operations(self, harness, edit: str) -> None:
        code, out = harness.run(
            "render", harness.render_inputs(proposed_content="whole: 1\n", edit=edit)
        )
        assert code == 0
        assert json.loads(out["proposal"])["proposed_content"] == "whole: 1\n"


class TestRenderOperations:
    def test_replace_text(self, harness) -> None:
        edit = json.dumps([{"op": "replace_text", "old": "tags: null", "new": "tags: []"}])
        code, out = harness.run("render", harness.render_inputs(edit=edit))
        proposal = json.loads(out["proposal"])
        assert code == 0
        assert proposal["proposed_content"] == _FIXED
        assert "-  tags: null" in proposal["diff"] and "+  tags: []" in proposal["diff"]
        assert proposal["edited"] is False
        assert proposal["file"] == _PIPELINE_REL

    @pytest.mark.parametrize("old", ["absent-text", "id"])
    def test_replace_text_requires_exactly_one_occurrence(self, harness, old: str) -> None:
        document = _BROKEN + "id: again\n"
        edit = json.dumps([{"op": "replace_text", "old": old, "new": "z"}])
        code, out = harness.run("render", harness.render_inputs(document=document, edit=edit))
        assert code != 0
        assert out == {}

    def test_set_and_delete_on_yaml(self, harness) -> None:
        edit = json.dumps(
            [
                {"op": "set", "path": ["pipeline", "tags"], "value": ["a"]},
                {"op": "delete", "path": ["pipeline", "id"]},
            ]
        )
        code, out = harness.run("render", harness.render_inputs(edit=edit))
        assert code == 0
        assert json.loads(out["proposal"])["proposed_content"] == "pipeline:\n  tags:\n  - a\n"

    def test_set_on_json_target(self, harness) -> None:
        document = '{"opus": "a",}\n'.replace(",}", "}")
        edit = json.dumps([{"op": "set", "path": ["haiku"], "value": "b"}])
        code, out = harness.run(
            "render",
            harness.render_inputs(
                target_path=".artalized/llm_model_mapping.json",
                document=document,
                base_text=document,
                edit=edit,
            ),
        )
        assert code == 0
        assert json.loads(json.loads(out["proposal"])["proposed_content"]) == {
            "opus": "a",
            "haiku": "b",
        }

    def test_set_with_missing_parent_fails(self, harness) -> None:
        edit = json.dumps([{"op": "set", "path": ["nope", "x"], "value": 1}])
        code, _ = harness.run("render", harness.render_inputs(edit=edit))
        assert code != 0

    @pytest.mark.parametrize(
        "edit", ["not json", '[{"op": "frobnicate"}]', "[1]", '"str"', '{"op": "replace_text"}']
    )
    def test_malformed_edits_fail(self, harness, edit: str) -> None:
        code, _ = harness.run("render", harness.render_inputs(edit=edit))
        assert code != 0

    def test_full_proposed_content_wins_and_empty_edit_list_is_noop(self, harness) -> None:
        code, out = harness.run("render", harness.render_inputs(proposed_content="whole: 1\n"))
        assert json.loads(out["proposal"])["proposed_content"] == "whole: 1\n"
        code2, out2 = harness.run("render", harness.render_inputs(edit="[]"))
        assert code == code2 == 0
        assert json.loads(out2["proposal"])["proposed_content"] == _BROKEN
        assert json.loads(out2["proposal"])["diff"] == ""

    def test_unwritten_optional_output_resolving_to_stdout_is_ignored(self, harness) -> None:
        _, out = harness.run(
            "render",
            harness.render_inputs(proposed_content="whole: 1\n", edit="Proposing a fix...\n"),
        )
        assert json.loads(out["proposal"])["proposed_content"] == "whole: 1\n"
        edit = json.dumps([{"op": "replace_text", "old": "tags: null", "new": "tags: []"}])
        _, out = harness.run(
            "render", harness.render_inputs(proposed_content="Proposing a fix...\n", edit=edit)
        )
        assert json.loads(out["proposal"])["proposed_content"] == _FIXED

    def test_neither_content_nor_edit_fails(self, harness) -> None:
        code, _ = harness.run("render", harness.render_inputs())
        assert code != 0

    def test_write_diff_differs_from_diff_when_document_has_unsaved_edits(self, harness) -> None:
        unsaved = _BROKEN.replace("demo", "unsaved")
        edit = json.dumps([{"op": "replace_text", "old": "tags: null", "new": "tags: []"}])
        _, out = harness.run("render", harness.render_inputs(document=unsaved, edit=edit))
        proposal = json.loads(out["proposal"])
        assert proposal["diff"] != proposal["write_diff"]
        assert "+  id: unsaved" in proposal["write_diff"]


class TestRenderLoopBack:
    def test_edited_content_is_adopted_verbatim(self, harness) -> None:
        edit = json.dumps([{"op": "replace_text", "old": "tags: null", "new": "tags: []"}])
        context = json.dumps({"edited_content": "hand: edited\n"})
        code, out = harness.run("render", harness.render_inputs(edit=edit), context=context)
        proposal = json.loads(out["proposal"])
        assert code == 0
        assert proposal["proposed_content"] == "hand: edited\n"
        assert proposal["edited"] is True
        assert "+hand: edited" in proposal["diff"] and "+hand: edited" in proposal["write_diff"]

    def test_engine_wrapped_feedback_is_unwrapped(self, harness) -> None:
        wrapped = (
            "Propose a fix.\n\nA human reviewer rejected your previous output and gave this "
            "feedback -- revise your output accordingly:\n\n"
            + json.dumps({"edited_content": "x: 1\n"})
        )
        _, out = harness.run(
            "render", harness.render_inputs(proposed_content="p: 1\n"), context=wrapped
        )
        assert json.loads(out["proposal"])["proposed_content"] == "x: 1\n"
        _, out = harness.run(
            "render",
            harness.render_inputs(proposed_content="p: 1\n"),
            context=wrapped.replace(json.dumps({"edited_content": "x: 1\n"}), "be careful"),
        )
        assert json.loads(out["proposal"])["rationale"].endswith("Reviewer feedback: be careful")

    @pytest.mark.parametrize(
        "context", ["please be careful", '{"other": 1}', '{"edited_content": 3}', "[1]"]
    )
    def test_free_text_feedback_reemits_previous_proposal(self, harness, context: str) -> None:
        edit = json.dumps([{"op": "replace_text", "old": "tags: null", "new": "tags: []"}])
        code, out = harness.run("render", harness.render_inputs(edit=edit), context=context)
        proposal = json.loads(out["proposal"])
        assert code == 0
        assert proposal["proposed_content"] == _FIXED
        assert proposal["edited"] is False
        assert context in proposal["rationale"]

    def test_render_never_writes(self, harness) -> None:
        target = harness.seed(_PIPELINE_REL, _BROKEN)
        before = target.read_bytes()
        harness.run("render", harness.render_inputs(proposed_content="x: 1\n"))
        assert target.read_bytes() == before


def _approved(content: str, base_text: str = _BROKEN, **overrides) -> str:
    proposal = {
        "error_class": "schema_validation",
        "file": _PIPELINE_REL,
        "proposed_content": content,
        "base_sha256": _sha(base_text) if base_text else "absent",
    }
    proposal.update(overrides)
    return json.dumps(proposal)


@pytest.fixture()
def no_engine(monkeypatch):
    """Replace the engine re-validation so apply unit tests need no subprocess."""
    calls: list[Path] = []

    def fake(target, workspace):
        calls.append(Path(target))
        return False, "still broken"

    monkeypatch.setattr(fix_helper_pipeline.edit_common_mod, "revalidate_pipeline", fake)
    return calls


class TestApply:
    def test_writes_exactly_proposed_content(self, harness, no_engine) -> None:
        target = harness.seed(_PIPELINE_REL, _BROKEN)
        code, out = harness.run("apply", {"upstream_output": _approved(_FIXED)})
        assert code == 0
        assert target.read_text(encoding="utf-8") == _FIXED
        assert out["applied"] == "true"
        assert out["file"] == _PIPELINE_REL
        assert json.loads(out["revalidation"]) == {"ok": False, "report": "still broken"}
        assert not list(target.parent.glob("*.tmp"))

    def test_accepts_gate_wrapper_and_reports_failed_revalidation_without_raising(
        self, harness, no_engine
    ) -> None:
        harness.seed(_PIPELINE_REL, _BROKEN)
        wrapped = json.dumps({"proposal": _approved(_FIXED)})
        code, out = harness.run("apply", {"upstream_output": wrapped})
        assert code == 0
        assert json.loads(out["revalidation"])["ok"] is False

    def test_refuses_on_sha_mismatch_and_writes_nothing(self, harness, no_engine) -> None:
        target = harness.seed(_PIPELINE_REL, "changed: underneath\n")
        code, out = harness.run("apply", {"upstream_output": _approved(_FIXED)})
        assert code != 0
        assert out == {}
        assert target.read_text(encoding="utf-8") == "changed: underneath\n"

    def test_creates_absent_target_when_base_was_absent(self, harness, no_engine) -> None:
        code, _ = harness.run("apply", {"upstream_output": _approved(_FIXED, base_text="")})
        assert code == 0
        assert (harness.workspace / _PIPELINE_REL).read_text(encoding="utf-8") == _FIXED

    def test_json_target_skips_pipeline_revalidation(self, harness, no_engine) -> None:
        rel = ".artalized/llm_model_mapping.json"
        harness.seed(rel, "{,}")
        code, out = harness.run(
            "apply",
            {
                "upstream_output": _approved(
                    "{}\n", base_text="{,}", file=rel, error_class="malformed_mapping_json"
                )
            },
        )
        assert code == 0
        assert out["revalidation"] == ""
        assert no_engine == []

    @pytest.mark.parametrize(
        "file", ["../escape.yaml", "/abs.yaml", ".artalized/packs-fetched/x/y.yaml"]
    )
    def test_rechecks_containment(self, harness, no_engine, file: str) -> None:
        code, _ = harness.run("apply", {"upstream_output": _approved(_FIXED, file=file)})
        assert code != 0

    def test_rejects_unparseable_proposal(self, harness, no_engine) -> None:
        code, _ = harness.run("apply", {"upstream_output": "nonsense"})
        assert code != 0


class TestDispatch:
    def test_unknown_step_exits_nonzero(self) -> None:
        assert fix_helper_pipeline.main(["nope"]) == 1
