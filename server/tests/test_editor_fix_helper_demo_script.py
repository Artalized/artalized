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

"""Unit coverage for ``demo/scripts/editor_fix_helper_demo.py`` (REQ-UI-104).

The script's wire round-trip is covered by the helper pipeline's own end-to-end
test and the Flutter integration suite; these tests pin the pieces the demo
adds: unwrapping the review gate's proposal, the CLI contract, and the seeded
demo pipelines.
"""

import importlib.util
import json
import sys
from pathlib import Path

import jsonschema
import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
_SCRIPT = _REPO_ROOT / "demo" / "scripts" / "editor_fix_helper_demo.py"

_spec = importlib.util.spec_from_file_location("editor_fix_helper_demo", _SCRIPT)
demo = importlib.util.module_from_spec(_spec)
sys.modules["editor_fix_helper_demo"] = demo
_spec.loader.exec_module(demo)

_PROPOSAL = {
    "error_class": "schema_validation",
    "error_message": "Schema validation failed: x",
    "file": ".artalized/pipelines/a.yaml",
    "field": "pipeline.tags",
    "summary": "Fix",
    "rationale": "Because",
    "diff": "--- a\n+++ b\n",
    "write_diff": "",
    "proposed_content": "x\n",
    "base_sha256": "0" * 64,
    "edited": False,
}


def _gate_chunk(in_band_output: str) -> dict:
    return {"final": True, "content_blocks": [{"type": "review", "in_band_output": in_band_output}]}


class TestProposalOf:
    def test_unwraps_the_render_node_output(self) -> None:
        chunk = _gate_chunk(json.dumps({"proposal": json.dumps(_PROPOSAL)}))
        assert demo._proposal_of(chunk) == _PROPOSAL

    def test_a_gate_without_a_review_block_is_an_error(self) -> None:
        with pytest.raises(RuntimeError, match="no proposal"):
            demo._proposal_of({"final": True, "content_blocks": []})


class TestCommandLine:
    def _parse(self, monkeypatch: pytest.MonkeyPatch, *argv: str) -> None:
        monkeypatch.setattr(sys, "argv", ["editor_fix_helper_demo.py", *argv])
        monkeypatch.setattr(demo.asyncio, "run", lambda coro: coro.close() or 0)
        with pytest.raises(SystemExit) as exit_info:
            demo.main()
        assert exit_info.value.code == 0

    def test_a_class_and_a_decision_are_required(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(sys, "argv", ["editor_fix_helper_demo.py", "--approve"])
        with pytest.raises(SystemExit) as exit_info:
            demo.main()
        assert exit_info.value.code == 2

    def test_decisions_are_mutually_exclusive(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            sys, "argv", ["editor_fix_helper_demo.py", "--class", "edge", "--approve", "--reject"]
        )
        with pytest.raises(SystemExit) as exit_info:
            demo.main()
        assert exit_info.value.code == 2

    def test_non_clearing_is_schema_only(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            sys,
            "argv",
            ["editor_fix_helper_demo.py", "--class", "edge", "--non-clearing", "--approve"],
        )
        with pytest.raises(SystemExit) as exit_info:
            demo.main()
        assert exit_info.value.code == 2

    def test_a_valid_invocation_runs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._parse(monkeypatch, "--class", "schema", "--non-clearing", "--approve")


class TestDemoPipelines:
    @staticmethod
    def _load(name: str) -> dict:
        return yaml.safe_load(
            (_REPO_ROOT / "demo" / "pipelines" / name).read_text(encoding="utf-8")
        )

    def test_schema_targets_are_rejected_by_the_real_pipeline_schema(self) -> None:
        schema = json.loads(
            (_REPO_ROOT / ".artalized" / "schemas" / "pipeline.schema.json").read_text(
                encoding="utf-8"
            )
        )
        for name in ("fix-helper-schema-example.yaml", "fix-helper-nonclearing-example.yaml"):
            with pytest.raises(jsonschema.ValidationError, match="None is not of type 'array'"):
                jsonschema.validate(self._load(name), schema)

    def test_edge_target_references_a_node_that_does_not_exist(self) -> None:
        nodes = self._load("fix-helper-edge-example.yaml")["pipeline"]["nodes"]
        assert "ghost" not in nodes
        assert "${nodes.ghost.output}" in json.dumps(nodes)

    def test_non_clearing_target_carries_the_marker_once(self) -> None:
        text = (
            _REPO_ROOT / "demo" / "pipelines" / "fix-helper-nonclearing-example.yaml"
        ).read_text(encoding="utf-8")
        assert text.count("DEMO-NONCLEARING-OLD") == 1
