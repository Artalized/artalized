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

"""Tests for the improver behaviour inventory (REQ-PLATFORM-061 task 02)."""

from __future__ import annotations

import sys
from pathlib import Path

import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(
    0, str(_REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts")
)

import improver_findings as findings  # noqa: E402
import improver_inventory as inventory  # noqa: E402

_DOC = {
    "pipeline": {
        "id": "t",
        "nodes": {
            "draft": {
                "type": "agent",
                "outputs": {"summary": {"type": "string"}},
                "prompt": "Then run git commit and gh pr create.",
            },
            "gate": {"type": "review"},
            "extra": {"type": "script", "when": "x", "retry": {"max": 2}},
        },
    }
}


def _trace(**overrides):
    trace = {
        "files_written": [],
        "git_operations": {
            "commits": [],
            "local_refs": [],
            "remote_pushes": [],
            "pull_requests": [],
        },
        "declared_outputs": {"draft": {"summary": "hello"}},
        "human_interactions": [
            {"node_label": "gate", "status": "approved", "content": "", "response": None}
        ],
        "decision_points": [{"node": "extra", "kind": "gated", "ran": True, "attempts": 1}],
        "node_statuses": {},
    }
    trace.update(overrides)
    return trace


def _ids(effects):
    return {effect["id"]: effect for effect in effects}


def test_derives_every_kind(tmp_path) -> None:
    ids = _ids(inventory.derive_declared_effects(_DOC, tmp_path))
    assert "declared_output:draft:summary" in ids
    assert "human_interaction:gate:interaction" in ids
    assert "decision_point:extra:gate" in ids and "decision_point:extra:retry" in ids
    assert "git_operation:run:commit" in ids and "pull_request:run:pull_request" in ids
    assert ids["declared_output:draft:summary"]["source"] == "node_instructions"


def test_intents_stated_in_a_prompt_file_are_declared_effects(tmp_path) -> None:
    (tmp_path / "ship.md").write_text("Then run git push.", encoding="utf-8")
    doc = {"pipeline": {"id": "t", "nodes": {"ship": {"type": "agent", "prompt_file": "ship.md"}}}}
    assert "git_operation:run:push" in _ids(inventory.derive_declared_effects(doc, tmp_path))


def test_contract_outputs_and_provenance_source(tmp_path) -> None:
    contracts = tmp_path / "packs" / "p" / "contracts"
    contracts.mkdir(parents=True)
    (contracts / "c.json").write_text('{"output": {"verdict": {"type": "string"}}}')
    doc = {
        "pipeline": {
            "id": "t",
            "provenance": {"source_skill": "skills/x.md"},
            "nodes": {"a": {"type": "agent", "contract": "c"}},
        }
    }
    ids = _ids(inventory.derive_declared_effects(doc, tmp_path))
    assert ids["declared_output:a:verdict"]["source"] == "skills/x.md"


def test_confirmation_unconfirmed_trace_only_and_varies(tmp_path) -> None:
    declared = inventory.derive_declared_effects(_DOC, tmp_path)
    first = _trace(files_written=[{"path": "out.txt", "sha256": "a" * 64}])
    second = _trace(declared_outputs={})
    ids = _ids(inventory.confirm_against_trace(declared, [first, second]))
    assert ids["declared_output:draft:summary"]["varies"] is True
    assert ids["declared_output:draft:summary"]["confirmed"] is False
    assert ids["human_interaction:gate:interaction"]["confirmed"] is True
    assert "gate" in ids["human_interaction:gate:interaction"]["evidence"]
    assert ids["git_operation:run:commit"]["confirmed"] is False
    assert ids["file_written:run:out.txt"]["source"] == "baseline_trace"
    again = _ids(inventory.confirm_against_trace(declared, [first, second]))
    assert set(again) == set(ids)


def test_findings_round_trip_under_content_hash(tmp_path) -> None:
    doc = findings.load(tmp_path / "t.findings.yaml")
    findings.record_inventory(doc, "sha256:abc", {"effects": []})
    findings.save(tmp_path / "t.findings.yaml", doc)
    loaded = findings.load(tmp_path / "t.findings.yaml")
    assert findings.inventory_for(loaded, "sha256:abc") == {"effects": []}
    assert findings.inventory_for(loaded, "sha256:other") is None


def test_cached_baseline_without_trace_is_a_miss() -> None:
    doc = {}
    findings.record_baseline(
        doc, "h", baseline_hash="b", exercises_hash="f", runs_per_variant=1, runs=[{"metrics": {}}]
    )
    assert findings.cached_baseline(doc, "h", "b", "f", 1) is None
    doc = {}
    findings.record_baseline(
        doc, "h", baseline_hash="b", exercises_hash="f", runs_per_variant=1, runs=[{"trace": {}}]
    )
    assert findings.cached_baseline(doc, "h", "b", "f", 1) is not None


def test_build_inventory(tmp_path) -> None:
    path = tmp_path / "t.yaml"
    path.write_text(yaml.safe_dump(_DOC))
    result = inventory.build_inventory(path, [{"trace": _trace()}], tmp_path)
    assert result["target_hash"].startswith("sha256:")
    assert result["derived_from"] == "node_instructions"


def test_build_inventory_names_the_exercises_it_ran(tmp_path) -> None:
    # Ported from the fixture-era exercise_name test: the inventory names the
    # declared exercise(s) its baseline ran, else the default exercise.
    path = tmp_path / "t.yaml"
    path.write_text(yaml.safe_dump(_DOC))
    unnamed = inventory.build_inventory(path, [{"trace": _trace()}], tmp_path)
    named = inventory.build_inventory(
        path, [{"trace": _trace()}], tmp_path, exercise="summarise-notes"
    )
    assert unnamed["exercise"] == "default"
    assert named["exercise"] == "summarise-notes"
