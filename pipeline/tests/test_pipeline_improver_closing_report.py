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

"""The closing report embeds the proposal's diff; rejecting the gate keeps the recorded spend.

Free replay of the post-measure path against the shapes a real run produces: the report step with
a kept variant, the rejection re-run of the report step, and `apply` on a rejected session. A
proposal against a generated pipeline is re-serialized on its way to the scratch file, so the
report must show the one changed value rather than hundreds of lines of formatting.
"""

from __future__ import annotations

import json
from pathlib import Path

from tests.test_pipeline_improver_input_ceiling import (
    _ENV_VAR_MAX_BYTES,
    _run_step,
    _stage_session,
    improver_findings,
    improver_pipeline,
)

_LEDGER = [
    {
        "kind": "baseline",
        "iteration": 0,
        "run_id": "b1",
        "status": "completed",
        "passed": True,
        "tokens": 7,
        "cost": 0.5,
        "wall_clock_seconds": 1.0,
        "verdict": None,
    }
]


def _stage_kept_variant(tmp_path: Path, monkeypatch):
    workspace, session_dir = _stage_session(tmp_path)
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(workspace))
    _run_step(
        improver_pipeline.cmd_apply_proposal,
        {
            "session_dir": str(session_dir),
            "edit": json.dumps({"node": "target_node", "field": "label", "value": "Target Node"}),
            "category": "rulebook",
            "change_summary": "R1: add label",
            "target_nodes": "[]",
        },
        tmp_path,
        workspace,
        monkeypatch,
    )
    session_path = session_dir / "session.json"
    session = json.loads(session_path.read_text(encoding="utf-8"))
    session.update(stop_reason="iteration_cap", attempt_ledger=_LEDGER, target_pack=None)
    session_path.write_text(json.dumps(session), encoding="utf-8")
    return workspace, session_dir


def test_the_closing_report_embeds_the_changed_value_without_paths_or_formatting_noise(
    tmp_path, monkeypatch
) -> None:
    workspace, session_dir = _stage_kept_variant(tmp_path, monkeypatch)
    raw_diff_bytes = len(
        improver_pipeline.decide_mod.unified_diff_text(
            tmp_path / "target.yaml", tmp_path / "scratch.yaml"
        ).encode("utf-8")
    )
    assert raw_diff_bytes > _ENV_VAR_MAX_BYTES

    outputs = _run_step(
        improver_pipeline.cmd_report,
        {"session_dir": str(session_dir)},
        tmp_path,
        workspace,
        monkeypatch,
    )
    report = outputs["report"]

    diff_block = report.split("## Cumulative diff", 1)[1]
    assert "--- target\n+++ proposed\n" in diff_block
    assert "+    target_node:" in diff_block or "+      label: Target Node" in diff_block
    assert str(tmp_path) not in report.split("## Cumulative diff", 1)[1]
    assert len(diff_block.encode("utf-8")) < _ENV_VAR_MAX_BYTES


def test_rejecting_the_gate_keeps_the_ledger_and_leaves_the_target_unchanged(
    tmp_path, monkeypatch
) -> None:
    workspace, session_dir = _stage_kept_variant(tmp_path, monkeypatch)
    target_before = (tmp_path / "target.yaml").read_bytes()
    _run_step(
        improver_pipeline.cmd_report,
        {"session_dir": str(session_dir)},
        tmp_path,
        workspace,
        monkeypatch,
    )

    monkeypatch.setenv("ARTALIZED_ADDITIONAL_CONTEXT", "rejected")
    revised = _run_step(
        improver_pipeline.cmd_report,
        {"session_dir": str(session_dir)},
        tmp_path,
        workspace,
        monkeypatch,
    )
    monkeypatch.delenv("ARTALIZED_ADDITIONAL_CONTEXT")
    applied = _run_step(
        improver_pipeline.cmd_apply,
        {"session_dir": str(session_dir), "upstream_output": revised["report"]},
        tmp_path,
        workspace,
        monkeypatch,
    )

    assert applied == {"applied": "false"}
    assert (tmp_path / "target.yaml").read_bytes() == target_before
    session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
    findings_doc = improver_findings.load(improver_pipeline._findings_path(session))
    recorded = findings_doc["targets"]["hash-x"]["sessions"]
    assert [(entry["review"], entry["attempt_ledger"]) for entry in recorded] == [
        ("rejected", _LEDGER)
    ]
    assert "backports" not in findings_doc["targets"]["hash-x"]
    assert len(revised["report"].encode("utf-8")) < _ENV_VAR_MAX_BYTES


def test_a_report_above_the_ceiling_moves_its_target_sized_section_to_the_session(tmp_path) -> None:
    context_section = "## Offered vs used context\n\n" + "".join(
        f"### node_{index}\n\n- offered totals: builtin_tools=None\n\n" for index in range(600)
    )
    report = (
        "Stop reason: iteration cap reached\n\n"
        + context_section.rstrip("\n")
        + "\n\n## Provenance\n\n- engine_version: x\n\n## Cumulative diff\n\n```diff\n```\n"
    )
    assert len(report.encode("utf-8")) > _ENV_VAR_MAX_BYTES

    fitted = improver_pipeline._report_within_ceiling(report, tmp_path)

    assert len(fitted.encode("utf-8")) < _ENV_VAR_MAX_BYTES
    assert f"moved to {tmp_path / 'report-detail.md'}" in fitted
    assert "## Provenance" in fitted and "## Cumulative diff" in fitted
    assert (tmp_path / "report-detail.md").read_text(
        encoding="utf-8"
    ).strip() == context_section.strip()


def test_a_report_within_the_ceiling_is_left_unchanged(tmp_path) -> None:
    report = "Stop reason: iteration cap reached\n\n## Offered vs used context\n\n### body\n"

    assert improver_pipeline._report_within_ceiling(report, tmp_path) == report
    assert not (tmp_path / "report-detail.md").exists()
