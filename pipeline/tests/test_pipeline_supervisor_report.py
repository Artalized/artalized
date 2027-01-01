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

"""REQ-CLI-035: the report stage assembles the supervision run's single output."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_SCRIPTS = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-supervisor"
    / "scripts"
)


def _load_report():
    sys.path.insert(0, str(_SCRIPTS))
    try:
        spec = importlib.util.spec_from_file_location("_supervisor_report", _SCRIPTS / "report.py")
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        sys.modules["_supervisor_report"] = module
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(_SCRIPTS))
    return module


report_stage = _load_report()

_CLEAN_RESIDUE = {"clean": True, "residue": []}
_USAGE_TEXT = "build: 120 tokens\nclassify: 40 tokens\ntotal: 160 tokens"


def _inputs(**overrides: str) -> dict[str, str]:
    base = {
        "target": "artalized:example-interactive-agent",
        "target_run_id": "run-target-1",
        "outcome": "terminal",
        "run_status": "completed",
        "stall": "",
        "verdict": "",
        "reproduced_classification": "",
        "downgrade_reason": "",
        "reproduction": "",
        "watchdog_pending": "",
        "table_text": "stage  expected_tokens  timeout_seconds",
        "usage_text": _USAGE_TEXT,
        "total_tokens": "160",
        "residue_report": json.dumps(_CLEAN_RESIDUE),
    }
    base.update(overrides)
    return base


def _document(inputs: dict[str, str]) -> dict:
    return json.loads(report_stage.report(inputs)["report"])


def test_a_completed_run_reports_status_usage_and_residue_without_a_classification() -> None:
    document = _document(_inputs())

    assert document["target_run_id"] == "run-target-1"
    assert document["run_status"] == "completed"
    assert document["classification"] is None
    assert document["stall"] is None
    assert document["usage"] == {"text": _USAGE_TEXT, "total_tokens": 160}
    assert document["residue"] == _CLEAN_RESIDUE


def test_a_stall_record_is_carried_whole() -> None:
    stall = {"kind": "unanswered_dialog", "node_id": "converse", "prompt": "What is your name?"}

    document = _document(_inputs(outcome="stall", run_status="running", stall=json.dumps(stall)))

    assert document["outcome"] == "stall"
    assert document["stall"] == stall


def test_the_classifier_verdict_is_reported_with_its_evidence_citations() -> None:
    verdict = {
        "classification": "environment_or_configuration",
        "evidence": ["build: failure_class git_remote_unavailable"],
        "reason": "the remote refused the push",
    }

    document = _document(_inputs(run_status="failed", verdict=json.dumps(verdict)))

    assert document["classification"] == {
        "classification": "environment_or_configuration",
        "evidence": ["build: failure_class git_remote_unavailable"],
        "reason": "the remote refused the push",
        "downgrade_reason": "",
        "reproduction": None,
    }


def test_the_verdict_is_read_from_the_classifiers_fenced_final_message() -> None:
    """The classify node delivers its final message, so the input is prose around a JSON block."""
    message = (
        "Classifying the recorded evidence...\n```json\n"
        '{"classification": "unclassified", "evidence": ["node a stalled"], "reason": "unsure"}'
        "\n```\n"
    )

    document = _document(_inputs(run_status="running", verdict=message))

    assert document["classification"]["classification"] == "unclassified"
    assert document["classification"]["evidence"] == ["node a stalled"]
    assert document["classification"]["reason"] == "unsure"


def test_an_unknown_classification_token_is_reported_as_unclassified() -> None:
    verdict = {"classification": "my-own-label", "evidence": [], "reason": "?"}

    document = _document(_inputs(run_status="failed", verdict=json.dumps(verdict)))

    assert document["classification"]["classification"] == "unclassified"
    assert document["classification"]["downgrade_reason"] == "classify_returned_unknown_token"


def test_the_reproduction_stage_outcome_replaces_the_classifier_verdict_for_a_product_defect() -> (
    None
):
    verdict = {"classification": "product", "evidence": ["node build failed"], "reason": "bug"}
    reproduction = {"command": "artalized replay nr-1", "reproduced": True}

    document = _document(
        _inputs(
            run_status="failed",
            verdict=json.dumps(verdict),
            reproduced_classification="product",
            reproduction=json.dumps(reproduction),
        )
    )

    assert document["classification"]["classification"] == "product"
    assert document["classification"]["reproduction"] == reproduction


def test_a_product_defect_with_no_zero_spend_reproduction_is_reported_as_unclassified() -> None:
    verdict = {"classification": "product", "evidence": ["node build failed"], "reason": "bug"}

    document = _document(
        _inputs(
            run_status="failed",
            verdict=json.dumps(verdict),
            reproduced_classification="unclassified",
            downgrade_reason="no_zero_spend_reproduction",
        )
    )

    assert document["classification"]["classification"] == "unclassified"
    assert document["classification"]["downgrade_reason"] == "no_zero_spend_reproduction"
    assert document["classification"]["reproduction"] is None


def test_a_pending_watchdog_is_named_in_the_report() -> None:
    verdict = {"classification": "unclassified", "evidence": [], "reason": "awaiting_watchdog"}

    document = _document(
        _inputs(run_status="failed", verdict=json.dumps(verdict), watchdog_pending="true")
    )

    assert document["watchdog_pending"] is True


def test_a_residue_is_reported_in_the_document() -> None:
    residue = {"clean": False, "residue": ["tracked file changed: pack.yaml"]}

    document = _document(_inputs(residue_report=json.dumps(residue)))

    assert document["residue"] == residue
    assert document["clean"] is False


def test_the_preflight_table_is_carried_for_the_reader() -> None:
    document = _document(_inputs())

    assert document["preflight"] == "stage  expected_tokens  timeout_seconds"
