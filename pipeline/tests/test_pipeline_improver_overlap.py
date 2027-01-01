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

"""Tests for the improver overlap metric (REQ-PLATFORM-061 task 03)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(
    0, str(_REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts")
)

import improver_overlap as overlap  # noqa: E402


def _run(value):
    return {"trace": {"declared_outputs": {"review": {"findings": value}}}}


def test_three_versus_eight_findings_share_three() -> None:
    before = _run(json.dumps(["a", "b", "c"]))
    after = _run(json.dumps(["a", "b", "c", "d", "e", "f", "g", "h"]))

    result = overlap.output_overlap([before], [after], [("review", "findings")])

    assert result["review.findings"] == 0.375
    assert result["mean"] == 0.375


def test_bullet_text_and_json_list_normalize_alike() -> None:
    assert overlap.normalize_items("- Alpha\n2. beta  gamma\n\n") == {"alpha", "beta gamma"}
    assert overlap.normalize_items('[{"b": 1, "a": 2}, "X"]') == {'{"a": 2, "b": 1}', "x"}


def test_identical_runs_overlap_fully() -> None:
    run = _run("- one\n- two")

    assert overlap.output_overlap([run], [run], [("review", "findings")])["mean"] == 1.0


def test_missing_output_is_zero_and_both_empty_is_one() -> None:
    assert (
        overlap.output_overlap(
            [_run("- a")], [{"trace": {"declared_outputs": {}}}], [("review", "findings")]
        )["review.findings"]
        == 0.0
    )
    assert overlap.jaccard(set(), set()) == 1.0


def test_missing_trace_gives_none() -> None:
    result = overlap.output_overlap([{"trace": None}], [_run("- a")], [("review", "findings")])

    assert result["review.findings"] is None
    assert result["mean"] is None


def test_varying_output_keys_uses_flag_or_differing_values() -> None:
    effects = [
        {"kind": "declared_output", "node": "n", "key": "flag", "varies": True},
        {"kind": "declared_output", "node": "n", "key": "diff", "baseline_values": ["a", "b"]},
        {"kind": "declared_output", "node": "n", "key": "same", "baseline_values": ["a", "a"]},
        {"kind": "file_written", "node": "n", "key": "ignored", "varies": True},
    ]

    assert overlap.varying_output_keys(effects) == [("n", "flag"), ("n", "diff")]
