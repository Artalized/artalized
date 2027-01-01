#!/usr/bin/env python3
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

"""Report stage: assemble the single run output of the supervision pipeline.

Inputs, each empty when the stage that produces it did not run on this path: ``target``,
``target_run_id``, ``outcome``, ``run_status`` and ``stall`` (the watch stage), ``verdict`` (the
classify output JSON), ``reproduced_classification``, ``downgrade_reason`` and ``reproduction``
(the reproduce stage), ``watchdog_pending`` (the evidence stage), ``table_text`` (the preflight
table), ``usage_text`` and ``total_tokens`` (the usage stage) and ``residue_report`` (the cleanup
stage). Output: ``report``, one JSON document. A classification appears only when the run failed or
stalled; a classifier token outside the four exact tokens is reported as ``unclassified``, and a
product defect is reported as such only with the reproduction that backs it.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def _classification(inputs: dict[str, str]) -> dict[str, Any] | None:
    verdict = sv.parse_verdict(inputs.get("verdict", ""))
    if not verdict:
        return None
    reproduced = inputs.get("reproduced_classification", "").strip()
    if reproduced:
        settled = sv.finalize_classification(
            {"classification": reproduced},
            sv.parse_json_input(inputs.get("reproduction", ""), "reproduction", None) or None,
            inputs.get("downgrade_reason", "").strip(),
        )
    else:
        settled = sv.finalize_classification(verdict, None)
    return {
        "classification": settled["classification"],
        "evidence": verdict.get("evidence", []),
        "reason": verdict.get("reason", ""),
        "downgrade_reason": settled["downgrade_reason"],
        "reproduction": settled["reproduction"],
    }


def report(inputs: dict[str, str]) -> dict[str, Any]:
    residue = sv.parse_json_input(inputs.get("residue_report", ""), "residue_report", {})
    total_tokens = sv.parse_non_negative_int(inputs.get("total_tokens"), "total_tokens", None)
    document = {
        "target": inputs.get("target", ""),
        "target_run_id": inputs.get("target_run_id", ""),
        "outcome": inputs.get("outcome", ""),
        "run_status": inputs.get("run_status", ""),
        "stall": sv.parse_json_input(inputs.get("stall", ""), "stall", None) or None,
        "classification": _classification(inputs),
        "watchdog_pending": inputs.get("watchdog_pending", "").strip().lower() == "true",
        "preflight": inputs.get("table_text", ""),
        "usage": {"text": inputs.get("usage_text", ""), "total_tokens": total_tokens},
        "residue": residue,
        "clean": bool(residue.get("clean")),
    }
    text = sv.ensure_text(document)
    print(text)
    return {"report": text}


def main() -> int:
    return sv.run_stage(report, "report")


if __name__ == "__main__":
    raise SystemExit(main())
