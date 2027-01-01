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

"""Parent-side consumer of the scoped-review fan-out's aggregated output
(REQ-PIPELINE-062 AC-004).

This node runs outside the fan-out, after the merge barrier. Its `input` map
declares `reports: ${nodes.regions.reports}` -- a parent-side reference to the
fan-out's declared aggregated output, which resolves to the ordered list of
per-branch `scoped-review` sub-pipeline reports (one per review scope). The
script reads that list from the resolved-input JSON on stdin and prints a
one-line roll-up.
"""

import json
import sys


def _read_reports() -> list[str]:
    """Return the aggregated report list from the resolved-input JSON."""
    raw = sys.stdin.read()
    if not raw.strip():
        return []
    payload = json.loads(raw)
    reports = payload.get("reports", "[]")
    # The aggregated output is stored as a JSON list; it arrives here as a
    # JSON string nested inside the resolved-input document.
    if isinstance(reports, str):
        return list(json.loads(reports))
    return list(reports)


def main() -> None:
    reports = _read_reports()
    print(f"aggregated {len(reports)} scoped review reports: {reports}")


if __name__ == "__main__":
    main()
