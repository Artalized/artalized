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

"""Parent-side consumer of the fan-out's aggregated output.

This node runs outside the fan-out, after the merge barrier. Its ``input`` map
declares ``summary: ${nodes.regions.assessments}`` — a parent-side reference to
the fan-out's declared aggregated output, which resolves to the ordered list of
per-branch assessment lines. The script reads that list from the resolved
input map at ``$ARTALIZED_INPUT_FILE`` (REQ-PIPELINE-034 AC-001) and prints a
one-line roll-up, demonstrating that references outside a fan-out read the
aggregated output rather than any inner node directly.
"""

import json
import os


def _read_assessments() -> list[str]:
    """Return the aggregated assessment list from the resolved input map."""
    input_file = os.environ.get("ARTALIZED_INPUT_FILE")
    if not input_file:
        return []
    with open(input_file, encoding="utf-8") as handle:
        payload = json.load(handle)
    summary = payload.get("summary", "[]")
    # The aggregated output is stored as a JSON list; it arrives here as a JSON
    # string nested inside the resolved-input document.
    if isinstance(summary, str):
        return list(json.loads(summary))
    return list(summary)


def main() -> None:
    assessments = _read_assessments()
    print(f"aggregated {len(assessments)} region assessments: {assessments}")


if __name__ == "__main__":
    main()
