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

"""Scoped review sub-pipeline's interior node (REQ-PIPELINE-062).

`scoped-review.yaml` is invoked once per fan-out branch by the
`scoped-review-fanout` demo pipeline (and by the reference pack's
`example-fan-out-interior-pipeline`). The call site binds the branch's
`${item.value}` to this sub-pipeline's `scope` input; this script reads it
back as `${pipeline.scope}` and emits a one-line review report for that scope.

Reads its input from stdin (piped by the engine) as the raw upstream text --
`scope` is the sub-pipeline's only declared node, so the engine sends the bare
resolved value, not a JSON map (see `_has_structured_params` in
`pipeline/artalized_pipeline/engine.py`: a lone `${pipeline.*}` reference is
still routed through the structured/JSON path, so stdin may also arrive as a
single-key JSON object -- both shapes are handled below).
"""

import json
import sys


def _read_scope() -> str:
    """Return the bound `scope` value from stdin, in either delivery shape."""
    raw = sys.stdin.read().strip()
    if not raw:
        return "unscoped"
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return raw
    if isinstance(parsed, dict):
        return str(next(iter(parsed.values()), "unscoped"))
    return str(parsed)


def main() -> None:
    scope = _read_scope()
    print(f"reviewed:{scope}:no-issues-found")


if __name__ == "__main__":
    main()
