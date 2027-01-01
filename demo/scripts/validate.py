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

"""Demo validate node - simulates a linting / static-analysis step.

Reads its resolved input map from ``$ARTALIZED_INPUT_FILE``
(REQ-PIPELINE-034 AC-001) and prints a result line to stdout. Whatever is
printed becomes this node's output and flows into the next node.

Two callers, one uniform channel:

- `development.yaml`'s `validate` node declares a single upstream passthrough
  (`upstream_output`).
- `sub-validate.yaml`'s `check` node declares a multi-entry `input:` map
  (REQ-PIPELINE-030 call-site inputs): `analysis`, `environment`,
  `strictness`, `analyser`.

Before REQ-PIPELINE-034, the two shapes arrived on stdin as either raw text or
a resolved-input JSON object, so the script had to guess which one it got.
`$ARTALIZED_INPUT_FILE` always holds the full resolved input map, regardless
of caller shape, so both callers are read the identical way; the discriminator
is simply whether the `analysis` key is present.
"""

import json
import os
import sys

# The parameter names sub-validate.yaml's `check` node binds. Read explicitly so
# the demo shows a script consuming a named parameter surface rather than
# echoing back an opaque blob.
_ANALYSIS = "analysis"
_ENVIRONMENT = "environment"
_STRICTNESS = "strictness"
_ANALYSER = "analyser"
_UPSTREAM_OUTPUT = "upstream_output"


def _read_resolved_inputs() -> dict[str, str]:
    """Return the node's full resolved input map from ``$ARTALIZED_INPUT_FILE``."""
    input_file = os.environ.get("ARTALIZED_INPUT_FILE")
    if not input_file:
        return {}
    with open(input_file, encoding="utf-8") as handle:
        return json.load(handle)


def _verdict(params: dict[str, str]) -> str:
    """Render the one-line human-readable verdict the parent reads back."""
    analyser = params.get(_ANALYSER, "unknown-analyser")
    strictness = params.get(_STRICTNESS, "unknown")
    environment = params.get(_ENVIRONMENT, "unknown")
    analysed_chars = len(params.get(_ANALYSIS, ""))
    return (
        f"[validate] PASS - {analyser} at '{strictness}' strictness for "
        f"'{environment}' ({analysed_chars} chars analysed)"
    )


def main() -> None:
    resolved = _read_resolved_inputs()
    is_structured = _ANALYSIS in resolved
    upstream = resolved.get(_UPSTREAM_OUTPUT, "")
    # REQ-PLATFORM-018 OQ-003: input-driven failure for test cases.
    # When the analysed text contains the exact sentinel, exit non-zero so the
    # pipeline's validation_failed branch is exercised deterministically without
    # a real subprocess failure. The sentinel is documented in doc/demo.md; it
    # does not affect normal operation. On the structured path it is anchored to
    # the `analysis` parameter, so an unrelated parameter carrying the word
    # cannot trip it.
    subject = resolved.get(_ANALYSIS, "") if is_structured else upstream
    if "FAIL_VALIDATE" in subject:
        print("[validate] FAIL - validation sentinel detected in input")
        sys.exit(1)
    if is_structured:
        print(_verdict(resolved))
    else:
        print(f"[validate] OK ({len(upstream)} chars from upstream)")
        if upstream:
            print(upstream)


if __name__ == "__main__":
    main()
