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

"""State probe of the `example-state-probe` reference pipeline (REQ-PIPELINE-136).

A probe is a read-only script, never an agent: it looks at the artifacts and prints one
JSON document saying how far the work got. Here the artifact is the marker file
``<workspace>/.artalized/state-probe-example/draft.txt``. When it exists the `draft`
node is `done` -- with the output that reconstructs it and the file as evidence -- and
an entry plan can start the run at `publish` without running `draft`. When it does not
exist `draft` is `not_done`.
"""

import json
import os
import sys
from pathlib import Path

WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"
MARKER = Path(".artalized") / "state-probe-example" / "draft.txt"


def probe_document(workspace_root: Path) -> dict:
    """Return the probe result for the workspace at *workspace_root*."""
    marker = workspace_root / MARKER
    draft: dict = {"state": "not_done"}
    if marker.is_file():
        draft = {
            "state": "done",
            "outputs": {"draft_path": str(MARKER)},
            "evidence": [{"kind": "file", "locator": str(marker), "note": "the draft was written"}],
        }
    return {
        "schema_version": 1,
        "nodes": {"draft": draft, "publish": {"state": "not_done"}},
        "contradictions": [],
    }


def main() -> int:
    """Print the probe result as the one JSON document the engine reads."""
    root = Path(os.environ.get(WORKSPACE_ROOT_ENV_VAR) or ".")
    print(json.dumps(probe_document(root)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
