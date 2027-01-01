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

"""State probe of the `enter-existing-work` demo pipeline (REQ-PIPELINE-136).

Reads the notes file ``<workspace>/.artalized/enter-demo/notes.txt`` that
`enter_demo_write_work.py` writes, the stand-in for work done outside any run. When the file
exists the `research` node is reported `done`, with its output and the file as evidence;
otherwise `not_done`. The probe only reads: a probe that changes the workspace is refused.
"""

import json
import os
import sys
from pathlib import Path

WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"
NOTES_FILE = Path(".artalized") / "enter-demo" / "notes.txt"


def probe_document(workspace_root: Path) -> dict:
    """Return the probe result for the workspace at *workspace_root*."""
    notes = workspace_root / NOTES_FILE
    research: dict = {"state": "not_done"}
    if notes.is_file():
        research = {
            "state": "done",
            "outputs": {"notes_path": str(NOTES_FILE)},
            "evidence": [{"kind": "file", "locator": str(notes), "note": "the research notes"}],
        }
    return {
        "schema_version": 1,
        "nodes": {"research": research, "report": {"state": "not_done"}},
        "contradictions": [],
    }


def main() -> int:
    """Print the probe result as the one JSON document the engine reads."""
    print(json.dumps(probe_document(Path(os.environ.get(WORKSPACE_ROOT_ENV_VAR) or "."))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
