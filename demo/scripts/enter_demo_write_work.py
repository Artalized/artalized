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

"""Writes the work the `enter-existing-work` demo pretends happened outside any run (REQ-PIPELINE-136).

Creates ``<workspace>/.artalized/enter-demo/notes.txt``. The file sits under ``.artalized/``,
which the workspace record leaves out, so writing it does not make the workspace look changed.
Run it from the demo workspace: `python3 demo/scripts/enter_demo_write_work.py`.
"""

import os
import sys
from pathlib import Path

WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"
NOTES_FILE = Path(".artalized") / "enter-demo" / "notes.txt"


def main() -> int:
    """Write the notes file and say where it is."""
    notes = Path(os.environ.get(WORKSPACE_ROOT_ENV_VAR) or ".") / NOTES_FILE
    notes.parent.mkdir(parents=True, exist_ok=True)
    notes.write_text("Research notes written by hand, outside any run.\n", encoding="utf-8")
    print(f"wrote {notes}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
