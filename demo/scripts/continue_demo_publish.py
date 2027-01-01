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

"""Failing node of the `continue-failed-run` demo pipeline (REQ-PIPELINE-134).

The node fails until the file ``<workspace>/.artalized/continue-demo/ready``
exists, the stand-in for "the cause was fixed". The file sits under
``.artalized/``, which the workspace record taken when a run ends leaves out, so
creating it does not make the workspace look changed to `runs.continue`. Once it
exists the node succeeds, which lets the walkthrough in doc/demo.md fail the run,
create the file and continue the run, reusing the node that ran before this one.
"""

import os
import sys
from pathlib import Path

WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"
READY_FILE = Path(".artalized") / "continue-demo" / "ready"


def ready_file_path() -> Path:
    """Resolve the ready file under the workspace root the engine sets for every script node."""
    return Path(os.environ.get(WORKSPACE_ROOT_ENV_VAR) or ".") / READY_FILE


def main() -> int:
    """Succeed when the ready file exists; otherwise explain what fixes the failure."""
    ready_file = ready_file_path()
    if not ready_file.is_file():
        print(
            f"[continue-failed-run] publish cannot start: {ready_file} does not exist. "
            f"Create it, then run: artalized runs continue <run-id>",
            file=sys.stderr,
        )
        return 1
    print("[continue-failed-run] publish -- the ready file exists")
    return 0


if __name__ == "__main__":
    sys.exit(main())
