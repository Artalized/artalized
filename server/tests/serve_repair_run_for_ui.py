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

"""Serve a finished ``example-watchdog-repair`` run on a real server for the Flutter live test.

REQ-UI-116 AC-006. Starts the same real server ``test_repair_run_real_server_e2e.py`` uses, runs the
reference pipeline to its end and prints the ``REQ_UI_116_*`` variables that
the client repository's ``test/monitor/req_ui_116_live_server_test.dart`` reads, then keeps the server up until it
receives SIGINT or SIGTERM::

    cd server && uv run --frozen --offline python -m tests.serve_repair_run_for_ui <scratch dir>

The scratch directory must be empty or absent; it holds the workspace and the server's state.
"""

from __future__ import annotations

import signal
import sys
import threading
from pathlib import Path

from tests.test_repair_run_real_server_e2e import (
    _REPAIR_PIPELINE,
    run_repair_pipeline,
    start_server,
)


def main(arguments: list[str]) -> int:
    if len(arguments) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    root = Path(arguments[0])
    root.mkdir(parents=True, exist_ok=True)
    running = start_server(root)
    stop = threading.Event()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: stop.set())
    try:
        run_id = run_repair_pipeline(running)
        print(f"REQ_UI_116_SERVER_URL=http://127.0.0.1:{running.port}", flush=True)
        print(f"REQ_UI_116_PROJECT_ID={running.project_id()}", flush=True)
        print(f"REQ_UI_116_PIPELINE_ID={running.pipeline_id(_REPAIR_PIPELINE)}", flush=True)
        print(f"REQ_UI_116_RUN_ID={run_id}", flush=True)
        stop.wait()
    finally:
        running.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
