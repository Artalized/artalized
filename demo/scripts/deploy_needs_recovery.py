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

"""Demo deploy node - deterministic unhandled runtime failure for the Agent
Watchdog (REQ-PIPELINE-060).

Always exits non-zero after printing diagnostics, with no return-code
routing declared on its node, so the failure is terminal: an unhandled
runtime failure after the node's own (zero, for a script node) retry
budget is exhausted. That is exactly the trigger the Agent Watchdog is
armed for, distinct from a configuration error (which fails fast at
startup, before any node runs) or a routed non-zero exit (which stays
control flow, never reaching the watchdog).
"""

import sys


def main() -> None:
    upstream = sys.stdin.read().strip()
    print(f"[deploy] attempt started (upstream: {upstream or '<empty>'})")
    print(
        "[deploy] deploy target unreachable: connection refused on port 8443",
        file=sys.stderr,
    )
    sys.exit(2)


if __name__ == "__main__":
    main()
