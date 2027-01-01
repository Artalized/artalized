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

"""Demo crash node - deterministic terminal failure for the incident store.

Always exits non-zero after printing diagnostics, with no return-code
routing declared on its node, so the failure is terminal: the engine
records an incident in the shared SQLite state store at the moment of
failure. An identical re-failure within the SAME run (a resume via
--run-id, or a retry/fan-out construct) increments the existing incident's
occurrence count instead of creating a clone; a fresh trigger is a new run
and opens its own incident.

The node's declared `outputs: {deploy_status: {type: string}}` block
(REQ-PIPELINE-072) is never satisfied -- this script exits before writing
anything -- so the engine's composed failed-node diagnostic records
`deploy_status` as declared but not produced, alongside this node's
granted-capability boundary (script nodes run with no network grant by
default).
"""

import os
import sys


def main() -> None:
    upstream = os.environ.get("ARTALIZED_INPUT_upstream_output", "").strip()
    print(f"[crash] deploy attempt started (upstream: {upstream or '<empty>'})")
    print(
        "[crash] deploy target unreachable: connection refused on port 8443",
        file=sys.stderr,
    )
    sys.exit(2)


if __name__ == "__main__":
    main()
