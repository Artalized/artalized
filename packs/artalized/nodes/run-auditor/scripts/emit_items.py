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

"""Hand the run-auditor's audit items to its dynamic fan-out (REQ-PIPELINE-107).

The server supplies the whole work list as one JSON array in a file named by the
``audit_items_file`` pipeline input (a resolved script input over 16 KiB gets no
environment variable, and a real work list is far larger); ``audit_items`` carries the same array inline
for small hand-run lists. A dynamic fan-out splits its upstream node's raw output, one
branch per array element (an object element is re-encoded as one JSON line), so
this node prints the array unchanged. The node declares no ``outputs:`` block for
exactly that reason: a typed output would collapse the array into one value.
"""

from __future__ import annotations

import json
import os
import sys


def main() -> int:
    with open(os.environ["ARTALIZED_INPUT_FILE"], encoding="utf-8") as handle:
        inputs = json.load(handle)
    items_file = str(inputs.get("audit_items_file", "")).strip()
    if items_file:
        with open(items_file, encoding="utf-8") as handle:
            audit_items = handle.read()
    else:
        audit_items = inputs.get("audit_items", "")
    if not str(audit_items).strip():
        print("run-auditor: the audit items are empty; there is nothing to audit", file=sys.stderr)
        return 1
    print(audit_items)
    return 0


if __name__ == "__main__":
    sys.exit(main())
