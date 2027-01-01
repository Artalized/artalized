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

"""Demo node whose non-zero exit is deliberate control flow, not a failure.

Exits 1 after reporting a precondition that was not met. The node declares
`outputs:` return-code routing that maps exit 1 to a `blocked` channel, so the
engine treats the exit as a routed branch: the node does NOT go `failed`, no
failure reason is recorded, and traversal continues down the mapped edge.

This is the counterpart to `crash.py`, whose identical-looking non-zero exit is
UNROUTED and therefore terminal. The pair is what makes the distinction
observable in one run.
"""

import os
import sys


def main() -> None:
    upstream = os.environ.get("ARTALIZED_INPUT_upstream_output", "").strip()
    print(f"[routed-exit] checking preconditions (upstream: {upstream or '<empty>'})")
    print(
        "[routed-exit] PRECONDITION FAILED: nothing to optimize — taking the "
        "blocked branch",
        file=sys.stderr,
    )
    sys.exit(1)


if __name__ == "__main__":
    main()
