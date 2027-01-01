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

"""Reference handler for the `branch-graph` and `branch-graph-live` capabilities.

One handler serves both capabilities, which is the point: a `query` and a
`subscribe` differ in when the platform calls a handler, never in what the
handler does. The `subscribe` capability's initial snapshot and each of its
watch-driven updates are the same call `pack.query` makes.

The handler contract, which every pack capability handler follows:

- Request parameters arrive as a JSON object on **stdin**.
- The result is a JSON document written to **stdout**.
- Diagnostics go to **stderr** and never corrupt the result.
- A non-zero exit means the capability could not be served.

The process runs with the workspace root as its working directory, so a handler
addresses the workspace by relative path and needs no argument telling it where
it is.

Parameters:
    include_remote: When true, remote-tracking branches are included alongside
        local ones. Defaults to false.
"""

import json
import subprocess
import sys

# One record per ref: name, the commit it points at, and its subject line. The
# field separator is a control character rather than whitespace because a commit
# subject may contain anything.
_FIELD_SEPARATOR = "\x1f"
_REF_FORMAT = _FIELD_SEPARATOR.join(
    ("%(refname:short)", "%(objectname:short)", "%(contents:subject)")
)


def _read_params() -> dict:
    """Read the request parameters from stdin, tolerating an empty request."""
    raw = sys.stdin.read().strip()
    if not raw:
        return {}
    params = json.loads(raw)
    if not isinstance(params, dict):
        raise ValueError("capability parameters must be a JSON object")
    return params


def _list_refs(patterns: list[str]) -> list[dict]:
    """Return one record per ref matching *patterns*, or none outside a repository."""
    command = ["git", "for-each-ref", f"--format={_REF_FORMAT}", *patterns]
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, check=False, timeout=15
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        print(f"branch-graph: git could not be run: {exc}", file=sys.stderr)
        return []
    if completed.returncode != 0:
        # Not a git repository, or git refused for some other reason. An empty
        # graph is the honest answer for a workspace with no refs; failing here
        # would make the capability unusable in a non-git workspace rather than
        # simply empty.
        print(
            f"branch-graph: git for-each-ref failed: {completed.stderr.strip()}",
            file=sys.stderr,
        )
        return []
    branches = []
    for line in completed.stdout.splitlines():
        if not line.strip():
            continue
        name, _, remainder = line.partition(_FIELD_SEPARATOR)
        commit, _, subject = remainder.partition(_FIELD_SEPARATOR)
        branches.append({"name": name, "commit": commit, "subject": subject})
    return branches


def main() -> int:
    try:
        params = _read_params()
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"branch-graph: invalid parameters: {exc}", file=sys.stderr)
        return 1

    patterns = ["refs/heads"]
    if params.get("include_remote"):
        patterns.append("refs/remotes")

    branches = _list_refs(patterns)
    print(json.dumps({"branches": branches, "count": len(branches)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
