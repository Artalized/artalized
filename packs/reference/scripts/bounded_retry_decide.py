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

"""Deciding node for `example-bounded-retry.yaml` (REQ-EXTENSION-026).

Declares typed output `verdict`, the value `retry.when` observes
(`nodes.decide.verdict == 'retry'`). No per-attempt counter reaches this
script from the engine, so it tracks its own attempt count in a counter file:
the first two invocations answer "retry" (driving the `retry:` block's two
extra attempts), the third answers "ok" and clears the counter so a later,
independent run starts counting from zero again.

The counter is anchored to `ARTALIZED_WORKSPACE_ROOT` and keyed by
`ARTALIZED_RETRY_BUDGET_RUN_ID` (the run whose retry budget this run spends),
both of which the engine injects into every script node's environment. Two
concurrent triggers therefore count separately, and a continuation of a failed
run goes on from the count its source run reached, as the engine's own budget
does. Absent either
variable (a direct invocation outside the engine) the script falls back to
the cwd and an unkeyed name.

`verdict` is declared with the `outputs.verdict: "stdout"` shorthand
(REQ-PIPELINE-034 AC-005): the engine takes its value from the last non-empty
line this script prints, so the bare verdict is the final line and any
diagnostic text must come before it.
"""

import os
from pathlib import Path

_WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"
_RETRY_BUDGET_RUN_ID_ENV_VAR = "ARTALIZED_RETRY_BUDGET_RUN_ID"
_UNKEYED_RUN = "shared"
_ATTEMPTS_BEFORE_SETTLING = 3


def _counter_path() -> Path:
    """Resolve the attempt-counter file of this run's retry budget under the workspace root."""
    workspace_root = Path(os.environ.get(_WORKSPACE_ROOT_ENV_VAR) or ".")
    # Keep the name filesystem-safe whatever the run id looks like.
    run_key = "".join(
        char if char.isalnum() or char in "-_" else "-"
        for char in (os.environ.get(_RETRY_BUDGET_RUN_ID_ENV_VAR) or _UNKEYED_RUN)
    )
    return (
        workspace_root
        / ".artalized"
        / "tmp"
        / f"example-bounded-retry-attempts.{run_key}.count"
    )


def main() -> None:
    counter_path = _counter_path()
    counter_path.parent.mkdir(parents=True, exist_ok=True)
    attempt = (
        int(counter_path.read_text(encoding="utf-8")) + 1
        if counter_path.is_file()
        else 1
    )
    counter_path.write_text(str(attempt), encoding="utf-8")

    if attempt < _ATTEMPTS_BEFORE_SETTLING:
        print("retry")
        return
    counter_path.unlink()
    print("ok")


if __name__ == "__main__":
    main()
