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

"""Deciding node for `example-fan-out-branch-retry.yaml`.

Prints the `verdict` that `retry.when` observes: "ok" at once for the item `steady`,
"retry" twice and then "ok" for the item `flaky`.

No attempt number reaches a script from the engine, so the script counts its own
executions in a file. The file is keyed by the run whose retry budget is spent and by
the item, which arrives on stdin as the input `branch`, so two branches never share a
count. It is removed once the item settles.

`verdict` uses the `"stdout"` output shorthand: the last non-empty line is its value,
so the bare verdict must be the last line printed.
"""

import json
import os
import sys
from pathlib import Path

_WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"
_RETRY_BUDGET_RUN_ID_ENV_VAR = "ARTALIZED_RETRY_BUDGET_RUN_ID"
_UNKEYED_RUN = "shared"
_SETTLING_ATTEMPT_BY_ITEM = {"flaky": 3}
_DEFAULT_SETTLING_ATTEMPT = 1


def _filesystem_safe(text: str) -> str:
    return "".join(char if char.isalnum() or char in "-_" else "-" for char in text)


def _counter_path(item: str) -> Path:
    """Resolve the counter file of this run and item under the workspace root."""
    workspace_root = Path(os.environ.get(_WORKSPACE_ROOT_ENV_VAR) or ".")
    run_key = os.environ.get(_RETRY_BUDGET_RUN_ID_ENV_VAR) or _UNKEYED_RUN
    file_name = (
        "example-fan-out-branch-retry-attempts."
        f"{_filesystem_safe(run_key)}.{_filesystem_safe(item)}.count"
    )
    return workspace_root / ".artalized" / "tmp" / file_name


def main() -> None:
    item = json.load(sys.stdin)["branch"]
    counter_path = _counter_path(item)
    counter_path.parent.mkdir(parents=True, exist_ok=True)
    previous = int(counter_path.read_text(encoding="utf-8")) if counter_path.is_file() else 0
    attempt = previous + 1

    if attempt < _SETTLING_ATTEMPT_BY_ITEM.get(item, _DEFAULT_SETTLING_ATTEMPT):
        counter_path.write_text(str(attempt), encoding="utf-8")
        print("retry")
    else:
        counter_path.unlink(missing_ok=True)
        print("ok")


if __name__ == "__main__":
    main()
