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

"""Deciding node for the `bounded-retry` demo pipeline (REQ-EXTENSION-026).

Mirrors `packs/reference/scripts/bounded_retry_decide.py`'s counter-file
approach (no per-attempt state reaches a script from the engine): the first
two invocations answer "retry", driving `validate`'s `retry:` block through
its two extra attempts; the third answers "ok" and clears the counter so a
later, independent trigger of this pipeline starts counting from zero again.

Counter isolation
-----------------

The counter lives at ``<workspace>/.artalized/tmp/bounded-retry-attempts.<key>.count``:

* The directory is resolved from ``ARTALIZED_WORKSPACE_ROOT`` -- the registered
  project root the engine sets unconditionally on every script node's
  subprocess -- rather than from the process cwd, which is the engine's own
  ``exec_cwd`` choice and is not this script's to assume.
* The file name is keyed by ``ARTALIZED_RETRY_BUDGET_RUN_ID``, the run whose
  retry budget this run spends. Two concurrent triggers each count their own
  attempts, and a continuation of a failed run goes on from the count its source
  run reached, as the engine's own budget does.

The engine sets that variable on every script node
(``runner.RETRY_BUDGET_RUN_ID_ENV_VAR``). The
``shared`` fallback below therefore applies only to a direct invocation
outside the engine, such as this script's own tests, where there is no run to
key by.
"""

import os
import sys
from pathlib import Path

WORKSPACE_ROOT_ENV_VAR = "ARTALIZED_WORKSPACE_ROOT"
RETRY_BUDGET_RUN_ID_ENV_VAR = "ARTALIZED_RETRY_BUDGET_RUN_ID"
_UNKEYED_RUN = "shared"
_ATTEMPTS_BEFORE_SETTLING = 3


def _counter_path() -> Path:
    """Resolve the attempt-counter file of this run's retry budget under the workspace root."""
    workspace_root = Path(os.environ.get(WORKSPACE_ROOT_ENV_VAR) or ".")
    run_key = "".join(
        character if character.isalnum() or character in "-_" else "-"
        for character in (os.environ.get(RETRY_BUDGET_RUN_ID_ENV_VAR) or _UNKEYED_RUN)
    )
    return workspace_root / ".artalized" / "tmp" / f"bounded-retry-attempts.{run_key}.count"


def main() -> None:
    upstream = sys.stdin.read().strip()
    counter_path = _counter_path()
    counter_path.parent.mkdir(parents=True, exist_ok=True)
    attempt = int(counter_path.read_text(encoding="utf-8")) + 1 if counter_path.is_file() else 1
    counter_path.write_text(str(attempt), encoding="utf-8")

    print(f"[bounded-retry] validate -- attempt {attempt} (upstream: {upstream or '<empty>'})")
    if attempt < _ATTEMPTS_BEFORE_SETTLING:
        print("retry")
        return
    counter_path.unlink()
    print("ok")


if __name__ == "__main__":
    main()
