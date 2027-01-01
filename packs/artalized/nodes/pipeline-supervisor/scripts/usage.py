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

"""Usage stage (AC-005): per-node and total tokens from the run ledger.

Inputs: ``target_run_id``. A node killed mid-run with no ledger row prints ``usage not recorded``
and is excluded from the total, which says so. Outputs: ``usage_text``, ``total_tokens``,
``usage`` (JSON). Capabilities: ``executables: [artalized]`` and the server-address credential.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import supervision as sv  # noqa: E402


def usage(inputs: dict[str, str], run_command: sv.CommandRunner) -> dict[str, Any]:
    run_id = inputs.get("target_run_id", "").strip()
    if not run_id:
        raise sv.SupervisionError("input 'target_run_id' is required")
    run = sv.read_json_command(run_command, ["artalized", "runs", "status", run_id, "--json"])
    report = sv.usage_report(run)
    text = "\n".join(sv.usage_lines(report))
    print(text)
    return {"usage_text": text, "total_tokens": report["total_tokens"], "usage": report}


def main() -> int:
    return sv.run_stage(lambda inputs: usage(inputs, sv.default_run_command), "usage")


if __name__ == "__main__":
    raise SystemExit(main())
