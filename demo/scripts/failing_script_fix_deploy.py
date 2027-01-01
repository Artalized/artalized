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

"""Failing node of the `failing-script-fix` demo pipeline (REQ-PLATFORM-083).

The script reads its target environment from ``DEPLOY_TARGET`` below and refuses a value it does
not know. The value is a one-word typo (``stagging``), so the fix is a single diff to this file:
the change the AI helper proposes through `artalized runs fix <run-id>` and that, once approved,
lets `artalized runs continue <run-id>` finish the run.
"""

import sys

KNOWN_TARGETS = ("staging", "production")
DEPLOY_TARGET = "stagging"


def main() -> int:
    """Succeed for a known deployment target; otherwise name the unknown value and the valid ones."""
    if DEPLOY_TARGET not in KNOWN_TARGETS:
        print(
            f"[failing-script-fix] unknown deploy target '{DEPLOY_TARGET}'; "
            f"expected one of: {', '.join(KNOWN_TARGETS)}",
            file=sys.stderr,
        )
        return 1
    print(f"[failing-script-fix] deploy -- target '{DEPLOY_TARGET}' accepted")
    return 0


if __name__ == "__main__":
    sys.exit(main())
