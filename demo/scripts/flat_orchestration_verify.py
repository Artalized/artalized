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

"""Demo verify step of the flat-orchestration pipeline (REQ-PIPELINE-126).

Writes two typed outputs, then exits 3: the exit code routes the run to the
``needs_work`` consumer while the typed values reach it as plain node outputs.
"""

import json
import os
import sys

NEEDS_WORK_EXIT_CODE = 3


def main() -> int:
    outputs = {"count": 2, "summary": "two checks need work"}
    with open(os.environ["ARTALIZED_OUTPUT_FILE"], "w", encoding="utf-8") as handle:
        json.dump(outputs, handle)
    return NEEDS_WORK_EXIT_CODE


if __name__ == "__main__":
    sys.exit(main())
