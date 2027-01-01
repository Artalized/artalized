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

"""Apply the chosen fixes to the working tree, and say what was done.

Each fix replaces one text that must still occur exactly once in its file. A fix whose text changed
in the meantime is left out and reported. Nothing is staged or committed. Typed output: ``message``.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path


def apply_fix(finding: dict) -> bool:
    path = Path(finding["file"])
    content = path.read_bytes().decode("utf-8")
    applicable = content.count(finding["old"]) == 1
    if applicable:
        path.write_bytes(content.replace(finding["old"], finding["new"]).encode("utf-8"))
    return applicable


def as_list(value: object) -> list:
    """A list input arrives as a list or as its JSON text, depending on how it was referenced."""
    return json.loads(value) if isinstance(value, str) else list(value)


def main() -> int:
    inputs = json.loads(Path(os.environ["ARTALIZED_INPUT_FILE"]).read_text(encoding="utf-8"))
    selected = as_list(inputs["selected"])
    lines = []
    fixed_count = 0
    for number, finding in enumerate(as_list(inputs["findings"]), start=1):
        if number not in selected:
            status = "left"
        elif apply_fix(finding):
            status = "fixed"
            fixed_count += 1
        else:
            status = "not fixed, the file changed"
        lines.append(f"  [{status}] {finding['title']} ({finding['file']})")
    closing = (
        "Nothing was committed: look at the fixes with git diff."
        if fixed_count
        else "Your files were not changed."
    )
    message = "\n".join([f"fixed {fixed_count} of {len(lines)}", *lines, closing])
    Path(os.environ["ARTALIZED_OUTPUT_FILE"]).write_text(
        json.dumps({"message": message}), encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
