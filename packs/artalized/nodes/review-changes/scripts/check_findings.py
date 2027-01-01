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

"""Check the reviewer's findings before a person sees them.

A finding is kept only when its fix can be applied exactly as shown: the file is one of the reviewed
files, and the text to replace occurs in it exactly once. Everything else is dropped and counted, so
the reviewer cannot offer a change to a file outside the reviewed change.

Typed outputs: ``state`` (``fixable`` or ``clean``), ``count``, ``findings`` (the kept
ones) and ``menu`` (what the person reads).
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

TEXT_KEYS = ("title", "file", "problem", "old", "new")


def rejection_reason(finding: object, reviewed_files: list[str]) -> str:
    """Return why a finding is dropped, or an empty string when its fix can be applied."""
    if not isinstance(finding, dict):
        return "it is not an object"
    if any(not isinstance(finding.get(key), str) for key in TEXT_KEYS):
        return "a field is missing"
    if finding["file"] not in reviewed_files:
        return "its file is not part of the change"
    if Path(finding["file"]).is_symlink():
        return "its file is a link"
    if not finding["old"] or finding["old"] == finding["new"]:
        return "it changes nothing"
    try:
        content = Path(finding["file"]).read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return "its file cannot be read as text"
    if content.count(finding["old"]) != 1:
        return "the text to replace does not occur exactly once"
    return ""


def printable(text: str) -> str:
    """Replace control characters, so reviewed text cannot steer the terminal it is shown in."""
    return "".join(
        character if character.isprintable() or character in "\n\t" else "?" for character in text
    )


def line_number(finding: dict) -> int:
    content = Path(finding["file"]).read_bytes().decode("utf-8")
    return content[: content.index(finding["old"])].count("\n") + 1


def describe(number: int, finding: dict) -> str:
    lines = [
        f"{number}. {finding['title']}  ({finding['file']}:{line_number(finding)})",
        f"   {finding['problem']}",
    ]
    lines += [f"     - {line}" for line in finding["old"].splitlines()]
    lines += [f"     + {line}" for line in finding["new"].splitlines()]
    return printable("\n".join(lines))


def main() -> int:
    inputs = json.loads(Path(os.environ["ARTALIZED_INPUT_FILE"]).read_text(encoding="utf-8"))
    reviewed_files = as_list(inputs["files"])
    kept = []
    for finding in as_list(inputs["findings"]):
        reason = rejection_reason(finding, reviewed_files)
        if reason:
            print(f"dropped a finding: {reason}", file=sys.stderr)
        else:
            kept.append({key: finding[key] for key in TEXT_KEYS})
    menu = "\n\n".join(describe(number, finding) for number, finding in enumerate(kept, start=1))
    state = "fixable" if kept else "clean"
    outputs = {"state": state, "count": len(kept), "findings": kept, "menu": menu}
    Path(os.environ["ARTALIZED_OUTPUT_FILE"]).write_text(json.dumps(outputs), encoding="utf-8")
    return 0


def as_list(value: object) -> list:
    """A list input arrives as a list or as its JSON text, depending on how it was referenced."""
    return json.loads(value) if isinstance(value, str) else list(value)


if __name__ == "__main__":
    sys.exit(main())
