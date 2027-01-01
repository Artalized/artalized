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

"""Regenerate the derived sections of the public add-on API reference.

The published reference must never restate the public API version or the verb
classification by hand: both live in one machine-readable place in the server
(``artalized_server/public_api.py`` and ``artalized_server/capabilities.py``).
This script rewrites the marked regions of ``doc/public-addon-api.md`` from
those modules, and a server test regenerates and compares them so a drifted
document fails the build.

Run from the repository root:

    uv run --project server python tools/generate_public_api_reference.py
"""

import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "server"))

from artalized_server.capabilities import render_verb_classification  # noqa: E402
from artalized_server.public_api import render_version_block  # noqa: E402

REFERENCE_PATH = REPO_ROOT / "doc" / "public-addon-api.md"

# Marked, generated regions: name -> content producer.
GENERATED_SECTIONS: dict[str, callable] = {
    "public-api-version": render_version_block,
    "verb-classification": render_verb_classification,
}


def replace_generated_section(document: str, name: str, content: str) -> str:
    """Replace the marked region *name* in *document* with *content*."""
    pattern = re.compile(
        rf"(<!-- generated:{re.escape(name)}:begin[^>]*-->\n).*?(\n<!-- generated:{re.escape(name)}:end -->)",
        re.DOTALL,
    )
    replaced, count = pattern.subn(rf"\g<1>{content}\g<2>", document)
    if count != 1:
        raise SystemExit(
            f"expected exactly one generated:{name} region in {REFERENCE_PATH}, found {count}"
        )
    return replaced


def regenerate(document: str) -> str:
    """Return *document* with every generated region rewritten from source."""
    for name, producer in GENERATED_SECTIONS.items():
        document = replace_generated_section(document, name, producer())
    return document


def main() -> None:
    document = REFERENCE_PATH.read_text(encoding="utf-8")
    regenerated = regenerate(document)
    if regenerated == document:
        print(f"{REFERENCE_PATH}: already up to date")
        return
    REFERENCE_PATH.write_text(regenerated, encoding="utf-8")
    print(f"{REFERENCE_PATH}: regenerated")


if __name__ == "__main__":
    main()
