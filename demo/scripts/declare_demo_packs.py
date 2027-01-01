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

"""Write the demo workspace's pack declaration.

`demo/setup.sh` runs this to write `<demo workspace>/.artalized/dependencies.json`. The demo
declares the first-party packs by name, and git-ops and github-ops by their released, signed origin
(REQ-PACK-024), copied verbatim from `demo/released-packs.json`, which holds the declaration block
each pack's GitHub Release publishes.

Usage:

    declare_demo_packs.py --repo-root DIR OUTPUT
"""

import argparse
import json
import sys
from pathlib import Path

FIRST_PARTY_PACKS = ("reference", "noop", "artalized")
RELEASED_PACKS_FILE = Path("demo") / "released-packs.json"


def released_entries(repo_root: Path) -> list[dict]:
    """Return the signed declaration blocks of the packs the demo installs from a release."""
    return json.loads((repo_root / RELEASED_PACKS_FILE).read_text(encoding="utf-8"))["packs"]


def demo_declaration(repo_root: Path) -> dict:
    """Return the demo workspace's pack declaration."""
    return {"packs": [*FIRST_PARTY_PACKS, *released_entries(repo_root)]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("output", type=Path, help="the demo workspace's dependencies.json")
    args = parser.parse_args(argv)

    declaration = demo_declaration(args.repo_root.resolve())
    args.output.write_text(json.dumps(declaration, indent=4) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
