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

"""Set one dotted workspace setting in a workspace config file, keeping every other key.

`demo/setup.sh` uses this to give the reference generator its `reference_generator.greeting`
setting, which the generator declares as an input (REQ-PLATFORM-077).

Usage:

    seed_generator_setting.py CONFIG_FILE DOTTED_KEY VALUE
"""

import json
import sys
from pathlib import Path


def set_dotted_setting(document: dict, dotted_key: str, value: str) -> dict:
    """Return *document* with *dotted_key* set to *value*, creating the intermediate objects."""
    *parents, leaf = dotted_key.split(".")
    node = document
    for segment in parents:
        child = node.get(segment)
        if not isinstance(child, dict):
            child = {}
            node[segment] = child
        node = child
    node[leaf] = value
    return document


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print("usage: seed_generator_setting.py CONFIG_FILE DOTTED_KEY VALUE", file=sys.stderr)
        return 2
    config_file = Path(argv[0])
    document = json.loads(config_file.read_text(encoding="utf-8")) if config_file.is_file() else {}
    config_file.parent.mkdir(parents=True, exist_ok=True)
    config_file.write_text(
        json.dumps(set_dotted_setting(document, argv[1], argv[2]), indent=2) + "\n",
        encoding="utf-8",
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
