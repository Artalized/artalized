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

"""Demo build node - simulates a build / compile step on the approved branch.

Reads the upstream node output from the ``ARTALIZED_INPUT_upstream_output``
env var (REQ-PIPELINE-034 AC-001) and prints a canned SUCCESS result. Emits
runtime progress headlines by appending lines to the file the engine exposes
via ARTALIZED_HEADLINE_FILE; `artalized run` renders each as this node's live
progress line.
"""

import os
import time


def _headline(text: str) -> None:
    """Append one progress headline to the engine-exposed headline file."""
    headline_file = os.environ.get("ARTALIZED_HEADLINE_FILE")
    if not headline_file:
        return
    with open(headline_file, "a", encoding="utf-8") as handle:
        handle.write(text + "\n")


def main() -> None:
    upstream = os.environ.get("ARTALIZED_INPUT_upstream_output", "")
    _headline("Compiling sources")
    time.sleep(0.5)
    _headline("Packaging artifacts")
    time.sleep(0.5)
    print("[build] SUCCESS")
    if upstream:
        print()
        print("Previous stage output:")
        print(upstream)


if __name__ == "__main__":
    main()
