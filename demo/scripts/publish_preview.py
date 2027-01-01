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

"""Demo preview-publish node - gated by the `when-skip-config` pipeline gate.

This node only runs when `when-skip-config.yaml`'s `preview` node's
`when: config.enable_preview_stage == true` gate is truthy - a config value
resolved from that pipeline's own sibling `when-skip-config.config.json`
file, not from the workspace's `.artalized/config.json`. When the gate is
falsy the engine marks this node `skipped` and never invokes this script at
all, so its own output is what makes the run-vs-skip contrast visible: seeing
this line in the run output proves the gate resolved to true.

Reads the upstream node output from stdin and echoes it back alongside a
fixed preview-publish notice.
"""

import sys


def main() -> None:
    upstream = sys.stdin.read()
    print("[publish_preview] preview build published.")
    if upstream:
        print()
        print("Upstream output:")
        print(upstream)


if __name__ == "__main__":
    main()
