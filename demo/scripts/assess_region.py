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

"""Per-branch interior node for the static fan-out aggregation demo.

The fan-out spawns one branch per region and runs this script inside each
branch. The engine resolves the node's ``input`` map and exposes it via the
``ARTALIZED_INPUT_region`` env var (REQ-PIPELINE-034 AC-001) -- the ``region``
field carries this branch's ``${item.value}``. The script emits a one-line
assessment for the branch's region, and the fan-out's ``outputs:`` block
collects each branch's line into the ordered ``assessments`` list that the
downstream ``report`` node consumes.
"""

import os


def main() -> None:
    region = os.environ.get("ARTALIZED_INPUT_region", "unknown")
    print(f"{region}: healthy")


if __name__ == "__main__":
    main()
