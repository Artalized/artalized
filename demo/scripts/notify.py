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

"""Demo notify node - simulates a notification step on the rejected branch.

Reads the upstream node output from the ``ARTALIZED_INPUT_upstream_output``
env var (REQ-PIPELINE-034 AC-001) and prints the rejection notice.

Active-run indicator (REQ-UI-056): while this script is executing, the pipeline
editor toolbar shows an active-run indicator for the development pipeline. Open
the editor alongside this run to verify that the indicator is present and that
tapping it navigates to this run's detail screen in the monitor.
"""

import os


def main() -> None:
    upstream = os.environ.get("ARTALIZED_INPUT_upstream_output", "")
    print("[notify] Rejection notice sent.")
    if upstream:
        print()
        print("Reason:")
        print(upstream)


if __name__ == "__main__":
    main()
