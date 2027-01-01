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

"""Per-branch check node for the fan-out item-runs demo (REQ-BUG-021).

Runs once per fan-out branch. The engine exposes the node's ``language`` input
via the ``ARTALIZED_INPUT_language`` env var; the French draft is refused so
the gated ``fix`` node runs for that branch only, while the other branches
accept their draft and ``fix`` is skipped for them.
"""

import os


def main() -> None:
    language = os.environ.get("ARTALIZED_INPUT_language", "")
    print("refused" if language == "fr" else "accepted")


if __name__ == "__main__":
    main()
