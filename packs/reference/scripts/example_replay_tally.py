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

"""Tally node for `example-replay.yaml` (REQ-PIPELINE-108).

Prints a deterministic word count of the draft it is given. Having no randomness and no
side effects, it is replayed once per side and compared as an output diff.
"""

import os


def main() -> None:
    draft = os.environ.get("ARTALIZED_INPUT_draft", "")
    print(f"[example-replay] tally -- {len(draft.split())} words in the draft")


if __name__ == "__main__":
    main()
