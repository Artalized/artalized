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

"""Upstream scope producer for the scoped-review fan-out demo (REQ-PIPELINE-062).

Emits a newline-delimited list of review scopes, runtime-computed rather than
hardcoded in the pipeline YAML -- the dynamic `fan-out` node downstream
resolves its branch count and per-branch values from this output at runtime
(REQ-PIPELINE-017), one branch per non-empty line.
"""


def main() -> None:
    for scope in ("payments-service", "auth-service", "billing-service"):
        print(scope)


if __name__ == "__main__":
    main()
