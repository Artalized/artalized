#!/usr/bin/env bash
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
#
# Pipeline node: collect_diff (quick-commit). Emits the staged diff as the node's
# typed `diff` output and fails clearly when nothing is staged.
set -euo pipefail

staged_diff=$(git diff --cached)
if [[ -z "${staged_diff}" ]]; then
    echo "quick-commit: nothing is staged (git diff --cached is empty)" >&2
    exit 1
fi

printf '%s' "${staged_diff}" | python3 -c '
import json, os, sys
with open(os.environ["ARTALIZED_OUTPUT_FILE"], "w", encoding="utf-8") as output_file:
    json.dump({"diff": sys.stdin.read()}, output_file)
'
