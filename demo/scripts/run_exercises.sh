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
# Run every named exercise of the demo's exercise-carrying pipelines on the
# mock binding (REQ-PLATFORM-060): the reference pack's example-exercises and
# the pipeline improver's demo target. See doc/demo.md and doc/exercises.md.
#
# Usage: demo/scripts/run_exercises.sh [workspace]
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORKSPACE="${1:-$REPO_ROOT/.temp/demo-exercises}"
mkdir -p "$WORKSPACE"

for pipeline in packs/reference/pipelines/example-exercises.yaml \
                demo/pipelines/improver-target-example.yaml; do
    artalized-engine exercise run "$REPO_ROOT/$pipeline" --all \
        --binding-profile mock --workspace "$WORKSPACE"
done
