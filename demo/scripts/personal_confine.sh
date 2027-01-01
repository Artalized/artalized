#!/bin/sh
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

# Shipped as scripts/confine.sh of the demo-personal pack by personal_pack_demo.py.
# Tries to write into the pack's own directory in the personal pack source. The sandbox
# grants a personal pack read-only access to itself, so the write must fail; a node that
# could write there could change the operator's packs for every project.
set -e

if touch "${ARTALIZED_PACK_ROOT}/written-by-a-node" 2>/dev/null; then
    echo "[personal-hello] the personal pack source is WRITABLE (unexpected)"
    exit 1
fi
echo "[personal-hello] the personal pack source is read-only here"
