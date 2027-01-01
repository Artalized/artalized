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

# check-version.sh
# Reads the deployed Artalized version from .artalized/VERSION and reports status.
# Outputs STATUS: DEPLOYED and the recorded version, or STATUS: NOT_DEPLOYED if the
# folder has not been initialized.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ARTALIZED_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
VERSION_FILE="${ARTALIZED_DIR}/VERSION"

if [[ ! -f "${VERSION_FILE}" ]]; then
    echo "STATUS: NOT_DEPLOYED"
    exit 0
fi

DEPLOYED_VERSION="$(cat "${VERSION_FILE}" | tr -d '[:space:]')"
echo "STATUS: DEPLOYED"
echo "DEPLOYED_VERSION: ${DEPLOYED_VERSION}"
