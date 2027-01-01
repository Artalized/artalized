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
# Installs the generic .venv auto-activation hook (scripts/shell/venv-autoactivate.bash)
# into a developer's shell rc file, so opening a terminal or `cd`-ing into any project
# with a `.venv` activates it automatically, without needing an editor to do it. The
# hook itself is not project-specific and works the same way outside this repo.
#
# The hook is copied inline (not sourced by path) so it keeps working even if this
# worktree is later removed. Idempotent: re-running is a no-op once installed.
#
# Usage:
#   ./scripts/install-shell-hooks.sh [RC_FILE]
#
# RC_FILE defaults to ~/.bashrc.

set -e

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    echo "Usage: $0 [RC_FILE]"
    echo "Installs the .venv auto-activation hook into RC_FILE (default: ~/.bashrc)."
    exit 0
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOOK_SCRIPT="${REPO_ROOT}/scripts/shell/venv-autoactivate.bash"
RC_FILE="${1:-${HOME}/.bashrc}"
MARKER_START="# >>> venv auto-activate >>>"
MARKER_END="# <<< venv auto-activate <<<"

if [[ ! -f "${HOOK_SCRIPT}" ]]; then
    echo "ERROR: hook script not found at ${HOOK_SCRIPT}." >&2
    exit 1
fi

if [[ -f "${RC_FILE}" ]] && grep -qF "${MARKER_START}" "${RC_FILE}"; then
    echo "venv auto-activation already installed in ${RC_FILE}, skipping."
    exit 0
fi

if [[ -f "${RC_FILE}" ]]; then
    cp "${RC_FILE}" "${RC_FILE}.bak.$(date +%Y%m%d%H%M%S)"
fi

{
    echo ""
    echo "${MARKER_START}"
    cat "${HOOK_SCRIPT}"
    echo "${MARKER_END}"
} >> "${RC_FILE}"

echo "Installed venv auto-activation hook into ${RC_FILE}."
echo "Open a new terminal (or 'source ${RC_FILE}') for it to take effect."
