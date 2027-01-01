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
# Wire the unified per-checkout development venv. Editable-installs the Artalized
# client, engine, server, mock agent, and marketplace catalog into the checkout's
# own `.venv`, so a single `source .venv/bin/activate` puts `ai`, `artalized`,
# `artalized-engine`, `artalized-server`, `artalized-mcp-server`,
# `artalized-mock-agent`, and `artalized-catalog` on PATH — all running this
# checkout's source, with live edits picked up (no reinstall).
#
# The script creates `.venv` with uv when it is absent and reuses an existing one
# untouched (for example one a worktree provisioner already created). Run it once
# after cloning (and again only if a package's dependencies change). The install is
# idempotent, and a routine re-provision of the venv never removes the editable
# installs made here.
#
# Usage:
#   ./scripts/dev-setup.sh

set -e

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_DIR="${REPO_ROOT}/.venv"
VENV_PYTHON="${VENV_DIR}/bin/python"

if ! command -v uv >/dev/null 2>&1; then
    echo "ERROR: uv is required but was not found on PATH." >&2
    echo "Install it from https://docs.astral.sh/uv/getting-started/installation/" >&2
    exit 1
fi

if [[ ! -x "${VENV_PYTHON}" ]]; then
    echo "=== Creating the development venv at ${VENV_DIR} ==="
    # 3.12.7 is the CLI's requires-python; uv fetches a managed interpreter when the
    # host's is older.
    uv venv --python ">=3.12.7" "${VENV_DIR}"
fi

echo "=== Installing the Artalized stack (editable) into ${VENV_DIR} ==="
# --python + a pinned VIRTUAL_ENV force the install into the worktree venv rather
# than any inherited/ambient environment.
VIRTUAL_ENV="${VENV_DIR}" uv pip install --python "${VENV_PYTHON}" \
    -e "${REPO_ROOT}/packs-dist" \
    -e "${REPO_ROOT}/cli" \
    -e "${REPO_ROOT}/pipeline" \
    -e "${REPO_ROOT}/server" \
    -e "${REPO_ROOT}/mock" \
    -e "${REPO_ROOT}/catalog"

echo ""
echo "=== Checking out referenced packs at their pinned revisions ==="
# The same step CI runs. It reads the `checkout` entries of .artalized/dependencies.json,
# so this script never repeats the repository list; an existing checkout is left alone
# because it may hold work in progress. A pack whose repository this machine cannot reach
# (a private one) is a named warning here, not a failure, so a public clone completes.
"${VENV_PYTHON}" "${REPO_ROOT}/scripts/checkout-referenced-packs.py" \
    --workspace "${REPO_ROOT}" --keep-existing --warn-unreachable

echo ""
echo "=== Verifying console-scripts resolve in the venv ==="
missing=0
for exe in ai artalized artalized-engine artalized-server artalized-mcp-server artalized-mock-agent artalized-catalog; do
    if [[ -x "${VENV_DIR}/bin/${exe}" ]]; then
        echo "  ok: ${exe}"
    else
        echo "  MISSING: ${exe}" >&2
        missing=1
    fi
done

if [[ "${missing}" -ne 0 ]]; then
    echo "ERROR: one or more console-scripts did not install into ${VENV_DIR}/bin." >&2
    exit 1
fi

echo ""
echo "=== Checking the extension sandbox prerequisite ==="
# Warn rather than fail: the venv is still usable for everything that does not
# execute a pipeline node, and the engine itself refuses to start under
# enforced mode, so this is a heads-up rather than the enforcement point.
"${VENV_PYTHON}" "${REPO_ROOT}/scripts/check-sandbox.py" --warn-only

echo ""
echo "=== Installing the shell .venv auto-activation hook ==="
"${REPO_ROOT}/scripts/install-shell-hooks.sh"

echo ""
echo "Unified dev venv ready. Activate it with:"
echo "  source ${VENV_DIR}/bin/activate"
echo "or open a new terminal -- the shell hook just installed activates it"
echo "automatically whenever you cd into a directory with a .venv."
echo "Then run the stack directly, e.g. 'ai --help', 'artalized run <pipeline>',"
echo "or start the server from this worktree with ./scripts/start-server.sh."
