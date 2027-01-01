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
# Full demo launcher: kills any existing server, starts the demo server, waits
# for it to be reachable, initialises the workspace, then launches the Flutter UI.
# Server output is written to .artalized/server.log in this checkout.
#
# Usage:
#   ./demo/launch.sh [--clean] [--no-flutter] [--no-auth] [--dev-identities]
#
# Options:
#   --clean   Pass --clean through to demo/init.sh (removes the workspace
#             declared in .artalized/dev.json before recreating it).
#   --no-flutter  Start the server (and init the workspace) but skip launching
#                 the Flutter UI.
#   --no-auth Start the server in no-auth mode (sign-in optional) and register the
#             workspace without a session token. Unblocks the autonomous e2e
#             runner with no prior UI login, and the Flutter UI too: it probes the
#             server at startup and adopts the shared anonymous session instead of
#             showing the Google sign-in screen. Independent of --no-flutter, but
#             the two are typically combined for headless runs.
#   --dev-identities  Start the server with authentication ON but verifying against
#             demo/addon-identities.json instead of the real identity provider, and
#             register the workspace as the fixture owner identity. This is the mode
#             the governed add-on demo needs: it requires two distinct verified
#             identities at once, which --no-auth cannot provide. Mutually exclusive
#             with --no-auth.

set -e

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER_HOST="127.0.0.1"
# One log per checkout: a shared file would hand this launch another server's port.
SERVER_LOG="${REPO_ROOT}/.artalized/server.log"
CLEAN_FLAG=""
NO_FLUTTER=false
NO_AUTH_FLAG=""
DEV_IDENTITIES=false
# Must match the first identity in demo/addon-identities.json.
DEV_OWNER_TOKEN="demo-owner-token"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --clean) CLEAN_FLAG="--clean"; shift ;;
        --no-flutter) NO_FLUTTER=true; shift ;;
        --no-auth) NO_AUTH_FLAG="--no-auth"; shift ;;
        --dev-identities) DEV_IDENTITIES=true; shift ;;
        *) echo "Unknown option: $1" >&2; exit 1 ;;
    esac
done

if [[ "${DEV_IDENTITIES}" == "true" && -n "${NO_AUTH_FLAG}" ]]; then
    echo "ERROR: --dev-identities and --no-auth are mutually exclusive." >&2
    echo "  --no-auth binds one shared anonymous session with no identity, so nothing" >&2
    echo "  identity-derived (add-on classification, allowlisting, grants) can engage." >&2
    exit 1
fi

DEV_IDENTITIES_FLAG=""
INIT_AUTH_ARGS=()
if [[ "${DEV_IDENTITIES}" == "true" ]]; then
    DEV_IDENTITIES_FLAG="--dev-identities ${REPO_ROOT}/demo/addon-identities.json"
    INIT_AUTH_ARGS=(--id-token "${DEV_OWNER_TOKEN}")
elif [[ -n "${NO_AUTH_FLAG}" ]]; then
    INIT_AUTH_ARGS=("${NO_AUTH_FLAG}")
fi

# ── Step 1: stop any existing server ─────────────────────────────────────────
# Frees the port recorded in .artalized/dev.json by the PID actually bound to it
# (see demo/scripts/stop_dev_server.py) rather than by a process-name match, which
# can miss the real server process and leave the port bound. Blocks until the port
# is confirmed free; a nonzero exit here (surfaced via `set -e`) names the port and
# the holding PID.
echo "=== Step 1: Stopping any existing server ==="
python3 "${REPO_ROOT}/demo/scripts/stop_dev_server.py" "${REPO_ROOT}"

# ── Step 1b: wire the unified dev venv ────────────────────────────────────────
# The server runs from THIS worktree's unified dev venv and invokes
# `artalized-engine` / `artalized-mock-agent` as subprocesses; all three are
# editable-installed into the same `.venv`, so the engine resolves as an
# interpreter sibling with no PATH prepend and no per-package venvs. Wire the
# venv on first launch (idempotent).
VENV_DIR="${REPO_ROOT}/.venv"
if [[ ! -x "${VENV_DIR}/bin/artalized-engine" ]]; then
    echo "=== Step 1b: Wiring the unified dev venv (scripts/dev-setup.sh) ==="
    "${REPO_ROOT}/scripts/dev-setup.sh"
fi
mkdir -p "${REPO_ROOT}/.artalized"

echo ""
echo "=== Step 2: Starting demo server (logs → ${SERVER_LOG}) ==="
# The demo points the personal pack source at a demo-owned directory holding one sample
# pack, never at the operator's real ~/.artalized/packs. The server reads the source when
# it starts, so it is created first; an explicit ARTALIZED_PERSONAL_PACK_SOURCE wins.
export ARTALIZED_PERSONAL_PACK_SOURCE="${ARTALIZED_PERSONAL_PACK_SOURCE:-/tmp/artalized-demo-personal-packs}"
python3 "${REPO_ROOT}/demo/scripts/personal_pack_demo.py" prepare

# Emptied here rather than by the redirect below, which runs in the background
# child: step 3 could otherwise read the previous run's ready line and port.
: > "${SERVER_LOG}"

# The server shells out to `artalized-engine` by bare name to install packs, so
# the dev venv's bin directory has to be on the server process's PATH.
# PYTHONPATH pins the server AND the engine subprocess it spawns to this checkout's
# source: a shared or symlinked .venv may be editable-installed from another checkout.
PYTHONUNBUFFERED=1 \
    PATH="${VENV_DIR}/bin:${PATH}" \
    PYTHONPATH="$(python3 "${REPO_ROOT}/demo/scripts/worktree_source_path.py" "${REPO_ROOT}")" \
    bash -c "cd '${REPO_ROOT}/server' && '${VENV_DIR}/bin/python' -m artalized_server --artalized-root '${REPO_ROOT}' ${NO_AUTH_FLAG} ${DEV_IDENTITIES_FLAG}" \
    > "${SERVER_LOG}" 2>&1 &
SERVER_PID=$!
echo "Server PID: ${SERVER_PID}"

# ── Step 3: wait for the server ready line, then verify health ────────────────
echo ""
echo "=== Step 3: Waiting for server config and health ==="
# The server prints "Artalized server running on ws://host:PORT" after it has
# bound its listening socket. Waiting for that line is more robust than polling
# dev.json because the server may write dev.json to an ancestor .artalized/
# directory (e.g. ~/.artalized/) rather than ${REPO_ROOT}/.artalized/ when no
# project-level .artalized/ directory exists. Each tick is 0.5 s; TIMEOUT=60 → 30 s.
# The server venv is pre-warmed above, so startup is normally ~1 s; the wider
# window is headroom for a busy machine, not for a cold `uv` resolve.
TIMEOUT=60
ELAPSED=0

until grep -q "Artalized server running on ws://" "${SERVER_LOG}" 2>/dev/null; do
    if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
        echo "ERROR: Server process exited unexpectedly. Check ${SERVER_LOG}." >&2
        cat "${SERVER_LOG}" >&2
        exit 1
    fi
    if [[ "${ELAPSED}" -ge "${TIMEOUT}" ]]; then
        echo "ERROR: Server did not become ready within $((TIMEOUT / 2))s. Check ${SERVER_LOG}." >&2
        cat "${SERVER_LOG}" >&2
        exit 1
    fi
    sleep 0.5
    ELAPSED=$((ELAPSED + 1))
done

# Parse the port from the log: "Artalized server running on ws://127.0.0.1:PORT"
SERVER_PORT="$(grep -o 'ws://[^:]*:[0-9]*' "${SERVER_LOG}" | tail -1 | grep -o '[0-9]*$')"
[[ -z "${SERVER_PORT}" ]] && SERVER_PORT="8765"
echo "Server is ready (port ${SERVER_PORT})."

# ── Step 4: initialise demo workspace ────────────────────────────────────────
# init.sh registers the project + pipelines. In no-auth mode (--no-auth) the
# server accepts connections without a session token, so init.sh is run
# token-free; otherwise init.sh falls back to a keyring/session lookup, and an
# empty token means registration is skipped and the UI surfaces an empty workspace.
echo ""
bash "${REPO_ROOT}/demo/init.sh" --strict ${CLEAN_FLAG:+"${CLEAN_FLAG}"} ${INIT_AUTH_ARGS[@]+"${INIT_AUTH_ARGS[@]}"}

# ── Step 5: launch the Flutter client ────────────────────────────────────────
# The client lives in its own repository. A checkout next to the main platform
# checkout (or ARTALIZED_CLIENT_DIR) is launched with `flutter run`; without one,
# the step says where to get the client and shows the server address.
if [[ "${NO_FLUTTER}" == "true" ]]; then
    echo ""
    echo "=== Step 5: Skipped (--no-flutter) ==="
    exit 0
fi
echo ""
echo "=== Step 5: Launching the Flutter client ==="
_MAIN_CHECKOUT="$(dirname "$(git -C "${REPO_ROOT}" rev-parse --path-format=absolute --git-common-dir 2>/dev/null || echo "${REPO_ROOT}/.git")")"
CLIENT_DIR="${ARTALIZED_CLIENT_DIR:-${_MAIN_CHECKOUT}/../artalized-ui}"
if [[ ! -f "${CLIENT_DIR}/pubspec.yaml" ]]; then
    echo "No client checkout at ${CLIENT_DIR} (set ARTALIZED_CLIENT_DIR to point at one)."
    echo "Get the client from https://github.com/Artalized/artalized-ui to use it here."
    echo "The server is running at http://127.0.0.1:${SERVER_PORT}."
    exit 0
fi
_ENV_FILE="$HOME/.artalized/dev.env.json"
[[ -f "$_ENV_FILE" ]] || _ENV_FILE="${CLIENT_DIR}/dev.env.json"
_SECRET="$(jq -r .GOOGLE_CLIENT_SECRET "$_ENV_FILE" 2>/dev/null || true)"
cd "${CLIENT_DIR}" && flutter run -d linux --dart-define=GOOGLE_CLIENT_SECRET="${_SECRET}"
