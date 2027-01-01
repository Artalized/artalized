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
# Artalized e2e test runner.
#
# Discovers all scenario YAMLs across the configured roots — the demo tree
# (demo/pipelines/<pipeline>/tests/) and the reference-pack tree
# (packs/reference/tests/) — drives a running server over WebSocket, and
# reports Pass/Fail per scenario.
#
# Prerequisites:
#   - Server running (demo/launch.sh or VS Code task 'Artalized: Start Server')
#   - Demo workspace initialised (demo/init.sh)
#   - Demo pipelines registered (demo/register.sh)
#   - mock binding profile active for development pipeline nodes
#   - pipeline venv available (cd pipeline && uv sync)
#
# Usage:
#   ./demo/run-tests.sh [--token TOKEN] [--scenario NAME] [--no-auth]
#
# Options:
#   --token TOKEN    Session token (default: read from system keyring)
#   --scenario NAME  Run only the scenario whose filename stem matches NAME
#   --no-auth        No-auth mode: skip the session-token requirement. The server
#                    must be running with no-auth mode active (server.json "no_auth": true
#                    or `scripts/start-server.sh --no-auth`) so it accepts the anonymous resume.
#                    Unblocks automated e2e runs with no prior UI login.

set -e

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_JSON="${REPO_ROOT}/.artalized/dev.json"

TOKEN=""
NO_AUTH=0
EXTRA_ARGS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --token)
            TOKEN="$2"
            shift 2
            ;;
        --scenario)
            EXTRA_ARGS+=(--scenario "$2")
            shift 2
            ;;
        --no-auth)
            NO_AUTH=1
            EXTRA_ARGS+=(--no-auth)
            shift
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 1
            ;;
    esac
done

if [[ -z "$TOKEN" && "$NO_AUTH" -eq 0 ]]; then
    _KEYRING_JSON="$(secret-tool lookup account 'com.artalized.artalized_ui.secureStorage' 2>/dev/null || true)"
    if [[ -n "$_KEYRING_JSON" ]]; then
        TOKEN="$(echo "$_KEYRING_JSON" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('artalized.session_token',''))" 2>/dev/null || true)"
    fi
fi

if [[ -z "$TOKEN" && "$NO_AUTH" -eq 0 ]]; then
    echo "ERROR: No session token found." >&2
    echo "" >&2
    echo "Please either:" >&2
    echo "  1. Log in via the UI first (UI writes the token to the system keyring)" >&2
    echo "  2. Pass it directly: ./demo/run-tests.sh --token <your-token>" >&2
    echo "  3. Run against a no-auth server: ./demo/run-tests.sh --no-auth" >&2
    exit 1
fi

# Run from the server directory so uv picks up its venv (websockets dependency)
cd "$REPO_ROOT/server"
if [[ -n "$TOKEN" ]]; then
    uv run python ../demo/run_tests.py --token "$TOKEN" "${EXTRA_ARGS[@]}"
else
    uv run python ../demo/run_tests.py "${EXTRA_ARGS[@]}"
fi
