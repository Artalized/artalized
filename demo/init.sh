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
# One-step demo initialisation: deploys the workspace then tries to register the
# pipeline. Missing prerequisites (server not running, no session token) are
# reported as guidance rather than hard failures so the task stays useful even
# when the stack is only partially up.
#
# Usage:
#   ./demo/init.sh [--clean] [--token <token>] [--id-token <token>] [--strict]
#
# Options:
#   --clean           Remove the workspace declared in .artalized/dev.json
#                     before recreating it.
#   --token <token>   Provide the session token directly (skips keyring lookup).
#   --id-token <token>  Authenticate with an ID token instead of a session token.
#                     Use against a server started with --dev-identities. Forwarded
#                     to demo/register.sh.
#   --strict          Exit non-zero when registration is skipped (server not
#                     reachable or no token). Use this when the server is known
#                     to be running (e.g. launched via VS Code task dependsOn).
#   --no-auth         No-auth mode: skip the session-token requirement and register
#                     against a no-auth server (no UI login needed). Forwarded
#                     to demo/register.sh.

set -e

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# The server guarantees dev.json at ${REPO_ROOT}/.artalized/dev.json (AC-001/AC-002).
DEV_JSON="${REPO_ROOT}/.artalized/dev.json"
CLEAN_FLAG=""
TOKEN=""
ID_TOKEN=""
STRICT=0
NO_AUTH=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --clean)
            CLEAN_FLAG="--clean"
            shift
            ;;
        --token)
            TOKEN="$2"
            shift 2
            ;;
        --id-token)
            ID_TOKEN="$2"
            shift 2
            ;;
        --strict)
            STRICT=1
            shift
            ;;
        --no-auth)
            NO_AUTH=1
            shift
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 1
            ;;
    esac
done

# ── Step 1: workspace setup (always runs) ────────────────────────────────────
echo "=== Step 1: Setting up demo workspace ==="
# shellcheck source=demo/setup.sh
bash "$REPO_ROOT/demo/setup.sh" ${CLEAN_FLAG:+"$CLEAN_FLAG"}

# ── Step 2: resolve session token ────────────────────────────────────────────
echo ""
echo "=== Step 2: Registering demo pipeline ==="

if [[ -z "$TOKEN" && -z "$ID_TOKEN" && "$NO_AUTH" -eq 0 ]]; then
    # flutter_secure_storage on Linux stores all keys as a single JSON blob
    # under one libsecret item with attribute account=<APP_ID>.secureStorage.
    _KEYRING_JSON="$(secret-tool lookup account 'com.artalized.artalized_ui.secureStorage' 2>/dev/null || true)"
    if [[ -n "$_KEYRING_JSON" ]]; then
        TOKEN="$(echo "$_KEYRING_JSON" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('artalized.session_token',''))" 2>/dev/null || true)"
    fi
fi

if [[ -z "$TOKEN" && -z "$ID_TOKEN" && "$NO_AUTH" -eq 0 ]]; then
    echo ""
    if [[ "$STRICT" -eq 1 ]]; then
        echo "ERROR: no session token found — registration required in strict mode." >&2
        echo "Log in via the Flutter UI first, then re-run this task." >&2
        echo "(Or start the server in no-auth mode and pass --no-auth to skip login.)" >&2
        exit 1
    fi
    echo "Skipping registration — no session token found."
    echo ""
    echo "To complete setup:"
    echo "  1. Start the server:  VS Code task 'Artalized: Start Server'"
    echo "  2. Start the client:  its repository's VS Code task 'Artalized: Run client (Linux)'"
    echo "  3. Log in via the UI"
    echo "  4. Run this task again, or: ./demo/register.sh"
    echo "  (Or run a no-auth server and: ./demo/init.sh --no-auth)"
    exit 0
fi

# ── Step 3: verify server is reachable before attempting WebSocket ────────────
SERVER_HOST="127.0.0.1"
# Read the port from dev.json when available; fall back to 8765 for the
# single-worktree / no-.artalized/ case (AC-004 fallback mode).
if [[ -f "$DEV_JSON" ]]; then
    SERVER_PORT="$(python3 -c "import json; d=json.load(open('${DEV_JSON}')); print(d['port'])")"
else
    SERVER_PORT="8765"
fi

if ! bash -c "echo > /dev/tcp/${SERVER_HOST}/${SERVER_PORT}" 2>/dev/null; then
    echo ""
    if [[ "$STRICT" -eq 1 ]]; then
        echo "ERROR: server not reachable at ${SERVER_HOST}:${SERVER_PORT} — required in strict mode." >&2
        exit 1
    fi
    echo "Skipping registration — server is not reachable at ${SERVER_HOST}:${SERVER_PORT}."
    echo ""
    echo "To complete setup:"
    echo "  1. Start the server:  VS Code task 'Artalized: Start Server'"
    echo "  2. Run this task again, or: ./demo/register.sh"
    exit 0
fi

# ── Step 4: register pipeline ────────────────────────────────────────────────
# In no-auth mode register without a token (the no-auth server accepts the
# anonymous resume); otherwise pass the resolved session token.
if [[ "$NO_AUTH" -eq 1 ]]; then
    REGISTER_ARGS=(--no-auth)
elif [[ -n "$ID_TOKEN" ]]; then
    REGISTER_ARGS=(--id-token "$ID_TOKEN")
else
    REGISTER_ARGS=(--token "$TOKEN")
fi

if [[ "$STRICT" -eq 1 ]]; then
    bash "$REPO_ROOT/demo/register.sh" "${REGISTER_ARGS[@]}"
else
    set +e
    bash "$REPO_ROOT/demo/register.sh" "${REGISTER_ARGS[@]}"
    _REGISTER_STATUS=$?
    set -e
    if [[ "$_REGISTER_STATUS" -eq 2 ]]; then
        echo ""
        echo "Skipping registration — session token is expired or invalid."
        echo ""
        echo "To complete setup:"
        echo "  1. Start the client:  its repository's VS Code task 'Artalized: Run client (Linux)'"
        echo "  2. Log in via the UI (writes a fresh token to the keyring)"
        echo "  3. Run this task again, or: ./demo/register.sh"
        exit 0
    elif [[ "$_REGISTER_STATUS" -ne 0 ]]; then
        echo "Registration failed (exit $_REGISTER_STATUS). Re-run once the server is ready." >&2
        exit "$_REGISTER_STATUS"
    fi
fi

# ── Step 5: record the history the deep and pipeline audits read ─────────────
# REQ-PIPELINE-152: a deep audit is planned from recorded runs, so each demo pipeline
# named below is run for real until its history suffices. Nothing here plans or approves
# an audit. Idempotent: a server that already holds the history triggers nothing.
echo ""
echo "=== Step 5: Recording the run history the deep audit plans from ==="
STATE_DB="$(python3 -c "import json; d=json.load(open('${DEV_JSON}')); print(d['state_db_path'])")"
DEMO_DIR="$(python3 -c "import json; d=json.load(open('${DEV_JSON}')); print(d['workspace_path'])")"
SEED_AUTH_ARGS=()
if [[ -n "$ID_TOKEN" ]]; then
    SEED_AUTH_ARGS=(--id-token "$ID_TOKEN")
elif [[ "$NO_AUTH" -eq 0 ]]; then
    SEED_AUTH_ARGS=(--session-token "$TOKEN")
fi
"$REPO_ROOT/.venv/bin/python" "$REPO_ROOT/demo/scripts/seed_audit_history.py" \
    --url "ws://${SERVER_HOST}:${SERVER_PORT}" \
    --workspace "$DEMO_DIR" \
    --db "$STATE_DB" \
    --pipeline-config deep-audit-target.yaml \
    --pipeline-config example-deep-audit.yaml \
    --pipeline-config audit-patch-target.yaml \
    --pipeline-audit-config fanout-merge.yaml \
    --pipeline-audit-config bounded-retry.yaml \
    ${SEED_AUTH_ARGS[@]+"${SEED_AUTH_ARGS[@]}"}
