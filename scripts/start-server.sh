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
# Thin launcher for the Artalized server, started from THIS worktree's unified
# dev venv (the launch is what fixes which framework build runs). Resolves the
# repository root and runs the server from `.venv`, so it executes the worktree's
# server source and shells out to the worktree's `artalized-engine` and
# `artalized-mock-agent` (both installed into the same venv) with no PATH hack
# and no `uv run` prefix. All arguments are forwarded verbatim to the server;
# behavioural settings (port, state DB, workspace) live in .artalized/dev.json.
#
# Usage:
#   ./scripts/start-server.sh [<server-flags>...]

set -e

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_DIR="${REPO_ROOT}/.venv"
VENV_PYTHON="${VENV_DIR}/bin/python"

# The unified dev venv carries the whole stack. If it has not been wired yet
# (fresh worktree), do it now via the idempotent dev-setup step.
if [[ ! -x "${VENV_DIR}/bin/artalized-engine" ]]; then
    echo "Wiring the unified dev venv (scripts/dev-setup.sh)..."
    "${REPO_ROOT}/scripts/dev-setup.sh"
fi

# --artalized-root points the server at the source `packs/` tree so packs are
# listable and installable regardless of the directory the script is run from.
# The venv's bin directory joins PATH because the server installs packs by
# shelling out to `artalized-engine` under its bare name.
export PATH="${VENV_DIR}/bin:${PATH}"

# Server output is persisted so a failure stays diagnosable after the terminal
# panel is gone. The log is anchored at THIS worktree's .artalized/ -- the same
# per-worktree runtime directory that holds dev.json and state.db -- so servers
# started from different worktrees never clobber each other's output. It is
# truncated on every start: the value is the most recent run, and an unbounded
# dev log is the larger risk. The path is exported so the server can publish it
# as the `log_path` field of .artalized/dev.json.
export ARTALIZED_SERVER_LOG="${REPO_ROOT}/.artalized/server.log"
mkdir -p "$(dirname "${ARTALIZED_SERVER_LOG}")"
: > "${ARTALIZED_SERVER_LOG}"
echo "Server log: ${ARTALIZED_SERVER_LOG}"

# stdout is a pipe now rather than a tty, so Python switches to block buffering
# and the terminal would lag several kilobytes behind the running server. Force
# unbuffered output so the live view and the log stay current.
export PYTHONUNBUFFERED=1

# Each stream is teed through its own process substitution rather than through a
# `... 2>&1 | tee` pipeline. Two properties depend on this shape:
#   - `exec` is preserved, so the server -- not a surviving bash launcher -- owns
#     the script's PID. A SIGTERM aimed at the launcher (VS Code task
#     termination, `kill` on the script's PID) reaches the server instead of
#     leaving it orphaned holding the dev port, and the server's exit status is
#     the script's exit status with no PIPESTATUS handling.
#   - stderr stays stderr for the caller instead of collapsing into stdout, so a
#     wrapper or CI step can still separate the streams while both still land in
#     the log.
exec > >(tee -a "${ARTALIZED_SERVER_LOG}") 2> >(tee -a "${ARTALIZED_SERVER_LOG}" >&2)

exec "${VENV_PYTHON}" -m artalized_server --artalized-root "${REPO_ROOT}" "$@"
