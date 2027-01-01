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
# One-command installer for the Artalized platform (REQ-PLATFORM-071), attached to every
# GitHub Release next to the artalized wheel and sdist. It installs uv when it is missing, then
# installs the one `artalized` distribution as one isolated uv tool, which puts `artalized`,
# `ai`, `artalized-server` and `artalized-engine` on PATH. Running it again upgrades an
# existing installation and leaves it working, restarting an already registered server service
# through `artalized server restart` so it runs the new version (REQ-PLATFORM-078). The server is
# registered as a user service only when you pass --register-service, through the existing
# `artalized server install` command.
# It then checks the extension sandbox prerequisite (bubblewrap and unprivileged user
# namespaces) and warns, with the install command for your distribution, when pipelines cannot
# run yet; a missing sandbox never fails the install.
#
# Usage:
#   curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh
#   curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh -s -- --register-service
#   install.sh [--register-service] [--version X.Y.Z]
#
# Environment (all optional):
#   ARTALIZED_VERSION            install exactly this version instead of the latest
#   ARTALIZED_INDEX_URL          package index holding artalized, searched before uv's default
#                                index (PyPI); third-party dependencies still come from the default
#   ARTALIZED_UV_INSTALLER_URL   where to fetch the uv installer (default: https://astral.sh/uv/install.sh)

set -eu

PACKAGE_NAME="artalized"
# The newest 3.12 release, at least the floor of `requires-python` in platform-dist/pyproject.toml
# (a test pins the two together). Asking uv for it explicitly makes uv fetch a managed interpreter
# when the machine's own Python is older, instead of failing to resolve against that older one.
# 3.12 is the version Artalized is developed on; an open range would get the newest Python there is.
PYTHON_REQUEST="~=3.12.7"
UV_INSTALLER_URL="${ARTALIZED_UV_INSTALLER_URL:-https://astral.sh/uv/install.sh}"
REGISTER_SERVICE="no"
REQUESTED_VERSION="${ARTALIZED_VERSION:-}"

log() {
    printf '%s\n' "$*"
}

fail() {
    printf 'install.sh: %s\n' "$*" >&2
    exit 1
}

usage() {
    cat << 'USAGE'
Usage:
  curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh
  curl -LsSf https://github.com/Artalized/artalized/releases/latest/download/install.sh | sh -s -- --register-service
  install.sh [--register-service] [--version X.Y.Z]

The installer ends by checking the extension sandbox (bubblewrap) and the system's python3. It
warns, and never fails, when one is missing; re-check later with: artalized doctor

Environment (all optional):
  ARTALIZED_VERSION            install exactly this version instead of the latest
  ARTALIZED_INDEX_URL          package index holding artalized, searched before the default index
  ARTALIZED_UV_INSTALLER_URL   where to fetch the uv installer (default: https://astral.sh/uv/install.sh)
USAGE
}

parse_arguments() {
    while [ "$#" -gt 0 ]; do
        case "$1" in
            --register-service)
                REGISTER_SERVICE="yes"
                ;;
            --version)
                [ "$#" -ge 2 ] || fail "--version needs a value"
                REQUESTED_VERSION="$2"
                shift
                ;;
            -h | --help)
                usage
                exit 0
                ;;
            *)
                fail "unknown argument: $1 (try --help)"
                ;;
        esac
        shift
    done
}

fetch_to_stdout() {
    if command -v curl > /dev/null 2>&1; then
        curl -LsSf "$1"
    elif command -v wget > /dev/null 2>&1; then
        wget -qO- "$1"
    else
        fail "need curl or wget to download uv"
    fi
}

ensure_uv() {
    if command -v uv > /dev/null 2>&1; then
        return 0
    fi
    log "uv not found -- installing it from ${UV_INSTALLER_URL}"
    fetch_to_stdout "${UV_INSTALLER_URL}" | sh
    # The uv installer puts uv in UV_INSTALL_DIR, or ~/.local/bin on current releases and
    # ~/.cargo/bin on older ones; this script's PATH does not pick that up by itself.
    PATH="${UV_INSTALL_DIR:-${HOME}/.local/bin}:${HOME}/.cargo/bin:${PATH}"
    export PATH
    command -v uv > /dev/null 2>&1 || fail "uv was installed but is still not on PATH"
}

is_pre_release() {
    case "$1" in
        *a[0-9]* | *b[0-9]* | *rc[0-9]* | *.dev[0-9]*) return 0 ;;
        *) return 1 ;;
    esac
}

install_artalized() {
    requirement="${PACKAGE_NAME}"
    if [ -n "${REQUESTED_VERSION}" ]; then
        requirement="${PACKAGE_NAME}==${REQUESTED_VERSION}"
    fi
    set -- tool install --upgrade --python "${PYTHON_REQUEST}" "${requirement}"
    # A named --index is searched before the default index, and uv stops at the first index
    # that knows a package: artalized resolves from this index alone, never from a same-named
    # project elsewhere, while third-party dependencies fall through to the default index.
    if [ -n "${ARTALIZED_INDEX_URL:-}" ]; then
        set -- "$@" --index "artalized=${ARTALIZED_INDEX_URL}"
    fi
    if [ -n "${REQUESTED_VERSION}" ] && is_pre_release "${REQUESTED_VERSION}"; then
        set -- "$@" --prerelease allow
    fi
    log "Installing ${requirement} with: uv $*"
    uv "$@"
}

register_service() {
    if [ "${REGISTER_SERVICE}" != "yes" ]; then
        log "The server is not registered as a service. Run 'artalized server install' (or re-run with --register-service) to start it at login."
        return 0
    fi
    tool_bin="$(uv tool dir --bin)"
    log "Registering the server as a user service..."
    # `artalized server install` registers the artalized-server it finds on PATH.
    PATH="${tool_bin}:${PATH}" "${tool_bin}/artalized" server install
}

check_sandbox() {
    engine="$(uv tool dir --bin)/artalized-engine"
    if [ ! -x "${engine}" ]; then
        log "Warning: could not check the extension sandbox (${engine} not found). Run 'artalized doctor' to check it."
        return 0
    fi
    # The engine prints the shared, distribution-specific hint itself; a sandbox problem is a
    # warning here, never an install failure.
    if ! "${engine}" check-sandbox --warn-only 2>&1; then
        log "Warning: could not check the extension sandbox. Run 'artalized doctor' to check it."
    fi
}

# `uv tool install --upgrade` replaces the files under a registered server that is still running,
# and a repeat `artalized server install` of an unchanged definition restarts nothing. Restarting
# through `artalized server restart` keeps its prompt when pipelines are running; where it cannot
# be answered (piped to sh) or the server is unreachable, the server restarts itself onto the new
# version once no pipeline is running. The same command also starts a stopped service, so one that
# the user stopped is left alone; one that failed is started on the new version.
restart_registered_service() {
    tool_bin="$(uv tool dir --bin)"
    service_status="$(PATH="${tool_bin}:${PATH}" "${tool_bin}/artalized" server status 2> /dev/null)" || return 0
    case "$(printf '%s\n' "${service_status}" | head -n 1)" in
        "Installed, running"* | "Installed, "*" Failed: "*) ;;
        Installed*)
            log "The registered server is stopped and stays stopped. Run 'artalized server restart' to start it on the new version."
            return 0
            ;;
        *) return 0 ;;
    esac
    log "Restarting the registered server so it runs the new version..."
    if ! PATH="${tool_bin}:${PATH}" "${tool_bin}/artalized" server restart; then
        log "The registered server was not restarted. Run 'artalized server restart' (add --yes to interrupt running pipelines); it also restarts itself onto the new version once no pipeline is running."
    fi
}

report_path_hint() {
    tool_bin="$(uv tool dir --bin)"
    case ":${PATH}:" in
        *":${tool_bin}:"*) ;;
        *) log "Add ${tool_bin} to your PATH (run 'uv tool update-shell', then restart your shell) to use the commands." ;;
    esac
}

main() {
    parse_arguments "$@"
    ensure_uv
    install_artalized
    register_service
    restart_registered_service
    check_sandbox
    report_path_hint
    log "Done. Try: artalized --version"
}

main "$@"
