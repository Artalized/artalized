#!/usr/bin/env python3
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
# Verifies the artifacts a release builds, end to end, from the local dist directory (no
# network, no repository checkout needed by the installed platform): it installs the built
# `artalized` wheel -- the one distribution a release builds (REQ-PLATFORM-071) -- as one
# isolated uv tool environment, starts artalized-server on a loopback port,
# lists the available packs through the server's public WebSocket API, asserts the listed set
# equals SHIPPABLE_PACKS (the allowlist declared in packs-dist/hatch_build.py) exactly, and
# then runs a no-input reference pipeline on its scripted mock workflow to completion.
#
# Companion of scripts/verify-published-install.py, which proves the same install from a
# published package index. The allowlist itself is enforced at build time by the packs build
# hook and, after the build, by release.inspect_artifacts; this script proves the result
# behaves as a working platform. Everything runs on loopback with no external side effect.
#
# Usage:
#   scripts/verify-built-install.py --dist-dir DIR --version X.Y.Z [--keep]

from __future__ import annotations

import argparse
import ast
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
_HATCH_BUILD = _REPO_ROOT / "packs-dist" / "hatch_build.py"
_ALLOWLIST_NAME = "SHIPPABLE_PACKS"

# A no-input, script-only pipeline of the reference pack: it needs no AI tool, so it runs to
# completion on the installed platform alone (the agent-backed examples need a mock agent
# binary that only a development checkout provides).
_REFERENCE_PIPELINE = "reference:example-merge"

# The one distribution a release builds; its tool environment carries every command.
_DISTRIBUTION = "artalized"

_SERVER_START_TIMEOUT_SECONDS = 60
_RUN_TIMEOUT_SECONDS = 300
_COMPLETED_LINE = re.compile(r"^run \S+ completed\b", re.MULTILINE)

# Executed by the server tool's own interpreter, which carries the websockets dependency.
_LIST_PACKS_SNIPPET = """
import asyncio, json, sys
import websockets

async def list_pack_names(url):
    async with websockets.connect(url) as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": ""}))
        while True:
            reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            if reply.get("type") in ("auth_ok", "auth_error"):
                break
        await ws.send(json.dumps({"type": "list_available_packs"}))
        while True:
            reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=15))
            if reply.get("type") == "available_packs_list":
                return [pack["name"] for pack in reply["packs"]]
            if reply.get("type") == "error":
                raise SystemExit("server error: " + str(reply.get("message")))

print(json.dumps(asyncio.run(list_pack_names(sys.argv[1]))))
"""


class VerificationError(Exception):
    pass


def read_shippable_packs(hatch_build_path: Path) -> frozenset[str]:
    """Read the SHIPPABLE_PACKS literal from the packs build hook without importing it.

    The hook imports hatchling, which this script's interpreter need not have, so the
    constant is read from the syntax tree. Only a literal collection of strings is accepted.
    """
    try:
        source = hatch_build_path.read_text(encoding="utf-8")
    except OSError as error:
        raise VerificationError(f"cannot read {hatch_build_path}: {error}") from error
    value_node = _find_assigned_value(ast.parse(source), _ALLOWLIST_NAME)
    if value_node is None:
        raise VerificationError(f"{hatch_build_path} declares no {_ALLOWLIST_NAME}")
    try:
        return _literal_pack_names(value_node)
    except (ValueError, TypeError) as error:
        raise VerificationError(
            f"{_ALLOWLIST_NAME} in {hatch_build_path} must be a literal collection of pack names"
        ) from error


def _find_assigned_value(module: ast.Module, name: str) -> ast.expr | None:
    found = None
    for statement in module.body:
        if isinstance(statement, ast.Assign):
            if any(
                isinstance(target, ast.Name) and target.id == name for target in statement.targets
            ):
                found = statement.value
        elif isinstance(statement, ast.AnnAssign):
            if isinstance(statement.target, ast.Name) and statement.target.id == name:
                found = statement.value
    return found


def _literal_pack_names(node: ast.expr) -> frozenset[str]:
    """Evaluate a literal tuple/list/set, optionally wrapped in frozenset()/set()/tuple()."""
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id
        in {
            "frozenset",
            "set",
            "tuple",
            "list",
        }
    ):
        if len(node.args) != 1 or node.keywords:
            raise ValueError("unsupported constructor call")
        node = node.args[0]
    names = ast.literal_eval(node)
    if not isinstance(names, (tuple, list, set, frozenset)) or not all(
        isinstance(n, str) for n in names
    ):
        raise TypeError("not a collection of strings")
    return frozenset(names)


def compare_listed_packs(listed, allowlist) -> None:
    """Raise unless the listed pack names equal the allowlist exactly."""
    listed_names = set(listed)
    allowed_names = set(allowlist)
    unexpected = sorted(listed_names - allowed_names)
    missing = sorted(allowed_names - listed_names)
    if not listed_names:
        raise VerificationError("the server listed no packs at all")
    problems = []
    if unexpected:
        problems.append(f"unexpected packs listed: {', '.join(unexpected)}")
    if missing:
        problems.append(f"packs missing from the listing: {', '.join(missing)}")
    if problems:
        raise VerificationError(
            f"the installed pack listing differs from {_ALLOWLIST_NAME}; " + "; ".join(problems)
        )


def wheel_path(dist_dir: Path, version: str) -> Path:
    wheel = dist_dir / f"{_DISTRIBUTION}-{version}-py3-none-any.whl"
    if not wheel.is_file():
        raise VerificationError(f"built wheel not found: {wheel}")
    return wheel


def install_command(dist_dir: Path, version: str) -> list[str]:
    """The `uv tool install` command for the built artalized wheel."""
    return ["uv", "tool", "install", "--force", str(wheel_path(dist_dir, version))]


def tool_python(workspace: Path) -> Path:
    """The interpreter of the one isolated tool environment the install creates."""
    return workspace / "tools" / _DISTRIBUTION / "bin" / "python"


def run_completed(output: str) -> bool:
    """Whether `artalized run` output reports the run as completed."""
    return _COMPLETED_LINE.search(output) is not None


def _run(
    command: list[str], *, env: dict[str, str], cwd: Path | None = None, timeout: int | None = None
):
    return subprocess.run(
        command,
        env=env,
        cwd=str(cwd) if cwd is not None else None,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def _uv_cache_dir() -> str:
    result = subprocess.run(["uv", "cache", "dir"], capture_output=True, text=True, check=False)
    return result.stdout.strip()


def _isolated_env(workspace: Path) -> dict[str, str]:
    """An environment whose uv tools, home and PATH never touch the caller's own."""
    bin_dir = workspace / "bin"
    home = workspace / "home"
    home.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["UV_CACHE_DIR"] = env.get("UV_CACHE_DIR") or _uv_cache_dir()
    env["UV_TOOL_DIR"] = str(workspace / "tools")
    env["UV_TOOL_BIN_DIR"] = str(bin_dir)
    env["HOME"] = str(home)
    # The server installs packs by shelling out to `artalized-engine` under its bare name.
    env["PATH"] = f"{bin_dir}{os.pathsep}{env.get('PATH', '')}"
    env.pop("ARTALIZED_PACK_SOURCE", None)
    return env


def _free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _install_distribution(dist_dir: Path, version: str, env: dict[str, str]) -> None:
    print(f"  installing {_DISTRIBUTION} from {dist_dir}")
    result = _run(install_command(dist_dir, version), env=env)
    if result.returncode != 0:
        raise VerificationError(
            f"'uv tool install' of {_DISTRIBUTION} failed (rc={result.returncode}):\n{result.stderr}"
        )


def _wait_until_healthy(port: int, server: subprocess.Popen) -> None:
    deadline = time.monotonic() + _SERVER_START_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if server.poll() is not None:
            raise VerificationError(f"artalized-server exited early (rc={server.returncode})")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as response:
                if response.status == 200:
                    return
        except (urllib.error.URLError, OSError):
            time.sleep(0.5)
    raise VerificationError(
        f"artalized-server did not become healthy within {_SERVER_START_TIMEOUT_SECONDS}s"
    )


def _start_server(workspace: Path, port: int, env: dict[str, str]) -> subprocess.Popen:
    server_cwd = workspace / "server-cwd"
    server_cwd.mkdir()
    log = (workspace / "server.log").open("w")
    return subprocess.Popen(
        [
            str(workspace / "bin" / "artalized-server"),
            "--no-auth",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--db",
            str(workspace / "state.db"),
            "--config-dir",
            str(server_cwd),
        ],
        env=env,
        cwd=str(server_cwd),
        stdout=log,
        stderr=subprocess.STDOUT,
    )


def _list_packs_through_public_api(workspace: Path, port: int, env: dict[str, str]) -> list[str]:
    server_python = tool_python(workspace)
    result = _run(
        [str(server_python), "-I", "-c", _LIST_PACKS_SNIPPET, f"ws://127.0.0.1:{port}"],
        env=env,
    )
    if result.returncode != 0:
        raise VerificationError(f"listing packs through the public API failed:\n{result.stderr}")
    return json.loads(result.stdout.strip().splitlines()[-1])


def _run_reference_pipeline(workspace: Path, port: int, env: dict[str, str]) -> str:
    project = workspace / "project"
    project.mkdir()
    for git_command in (
        ["git", "init", "-q"],
        [
            "git",
            "-c",
            "user.name=verify",
            "-c",
            "user.email=verify@example.invalid",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "init",
        ],
    ):
        _run(git_command, env=env, cwd=project)
    run_env = {**env, "ARTALIZED_SERVER_URL": f"ws://127.0.0.1:{port}"}
    result = _run(
        [
            str(workspace / "bin" / "artalized"),
            "run",
            "--register",
            "--attach",
            "--binding-profile",
            "mock",
            _REFERENCE_PIPELINE,
        ],
        env=run_env,
        cwd=project,
        timeout=_RUN_TIMEOUT_SECONDS,
    )
    output = result.stdout + result.stderr
    if result.returncode != 0 or not run_completed(result.stdout):
        raise VerificationError(
            f"reference pipeline {_REFERENCE_PIPELINE} did not complete (rc={result.returncode}):\n{output}"
        )
    return result.stdout


def _stop_server(server: subprocess.Popen | None) -> None:
    if server is None or server.poll() is not None:
        return
    server.terminate()
    try:
        server.wait(timeout=15)
    except subprocess.TimeoutExpired:
        server.kill()


def verify(dist_dir: Path, version: str, keep: bool) -> None:
    allowlist = read_shippable_packs(_HATCH_BUILD)
    workspace = Path(tempfile.mkdtemp(prefix="artalized-built-verify-"))
    env = _isolated_env(workspace)
    server: subprocess.Popen | None = None
    try:
        print(f"[1/4] Installing the built {_DISTRIBUTION} wheel from {dist_dir}")
        _install_distribution(dist_dir, version, env)

        print("[2/4] Starting artalized-server on a loopback port")
        port = _free_loopback_port()
        server = _start_server(workspace, port, env)
        _wait_until_healthy(port, server)

        print(f"[3/4] Listing packs through the public API and comparing to {_ALLOWLIST_NAME}")
        listed = _list_packs_through_public_api(workspace, port, env)
        compare_listed_packs(listed, allowlist)
        print(f"  ok: listed packs equal the allowlist: {', '.join(sorted(listed))}")

        print(f"[4/4] Running {_REFERENCE_PIPELINE} on its scripted mock workflow")
        print(_run_reference_pipeline(workspace, port, env).rstrip())

        print(
            "PASS: the built artifacts install, serve exactly the allowlisted packs and run a reference pipeline"
        )
    finally:
        _stop_server(server)
        _run(["uv", "tool", "uninstall", _DISTRIBUTION], env=env)
        if keep:
            print(f"(kept workspace for inspection: {workspace})")
        else:
            shutil.rmtree(workspace, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify the install from locally built release artifacts"
    )
    parser.add_argument(
        "--dist-dir", required=True, type=Path, help="Directory holding the built artalized wheel"
    )
    parser.add_argument("--version", required=True, help="Version of the built wheels, e.g. 0.1.0")
    parser.add_argument(
        "--keep", action="store_true", help="Keep the throwaway workspace for inspection"
    )
    args = parser.parse_args()

    exit_code = 0
    try:
        verify(args.dist_dir.resolve(), args.version, args.keep)
    except (VerificationError, OSError, subprocess.TimeoutExpired) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
