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
# Verifies the one-command install of the single `artalized` distribution (REQ-PLATFORM-071)
# end to end, from a published source -- never a
# local filesystem path or file:// URL, and never from inside a repository checkout. Every phase
# runs in a throwaway HOME with its own tool directories and proves that `artalized`, `ai`,
# `artalized-server` and `artalized-engine` are on PATH from ONE isolated environment and report
# the expected version.
#
#   install    `uv tool install artalized` (or `pipx install artalized`, run through `uvx` when
#              the host has no pipx) from a package index. `--state-dir` keeps the uv install for
#              a later `--phase upgrade`.
#   upgrade    after a newer version was added to the same index, `uv tool upgrade artalized`
#              moves all four commands to it. Runs against the `--state-dir` an earlier
#              `--phase install` left behind: an installed older version is a precondition that
#              only exists in time, so the two phases are two runs.
#   installer  the release's install.sh, fetched from `--installer-url`, run twice with no uv on
#              PATH: it installs uv, installs artalized from the index, registers no service (no
#              opt-in was given), and still leaves a working installation after the second run.
#   wheel-url  `uv tool install <source-base-url>artalized-<version>-py3-none-any.whl`: the
#              published GitHub Release asset, for the real-publish path, which has no index.
#
# `scripts/release-platform.py --dry-run` runs install (uv, then pipx), installer and upgrade
# against the loopback package index its LocalHttpSink serves, so the whole sequence is proven
# with zero external side effect. Third-party dependencies (websockets, pyyaml, ...) resolve from
# `--dependency-index-url` (default: PyPI); the index under test is searched first, so artalized
# itself only ever comes from it.
#
# Usage:
#   scripts/verify-published-install.py --phase install --index-url URL --version X.Y.Z
#       [--tool-manager uv|pipx] [--state-dir DIR]
#   scripts/verify-published-install.py --phase upgrade --index-url URL --version X.Y.Z --state-dir DIR
#   scripts/verify-published-install.py --phase installer --index-url URL --installer-url URL --version X.Y.Z
#   scripts/verify-published-install.py --phase wheel-url --source-base-url URL --version X.Y.Z

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

_DISTRIBUTION = "artalized"
DEFAULT_DEPENDENCY_INDEX_URL = "https://pypi.org/simple/"

# Mirrors `requires-python` in platform-dist/pyproject.toml (a test pins the two together). Only
# the pipx launcher needs it: pipx builds its environment with the interpreter it runs under.
MINIMUM_PYTHON = ">=3.12.7"

# command -> expected `--help` output marker
_HELP_MARKERS = {
    "artalized-server": "Artalized server",
    "artalized-engine": "Artalized pipeline execution engine",
    "artalized": "Artalized -- local admin tool",
    "ai": "usage: artalized run",
}
PLATFORM_COMMANDS = tuple(_HELP_MARKERS)

_PRE_RELEASE_RE = re.compile(r"\d(a|b|rc|\.dev)\d*")

# Environment variables that could point an installer at a different index or configuration
# than the one under test; dropped from every phase's environment.
_REDIRECTING_VARIABLES = (
    "UV_INDEX",
    "UV_INDEX_URL",
    "UV_DEFAULT_INDEX",
    "UV_EXTRA_INDEX_URL",
    "UV_FIND_LINKS",
    "UV_CONFIG_FILE",
    "PIP_INDEX_URL",
    "PIP_EXTRA_INDEX_URL",
    "PIP_CONFIG_FILE",
    "VIRTUAL_ENV",
    "PIPX_DEFAULT_PYTHON",
)


class VerificationError(Exception):
    pass


def reject_local_source(url: str | None, option: str) -> str:
    """Return `url` when it is an HTTP(S) origin; raise for a path, file:// URL or nothing."""
    if not url or not url.startswith(("http://", "https://")) or Path(url).exists():
        raise VerificationError(
            f"{option} must be an HTTP(S) origin, never a local filesystem path or file:// URL "
            "-- that is precisely the checkout-dependent case this script proves does not happen"
        )
    return url


def _pre_release_arguments(version: str, flag: list[str]) -> list[str]:
    return flag if _PRE_RELEASE_RE.search(version) else []


def uv_index_arguments(index_url: str, dependency_index_url: str) -> list[str]:
    """uv resolver flags: the index under test first, third-party dependencies second.

    A named `--index` is searched before `--default-index`, and uv stops at the first index that
    knows a package, so `artalized` can only resolve from the index under test.
    """
    return ["--index", f"{_DISTRIBUTION}={index_url}", "--default-index", dependency_index_url]


def uv_install_command(index_url: str, dependency_index_url: str, version: str, *, pinned: bool = False) -> list[str]:
    """`uv tool install artalized`, reading artalized's index page anew: the uv cache is the host's,
    where `uv publish --check-url` left the page from before the upload. `pinned` asks for exactly
    `version`, so an index that does not serve it fails instead of installing another version."""
    return [
        "uv",
        "tool",
        "install",
        f"{_DISTRIBUTION}=={version}" if pinned else _DISTRIBUTION,
        *uv_index_arguments(index_url, dependency_index_url),
        *_pre_release_arguments(version, ["--prerelease", "allow"]),
        "--refresh-package",
        _DISTRIBUTION,
    ]


def uv_upgrade_command(index_url: str, dependency_index_url: str, version: str) -> list[str]:
    return [
        "uv",
        "tool",
        "upgrade",
        _DISTRIBUTION,
        *uv_index_arguments(index_url, dependency_index_url),
        *_pre_release_arguments(version, ["--prerelease", "allow"]),
    ]


def pipx_launcher() -> list[str]:
    """The host's pipx, or pipx run through uv when the host has none (no extra prerequisite)."""
    return ["pipx"] if shutil.which("pipx") else ["uvx", "--python", MINIMUM_PYTHON, "pipx"]


def pipx_install_command(index_url: str, dependency_index_url: str, version: str) -> list[str]:
    pip_arguments = " ".join(
        ["--extra-index-url", dependency_index_url, *_pre_release_arguments(version, ["--pre"])]
    )
    return [*pipx_launcher(), "install", _DISTRIBUTION, "--index-url", index_url, "--pip-args", pip_arguments]


def _run(command: list[str], *, env: dict[str, str], cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run(command, env=env, cwd=str(cwd), capture_output=True, text=True, check=False)


def _run_checked(command: list[str], *, env: dict[str, str], cwd: Path) -> None:
    print(f"  $ {' '.join(command)}")
    result = _run(command, env=env, cwd=cwd)
    if result.returncode != 0:
        raise VerificationError(
            f"'{' '.join(command)}' failed (rc={result.returncode}):\n{result.stdout}\n{result.stderr}"
        )


def _host_uv_directory(argument: str) -> str:
    """A uv directory of the host (`uv cache dir`, `uv python dir`), shared so a throwaway HOME
    does not re-download every wheel and interpreter; empty when uv cannot say."""
    try:
        result = subprocess.run(["uv", argument, "dir"], capture_output=True, text=True, check=False)
    except OSError:
        return ""
    return result.stdout.strip() if result.returncode == 0 else ""


def isolated_env(workspace: Path, base_env: dict[str, str] | None = None) -> dict[str, str]:
    """An environment whose HOME, configuration, tool and pipx directories live in `workspace`."""
    env = {key: value for key, value in (base_env if base_env is not None else os.environ).items()}
    for variable in _REDIRECTING_VARIABLES:
        env.pop(variable, None)
    home = workspace / "home"
    bin_dir = workspace / "bin"
    env.update(
        HOME=str(home),
        XDG_CONFIG_HOME=str(home / ".config"),
        XDG_DATA_HOME=str(home / ".local" / "share"),
        UV_TOOL_DIR=str(workspace / "tools"),
        UV_TOOL_BIN_DIR=str(bin_dir),
        PIPX_HOME=str(workspace / "pipx-home"),
        PIPX_BIN_DIR=str(bin_dir),
        PIPX_MAN_DIR=str(workspace / "pipx-man"),
        PATH=f"{bin_dir}{os.pathsep}{env.get('PATH', '')}",
    )
    for variable, argument in (("UV_CACHE_DIR", "cache"), ("UV_PYTHON_INSTALL_DIR", "python")):
        env[variable] = env.get(variable) or _host_uv_directory(argument)
        if not env[variable]:
            env.pop(variable)
    return env


def _prepare_workspace(workspace: Path) -> Path:
    """Create the throwaway HOME and a working directory that is no repository checkout."""
    (workspace / "home").mkdir(parents=True, exist_ok=True)
    run_cwd = workspace / "fresh-cwd"
    run_cwd.mkdir(exist_ok=True)
    return run_cwd


def environments(tool_manager: str, workspace: Path) -> list[str]:
    """The isolated environments the tool manager created in `workspace`."""
    root = workspace / "pipx-home" / "venvs" if tool_manager == "pipx" else workspace / "tools"
    if not root.is_dir():
        return []
    return sorted(path.name for path in root.iterdir() if path.is_dir() and not path.name.startswith("."))


def assert_single_environment(tool_manager: str, workspace: Path) -> None:
    """All four commands must come from one isolated environment, not one per component."""
    found = environments(tool_manager, workspace)
    if found != [_DISTRIBUTION]:
        raise VerificationError(f"expected exactly one isolated environment ('{_DISTRIBUTION}'), found: {found}")


def reports_version(output: str, version: str) -> bool:
    """Whether `output` names exactly `version` (so 0.1.1 is not satisfied by 0.1.12)."""
    return re.search(rf"(?<![\w.]){re.escape(version)}(?![\w.+])", output) is not None


def _assert_reports_version(executable: Path, env: dict[str, str], run_cwd: Path, expected_version: str) -> str:
    """Run `<executable> --version` and confirm it names the version under test."""
    result = _run([str(executable), "--version"], env=env, cwd=run_cwd)
    if result.returncode != 0:
        raise VerificationError(f"'{executable.name} --version' exited {result.returncode}:\n{result.stderr}")
    combined_output = (result.stdout + result.stderr).strip()
    if not reports_version(combined_output, expected_version):
        raise VerificationError(
            f"'{executable.name} --version' reported {combined_output!r}, expected version {expected_version!r}"
        )
    return combined_output


def _assert_help(executable: Path, env: dict[str, str], run_cwd: Path, marker: str) -> None:
    result = _run([str(executable), "--help"], env=env, cwd=run_cwd)
    output = result.stdout + result.stderr
    if result.returncode != 0 or marker not in output:
        raise VerificationError(f"'{executable.name} --help' (rc={result.returncode}) lacks {marker!r}:\n{output}")


def assert_platform_commands(bin_dir: Path, env: dict[str, str], run_cwd: Path, version: str) -> None:
    """The four commands exist, run, and each reports `version`."""
    for command in PLATFORM_COMMANDS:
        executable = bin_dir / command
        if not executable.exists():
            raise VerificationError(f"expected command not installed: {executable}")
        reported = _assert_reports_version(executable, env, run_cwd, version)
        _assert_help(executable, env, run_cwd, _HELP_MARKERS[command])
        print(f"  ok: {command} --version -> {reported}")


def verify_index_install(
    index_url: str,
    version: str,
    *,
    tool_manager: str = "uv",
    dependency_index_url: str = DEFAULT_DEPENDENCY_INDEX_URL,
    state_dir: Path | None = None,
) -> None:
    """AC-002: install artalized from the index with no checkout; prove one environment, four commands."""
    reject_local_source(index_url, "--index-url")
    workspace = state_dir if state_dir is not None else Path(tempfile.mkdtemp(prefix="artalized-index-verify-"))
    try:
        run_cwd = _prepare_workspace(workspace)
        env = isolated_env(workspace)
        if tool_manager == "pipx":
            command = pipx_install_command(index_url, dependency_index_url, version)
        else:
            # `uv tool upgrade` honours a pin, so an install kept for the upgrade phase has none.
            command = uv_install_command(index_url, dependency_index_url, version, pinned=state_dir is None)
        print(f"[1/3] {tool_manager} install {_DISTRIBUTION} from {index_url}")
        _run_checked(command, env=env, cwd=run_cwd)
        print("[2/3] Confirming one isolated environment")
        assert_single_environment(tool_manager, workspace)
        print(f"[3/3] Running the four commands from {run_cwd} (no repository checkout here)")
        assert_platform_commands(workspace / "bin", env, run_cwd, version)
        print(f"PASS: {tool_manager} install {_DISTRIBUTION} gives {', '.join(PLATFORM_COMMANDS)} at {version}")
    finally:
        if state_dir is None:
            shutil.rmtree(workspace, ignore_errors=True)
        else:
            print(f"(kept the installation for the upgrade phase: {workspace})")


def _installed_version_output(bin_dir: Path, env: dict[str, str], run_cwd: Path) -> str:
    result = _run([str(bin_dir / _DISTRIBUTION), "--version"], env=env, cwd=run_cwd)
    reported = (result.stdout + result.stderr).strip()
    if result.returncode != 0 or not reported:
        raise VerificationError(f"'{_DISTRIBUTION} --version' failed before the upgrade (rc={result.returncode}):\n{reported}")
    return reported


def verify_index_upgrade(
    index_url: str,
    version: str,
    *,
    state_dir: Path,
    dependency_index_url: str = DEFAULT_DEPENDENCY_INDEX_URL,
) -> None:
    """AC-003: with an older artalized installed in `state_dir`, `uv tool upgrade artalized`
    moves all four commands to `version`, newly added to the same index."""
    reject_local_source(index_url, "--index-url")
    if not (state_dir / "tools" / _DISTRIBUTION).is_dir():
        raise VerificationError(f"no uv installation in {state_dir} -- run '--phase install --state-dir' first")
    run_cwd = _prepare_workspace(state_dir)
    env = isolated_env(state_dir)
    before = _installed_version_output(state_dir / "bin", env, run_cwd)
    if reports_version(before, version):
        raise VerificationError(f"the installation already reports {version} ({before!r}) -- nothing to upgrade")
    print(f"[1/2] uv tool upgrade {_DISTRIBUTION} ({before} -> {version}) from {index_url}")
    _run_checked(uv_upgrade_command(index_url, dependency_index_url, version), env=env, cwd=run_cwd)
    print(f"[2/2] Confirming all four commands moved to {version}")
    assert_single_environment("uv", state_dir)
    assert_platform_commands(state_dir / "bin", env, run_cwd, version)
    print(f"PASS: uv tool upgrade {_DISTRIBUTION} moved {', '.join(PLATFORM_COMMANDS)} to {version}")


def path_without_uv(path: str) -> str:
    """`path` minus every directory holding `uv`, so install.sh has to install it."""
    kept = [entry for entry in path.split(os.pathsep) if entry and not (Path(entry) / "uv").exists()]
    return os.pathsep.join(kept)


def registered_services(home: Path) -> list[Path]:
    """User service definitions `artalized server install` would have written under `home`."""
    candidates = [home / ".config" / "systemd" / "user" / "artalized-server.service"]
    launch_agents = home / "Library" / "LaunchAgents"
    if launch_agents.is_dir():
        candidates += sorted(launch_agents.glob("*artalized*"))
    return [path for path in candidates if path.exists()]


def installer_env(
    workspace: Path, index_url: str, dependency_index_url: str, base_env: dict[str, str] | None = None
) -> dict[str, str]:
    """The environment install.sh runs in: a fresh HOME, no uv on PATH, the index under test."""
    source_env = base_env if base_env is not None else dict(os.environ)
    env = isolated_env(workspace, source_env)
    home = Path(env["HOME"])
    local_bin = home / ".local" / "bin"
    for variable in ("UV_TOOL_DIR", "UV_TOOL_BIN_DIR", "PIPX_HOME", "PIPX_BIN_DIR", "PIPX_MAN_DIR"):
        env.pop(variable)
    env.update(
        PATH=path_without_uv(source_env.get("PATH", "")),
        UV_INSTALL_DIR=str(local_bin),
        UV_NO_MODIFY_PATH="1",
        UV_TOOL_DIR=str(home / ".local" / "share" / "uv" / "tools"),
        UV_TOOL_BIN_DIR=str(local_bin),
        UV_DEFAULT_INDEX=dependency_index_url,
        ARTALIZED_INDEX_URL=index_url,
    )
    return env


def _download(url: str, destination: Path) -> Path:
    with urllib.request.urlopen(url, timeout=60) as response:  # noqa: S310 -- scheme checked by the caller
        destination.write_bytes(response.read())
    return destination


def verify_installer(
    index_url: str,
    version: str,
    *,
    installer_url: str,
    dependency_index_url: str = DEFAULT_DEPENDENCY_INDEX_URL,
) -> None:
    """AC-004: install.sh, run twice with no uv on PATH, installs uv and artalized, registers no
    service, and leaves a working installation."""
    reject_local_source(index_url, "--index-url")
    reject_local_source(installer_url, "--installer-url")
    workspace = Path(tempfile.mkdtemp(prefix="artalized-installer-verify-"))
    try:
        run_cwd = _prepare_workspace(workspace)
        env = installer_env(workspace, index_url, dependency_index_url)
        home = Path(env["HOME"])
        installer = _download(installer_url, workspace / "install.sh")
        for run_number in (1, 2):
            print(f"[{run_number}/3] Running install.sh from {installer_url} (run {run_number} of 2)")
            if run_number == 1 and shutil.which("uv", path=env["PATH"]):
                raise VerificationError("uv is still on PATH -- the first run would not prove install.sh installs it")
            _run_checked(["sh", str(installer)], env=env, cwd=run_cwd)
        print("[3/3] Confirming uv, the four commands and that no service was registered")
        local_bin = home / ".local" / "bin"
        if not (local_bin / "uv").exists():
            raise VerificationError(f"install.sh did not install uv into {local_bin}")
        assert_platform_commands(local_bin, {**env, "PATH": f"{local_bin}{os.pathsep}{env['PATH']}"}, run_cwd, version)
        services = registered_services(home)
        if services:
            raise VerificationError(f"install.sh registered a service without --register-service: {services}")
        print("PASS: install.sh installed uv and artalized, registered no service, and survived a second run")
    finally:
        shutil.rmtree(workspace, ignore_errors=True)


def wheel_url(source_base_url: str, version: str) -> str:
    return f"{source_base_url.rstrip('/')}/{_DISTRIBUTION}-{version}-py3-none-any.whl"


def verify_wheel_url(source_base_url: str, version: str) -> None:
    """Install the published artalized wheel by its release-asset URL and prove the result."""
    reject_local_source(source_base_url, "--source-base-url")
    workspace = Path(tempfile.mkdtemp(prefix="artalized-wheel-url-verify-"))
    try:
        run_cwd = _prepare_workspace(workspace)
        env = isolated_env(workspace)
        print(f"[1/2] uv tool install {wheel_url(source_base_url, version)}")
        _run_checked(["uv", "tool", "install", wheel_url(source_base_url, version)], env=env, cwd=run_cwd)
        print("[2/2] Confirming one isolated environment and the four commands")
        assert_single_environment("uv", workspace)
        assert_platform_commands(workspace / "bin", env, run_cwd, version)
        print(f"PASS: the published {_DISTRIBUTION} wheel installs as one uv tool at {version}")
    finally:
        shutil.rmtree(workspace, ignore_errors=True)


def run_phase(args: argparse.Namespace) -> None:
    state_dir = Path(args.state_dir) if args.state_dir else None
    if args.phase == "wheel-url":
        verify_wheel_url(reject_local_source(args.source_base_url, "--source-base-url"), args.version)
        return
    index_url = reject_local_source(args.index_url, "--index-url")
    if args.phase == "install":
        verify_index_install(
            index_url,
            args.version,
            tool_manager=args.tool_manager,
            dependency_index_url=args.dependency_index_url,
            state_dir=state_dir,
        )
    elif args.phase == "upgrade":
        if state_dir is None:
            raise VerificationError("--phase upgrade requires the --state-dir of an earlier '--phase install'")
        verify_index_upgrade(index_url, args.version, state_dir=state_dir, dependency_index_url=args.dependency_index_url)
    else:
        verify_installer(
            index_url,
            args.version,
            installer_url=reject_local_source(args.installer_url, "--installer-url"),
            dependency_index_url=args.dependency_index_url,
        )


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Verify the one-command artalized install from a published source")
    parser.add_argument("--phase", required=True, choices=("install", "upgrade", "installer", "wheel-url"))
    parser.add_argument("--version", required=True, help="Version the installed commands must report, e.g. 0.1.0")
    parser.add_argument("--index-url", default=None, help="HTTP(S) simple index serving artalized")
    parser.add_argument(
        "--dependency-index-url",
        default=DEFAULT_DEPENDENCY_INDEX_URL,
        help=f"Index for third-party dependencies (default: {DEFAULT_DEPENDENCY_INDEX_URL})",
    )
    parser.add_argument("--tool-manager", choices=("uv", "pipx"), default="uv", help="Installer under test (install phase)")
    parser.add_argument("--state-dir", default=None, help="Keep (install) or reuse (upgrade) the uv installation here")
    parser.add_argument("--installer-url", default=None, help="HTTP(S) URL of the release's install.sh (installer phase)")
    parser.add_argument("--source-base-url", default=None, help="HTTP(S) release-asset base URL (wheel-url phase)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    exit_code = 0
    try:
        run_phase(args)
    except (VerificationError, OSError) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
