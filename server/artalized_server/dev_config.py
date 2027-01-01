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

import errno
import hashlib
import json
import os
import socket
import tempfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import NotRequired, TypedDict

from artalized_pipeline.server_discovery import (
    DEV_RECORD,
    REGISTERED_SERVICE_RECORD,
    find_workspace_root,
    is_git_workspace_root,
)
from artalized_pipeline.update_setting import UPDATE_CHECK_KEY, update_check_is_on

_FALLBACK_PORT = 8765
_FALLBACK_STATE_DB = Path.home() / ".artalized" / "state.db"
_FALLBACK_WORKSPACE = Path("/tmp/artalized-demo")
_MIN_PORT = 1
_MAX_PORT = 65535

# REQ-PLATFORM-049: per-user configuration for the registered OS service. Distinct
# from .artalized/dev.json (per-workspace) -- this is the file an operator edits to
# configure the always-on service, which starts outside any workspace
# (WorkingDirectory=%h has no .git to anchor a bounded walk on) and therefore always
# lands in the anchorless branches below.
_REGISTERED_SERVICE_CONFIG_PATH = Path.home() / REGISTERED_SERVICE_RECORD
_OPERATOR_SERVICE_KEYS = frozenset({"port", "state_db_path", UPDATE_CHECK_KEY})
# Keys the server itself records into this file at startup (record_server_runtime),
# so the loader must tolerate them or the next start refuses its own file.
_SERVER_RECORDED_KEYS = frozenset(
    {
        "server_version",
        "server_pid",
        "server_started_at",
        "server_install_path",
        # REQ-PLATFORM-072: the endpoint and workspace a workspace-pinned service
        # publishes so clients outside that workspace can find it.
        "pinned_workspace",
        "endpoint_port",
        # REQ-BUG-015: the publishing process's pid, so a shutdown withdraws only
        # the pin it owns.
        "endpoint_pid",
    }
)
_PINNED_PUBLICATION_KEYS = ("pinned_workspace", "endpoint_port", "endpoint_pid")
_REGISTERED_SERVICE_VALID_KEYS = _OPERATOR_SERVICE_KEYS | _SERVER_RECORDED_KEYS

# The launcher script owns the log file (it is what creates, truncates, and tees
# into it) and hands the path down through this variable. The server only records
# it, so a server started by hand -- without the launcher -- simply has no log
# path and writes no `log_path` field.
SERVER_LOG_ENV_VAR = "ARTALIZED_SERVER_LOG"

# The pipeline engine's own sandbox-mode toggle, and the mode values it accepts.
# Defined here rather than imported: the server and pipeline engine are
# independent Python projects that integrate only through the CLI/subprocess
# contract (see `pipeline_fn.py`'s module docstring), not by importing each
# other's code -- the same reason `pack_resolution.py` in this package
# duplicates its own copies of
# `AUTHORED_PACK_SOURCE_ENV_VAR`/`PACK_SOURCE_ENV_VAR` rather than importing the
# pipeline package's. `artalized-pipeline` is a *dev-only* dependency of this
# package (see `server/pyproject.toml`), so a runtime import here -- on a code
# path every server start executes -- would fail outright on a published,
# checkout-free install.
#
# Sync is therefore enforced mechanically rather than by convention:
# `server/tests/test_sandbox_mode_contract.py` asserts the env-var name and the
# legal mode values against
# `pipeline/artalized_pipeline/engine_config.py`, so a one-sided edit fails CI
# instead of surfacing as a run-time divergence.
SANDBOX_MODE_ENV_VAR = "ARTALIZED_SANDBOX"
SANDBOX_MODE_ENFORCED = "enforced"
SANDBOX_MODE_DISABLED = "disabled"
SANDBOX_MODES = (SANDBOX_MODE_ENFORCED, SANDBOX_MODE_DISABLED)


class DevConfigError(ValueError):
    """Raised when dev.json is unreadable, invalid, or its port is in use.

    Carries a human-readable message. The CLI entry point (``__main__``) is
    responsible for translating this into a process exit; the resolver itself
    never decides to terminate the process.
    """


class DevConfigDict(TypedDict):
    """Schema of ``.artalized/dev.json``.

    Required: port, state_db_path, workspace_path. Optional: log_path, which is
    present only when the server was launched through ``scripts/start-server.sh``,
    and sandbox_mode, the persisted, discoverable counterpart of the ambient
    ``ARTALIZED_SANDBOX`` env var (see :func:`resolve_dev_config` for the
    precedence rule between the two).

    The ``server_*`` fields are runtime identity, rewritten on every server start by
    :func:`record_server_runtime` so ``artalized doctor`` can tell whether the running
    process predates the code now installed: the version, pid and ISO-8601 UTC start
    time of the process, and the directory its ``artalized_server`` package was loaded
    from (where the on-disk version is re-read).
    """

    port: int
    state_db_path: str
    workspace_path: str
    log_path: NotRequired[str]
    sandbox_mode: NotRequired[str]
    server_version: NotRequired[str]
    server_pid: NotRequired[int]
    server_started_at: NotRequired[str]
    server_install_path: NotRequired[str]


@dataclass
class DevConfig:
    """Resolved server session configuration."""

    port: int
    state_db_path: Path
    workspace_path: Path
    config_path: Path | None
    pre_bound_socket: socket.socket | None
    log_path: Path | None = None
    sandbox_mode: str | None = None
    # REQ-PLATFORM-072: set when the server was pointed at a git workspace root with
    # --config-dir (a workspace-pinned service); the port and state database then
    # come only from that workspace's dev.json.
    pinned_workspace: Path | None = None
    port_source: str = "built-in default"
    state_db_source: str = "built-in default"


def describe_value_sources(dev_config: DevConfig) -> list[str]:
    """Return the startup lines naming which file or flag supplied each resolved value."""
    return [
        f"Config: port {dev_config.port} (from {dev_config.port_source})",
        f"Config: state database {dev_config.state_db_path} (from {dev_config.state_db_source})",
    ]


def find_artalized_dir(start: Path, workspace_root: Path | None = None) -> Path | None:
    """Walk up from start returning the first directory that contains .artalized/.

    When *workspace_root* is provided the walk is bounded — it stops at the workspace
    root and never crosses into ancestor directories outside the workspace.
    """
    current = start.resolve()
    bound = workspace_root.resolve() if workspace_root is not None else None
    while True:
        if (current / ".artalized").is_dir():
            return current
        if bound is not None and current == bound:
            return None
        parent = current.parent
        if parent == current:
            return None
        current = parent


def _workspace_key(project_path: Path) -> str:
    """Collision-resistant key: basename + first 8 hex chars of SHA-256 of absolute path."""
    abs_path = str(project_path.resolve())
    digest = hashlib.sha256(abs_path.encode()).hexdigest()[:8]
    return f"{project_path.name}-{digest}"


def _xdg_workspace_path(project_path: Path) -> Path:
    """Return the XDG-anchored workspace path for a project."""
    xdg_data_home = Path(os.environ.get("XDG_DATA_HOME", Path.home() / ".local" / "share"))
    return xdg_data_home / "artalized" / "workspaces" / _workspace_key(project_path)


def _bind_free_port(host: str) -> tuple[socket.socket, int]:
    """Bind to port 0 and return (socket, OS-assigned port)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, 0))
    port = sock.getsockname()[1]
    return sock, port


def _bind_known_port(host: str, port: int) -> socket.socket:
    """Bind to a specific port; raises OSError(EADDRINUSE) if already in use."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    return sock


def _find_port_holder(port: int) -> str | None:
    """Best-effort Linux-only lookup of the process name holding a TCP port."""
    try:
        tcp_path = Path("/proc/net/tcp")
        if not tcp_path.exists():
            return None
        hex_port = f"{port:04X}"
        target_inode: str | None = None
        for line in tcp_path.read_text().splitlines()[1:]:
            parts = line.split()
            if len(parts) < 10:
                continue
            local_addr = parts[1]
            if ":" in local_addr and local_addr.split(":")[1].upper() == hex_port:
                target_inode = parts[9]
                break
        if target_inode is None:
            return None
        for pid_dir in Path("/proc").iterdir():
            if not pid_dir.name.isdigit():
                continue
            try:
                for fd in (pid_dir / "fd").iterdir():
                    link = os.readlink(str(fd))
                    if f"socket:[{target_inode}]" in link:
                        return (pid_dir / "comm").read_text().strip()
            except (OSError, PermissionError):
                continue
        return None
    except Exception:
        return None


def _process_is_alive(pid: int) -> bool:
    """Return True when a process with *pid* exists (signal 0 probes without delivering)."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        # PermissionError and friends: the process exists but belongs to someone else.
        return True
    return True


def _describe_recorded_server(data: DevConfigDict | dict) -> str | None:
    """Describe the server a dev.json records, or None when it records no live one."""
    pid = data.get("server_pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid == os.getpid():
        return None
    if not _process_is_alive(pid):
        return None
    version = data.get("server_version")
    started = data.get("server_started_at")
    details = [f"pid {pid}"]
    if version:
        details.append(f"version {version}")
    if started:
        details.append(f"started {started}")
    return ", ".join(details)


def _port_clash_message(
    port: int, config_path: Path, data: DevConfigDict | dict, workspace: Path
) -> str:
    """Compose the refusal for a configured port another server already holds.

    REQ-PLATFORM-072: when the workspace's dev.json records a live server, the message
    names both that server and this one, so an operator can tell which to stop.
    """
    existing = _describe_recorded_server(data)
    if existing is not None:
        return (
            f"Port {port} (from {config_path}) is already in use by the server already "
            f"running in workspace {workspace} ({existing}); refusing to start this server "
            f"(pid {os.getpid()}) in the same workspace. Stop one of them."
        )
    msg = f"Port {port} (from {config_path}) is already in use"
    holder = _find_port_holder(port)
    if holder:
        msg += f" by '{holder}'"
    return msg


def publish_pinned_endpoint(
    workspace: Path,
    port: int,
    pid: int,
    registered_service_config_path: Path | None = None,
) -> None:
    """Record a pinned service's endpoint, workspace and pid in the registered-service record.

    The record is the existing discovery file clients read outside any workspace; the
    pinned service itself never reads its port or database back from it. The pid lets
    :func:`withdraw_pinned_endpoint` tell its own publication from a newer one.
    """
    path = _resolve_registered_path(registered_service_config_path)
    data = _load_record_tolerantly(path)
    if not update_check_is_on([path]):
        # An unreadable record counts as off, and this write replaces it.
        data[UPDATE_CHECK_KEY] = False
    data["pinned_workspace"] = str(workspace)
    data["endpoint_port"] = port
    data["endpoint_pid"] = pid
    _write_record_atomically(path, data)


def withdraw_pinned_endpoint(
    port: int, pid: int, registered_service_config_path: Path | None = None
) -> bool:
    """Drop the pin only when the record still names this process's pid and port.

    Compare-and-clear: a pin published since by another pinned server, and a legacy
    pin without ``endpoint_pid``, are left untouched. Returns whether the pin was removed.
    """
    path = _resolve_registered_path(registered_service_config_path)
    if not path.exists():
        return False
    data = _load_record_tolerantly(path)
    if not (
        _is_exact_int(data.get("endpoint_pid"), pid)
        and _is_exact_int(data.get("endpoint_port"), port)
    ):
        return False
    for key in _PINNED_PUBLICATION_KEYS:
        data.pop(key, None)
    _write_record_atomically(path, data)
    return True


def _is_exact_int(value: object, expected: int) -> bool:
    return type(value) is int and value == expected


def clear_pinned_endpoint(registered_service_config_path: Path | None = None) -> None:
    """Drop any pinned-service publication from the record (an unpinned service started)."""
    path = _resolve_registered_path(registered_service_config_path)
    if not path.exists():
        return
    data = _load_record_tolerantly(path)
    if not any(key in data for key in _PINNED_PUBLICATION_KEYS):
        return
    for key in _PINNED_PUBLICATION_KEYS:
        data.pop(key, None)
    _write_record_atomically(path, data)


def _resolve_registered_path(path: Path | None) -> Path:
    return path if path is not None else _REGISTERED_SERVICE_CONFIG_PATH


def _load_record_tolerantly(path: Path) -> dict[str, object]:
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write_record_atomically(path: Path, data: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(handle, "w") as temp_file:
            temp_file.write(json.dumps(data, indent=2) + "\n")
        os.replace(temp_name, path)
    except BaseException:
        Path(temp_name).unlink(missing_ok=True)
        raise


def _validated_sandbox_mode(mode: object | None, source: str) -> str | None:
    """Return *mode* unchanged once it is a value the engine would accept.

    A mode the engine does not recognise is rejected here, at startup, rather
    than being re-exported into the environment of every engine subprocess this
    server spawns -- where it makes each of them fail mid-run
    (``engine_config.py::load_sandbox_settings`` raises on an unrecognised
    value by design, so a typo never silently degrades confinement). *source*
    names where the value came from, so the message points at the file key or
    the env var an operator has to fix.
    """
    if mode is None:
        return None
    if not isinstance(mode, str) or mode not in SANDBOX_MODES:
        raise DevConfigError(f"{source} must be one of {', '.join(SANDBOX_MODES)}; got {mode!r}")
    return mode


def _announced_sandbox_mode(mode: str | None) -> str | None:
    """Return *mode* unchanged, announcing it whenever it is not ``enforced``.

    Extension confinement being off is a persistent property of a dev.json that
    nobody re-reads, so every start says so out loud. Returning the value makes
    the announcement unavoidable: each of ``resolve_dev_config``'s return paths
    passes its effective mode through here, so no path can publish a
    non-enforced mode silently.
    """
    if mode is not None and mode != SANDBOX_MODE_ENFORCED:
        print(
            f"Warning: engine sandbox mode is '{mode}', not "
            f"'{SANDBOX_MODE_ENFORCED}' — extension confinement (filesystem "
            "and network) is NOT applied to the pipeline "
            "subprocesses this server spawns."
        )
    return mode


def _sandbox_mode_from_project(mode: str | None, config_path: Path) -> str | None:
    """Return the mode that dev.json may decide: it can never switch the sandbox off.

    The file lies in the project, so a cloned repository can bring it along and a step of
    a pipeline can write it.
    """
    if mode is None or mode == SANDBOX_MODE_ENFORCED:
        return mode
    print(
        f"Warning: {config_path} asks for sandbox mode '{mode}'. A file in a project cannot "
        f"switch the sandbox off, so it stays on. To switch it off for one start, set "
        f"{SANDBOX_MODE_ENV_VAR}={SANDBOX_MODE_DISABLED}."
    )
    return SANDBOX_MODE_ENFORCED


def _ambient_sandbox_mode() -> str | None:
    """Return the explicitly-set ambient ``ARTALIZED_SANDBOX`` value, or ``None``.

    An empty value is treated as unset, matching how the pipeline engine itself
    reads this variable (see ``engine_config.py::load_sandbox_settings``) --
    it most often comes from an unset shell expansion, so it must not be read
    as a deliberate override.
    """
    raw = os.environ.get(SANDBOX_MODE_ENV_VAR, "").strip()
    return _validated_sandbox_mode(raw or None, f"${SANDBOX_MODE_ENV_VAR}")


def read_dev_config(config_path: Path) -> DevConfigDict:
    """Parse dev.json, raising DevConfigError on missing file or invalid content."""
    try:
        text = config_path.read_text()
    except OSError as exc:
        raise DevConfigError(f"Cannot read {config_path}: {exc}") from exc
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise DevConfigError(f"{config_path} is not valid JSON: {exc}") from exc
    for field in ("port", "state_db_path", "workspace_path"):
        if field not in data:
            raise DevConfigError(f"{config_path} is missing required field '{field}'")
    _validated_sandbox_mode(data.get("sandbox_mode"), f"{config_path} key 'sandbox_mode'")
    return data


def write_dev_config(
    config_path: Path,
    port: int,
    state_db_path: Path,
    workspace_path: Path,
    log_path: Path | None = None,
    sandbox_mode: str | None = None,
) -> None:
    """Write dev.json with the three required fields, plus log_path/sandbox_mode when known."""
    data: dict[str, object] = {
        "port": port,
        "state_db_path": str(state_db_path),
        "workspace_path": str(workspace_path),
    }
    if log_path is not None:
        data["log_path"] = str(log_path)
    if sandbox_mode is not None:
        data["sandbox_mode"] = sandbox_mode
    config_path.write_text(json.dumps(data, indent=2) + "\n")


def record_server_runtime(
    config_path: Path,
    *,
    version: str,
    pid: int,
    started_at: datetime,
    install_path: Path,
) -> None:
    """Record the running server's identity into dev.json, preserving every other key.

    The file is read back as persisted (not through the resolver), so transient
    ``--port``/``--db`` overrides are never written. The write is atomic so a concurrent
    reader never sees a half-written file.
    """
    data = json.loads(config_path.read_text())
    data["server_version"] = version
    data["server_pid"] = pid
    data["server_started_at"] = started_at.isoformat()
    data["server_install_path"] = str(install_path)
    handle, temp_name = tempfile.mkstemp(dir=config_path.parent, prefix=".dev.json.")
    try:
        with os.fdopen(handle, "w") as temp_file:
            temp_file.write(json.dumps(data, indent=2) + "\n")
        os.replace(temp_name, config_path)
    except BaseException:
        Path(temp_name).unlink(missing_ok=True)
        raise


def _read_registered_service_config(config_path: Path) -> dict[str, object]:
    """Parse registered-service.json, raising DevConfigError on any problem.

    AC-005: reuses the exact ``read_dev_config`` diagnostic idiom (naming the file and
    the offending setting) rather than inventing a new error format, and additionally
    rejects unknown keys and wrong-typed values so an operator typo is caught at
    startup instead of silently ignored.
    """
    try:
        text = config_path.read_text()
    except OSError as exc:
        raise DevConfigError(f"Cannot read {config_path}: {exc}") from exc
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise DevConfigError(f"{config_path} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise DevConfigError(f"{config_path} must contain a JSON object")
    unknown = set(data) - _REGISTERED_SERVICE_VALID_KEYS
    if unknown:
        raise DevConfigError(
            f"{config_path} has unknown key(s): {', '.join(sorted(unknown))}. "
            f"Valid keys: {', '.join(sorted(_OPERATOR_SERVICE_KEYS))}"
        )
    port = data.get("port")
    if port is not None and (isinstance(port, bool) or not isinstance(port, int)):
        raise DevConfigError(f"{config_path}: 'port' must be an integer")
    if port is not None and not _MIN_PORT <= port <= _MAX_PORT:
        raise DevConfigError(f"{config_path}: 'port' must be between {_MIN_PORT} and {_MAX_PORT}")
    state_db_path = data.get("state_db_path")
    if state_db_path is not None and not isinstance(state_db_path, str):
        raise DevConfigError(f"{config_path}: 'state_db_path' must be a string")
    if not isinstance(data.get(UPDATE_CHECK_KEY, True), bool):
        raise DevConfigError(f"{config_path}: '{UPDATE_CHECK_KEY}' must be a boolean")
    return data


def _resolve_registered_service_config(
    cli_port: int | None,
    cli_db: Path | None,
    config_path: Path,
    log_path: Path | None,
) -> DevConfig:
    """Resolve config for the registered OS service (REQ-PLATFORM-049).

    Reached whenever no per-workspace ``.artalized/`` was found -- which, for a
    service launched with ``WorkingDirectory=%h`` and no flags, is every start. AC-001:
    reads the fixed per-user ``registered-service.json`` on every start, regardless of
    the working directory, so the operator never has to edit the OS service definition
    to change the port or state-database location. AC-002: the resolved port is a
    stable, documented default (``_FALLBACK_PORT``) when unconfigured, and stays fixed
    across restarts because it is read from (or, on first start, persisted to) this
    same file. AC-003: first start creates the file with the resolved defaults, so a
    client outside any project workspace has a per-user record to discover without
    setting an environment variable by hand -- an operator-authored file is never
    overwritten. CLI ``--port``/``--db`` overrides apply to this run only and are never
    written back, mirroring dev.json's transient-override semantics.
    """
    file_port: int | None = None
    file_db: Path | None = None
    if config_path.exists():
        data = _read_registered_service_config(config_path)
        raw_port = data.get("port")
        file_port = int(raw_port) if raw_port is not None else None  # type: ignore[arg-type]
        raw_db = data.get("state_db_path")
        file_db = Path(raw_db) if raw_db is not None else None  # type: ignore[arg-type]
    else:
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(
            json.dumps(
                {"port": _FALLBACK_PORT, "state_db_path": str(_FALLBACK_STATE_DB)},
                indent=2,
            )
            + "\n"
        )
        print(f"Created {config_path} (port={_FALLBACK_PORT})")

    baseline_port = file_port if file_port is not None else _FALLBACK_PORT
    baseline_db = file_db if file_db is not None else _FALLBACK_STATE_DB

    return DevConfig(
        port=cli_port if cli_port is not None else baseline_port,
        state_db_path=cli_db if cli_db is not None else baseline_db,
        workspace_path=_FALLBACK_WORKSPACE,
        config_path=config_path,
        pre_bound_socket=None,
        log_path=log_path,
        sandbox_mode=_announced_sandbox_mode(_ambient_sandbox_mode()),
        port_source=_value_source("--port flag" if cli_port is not None else None, config_path),
        state_db_source=_value_source("--db flag" if cli_db is not None else None, config_path),
    )


def _value_source(flag_source: str | None, config_path: Path) -> str:
    """Name where a resolved value came from: its CLI flag when given, else the file."""
    return flag_source if flag_source is not None else str(config_path)


def resolve_log_path(env: dict[str, str] | None = None) -> Path | None:
    """Return the launcher-provided server log path, or None when unset/blank."""
    source = os.environ if env is None else env
    raw = source.get(SERVER_LOG_ENV_VAR, "").strip()
    if not raw:
        return None
    return Path(raw)


def resolve_dev_config(
    cwd: Path,
    host: str,
    cli_port: int | None,
    cli_db: Path | None,
    config_dir: Path | None = None,
    log_path: Path | None = None,
    registered_service_config_path: Path | None = None,
) -> DevConfig:
    """Resolve the effective server session config, pre-binding a socket when applicable.

    Resolution order:
    1. If config_dir is provided (operator override): unbounded walk from config_dir.
    2. Otherwise: detect the git workspace root from cwd via find_workspace_root.
       a. Truly anchorless (no .git found): resolve via the registered-service config
          (REQ-PLATFORM-049 — see _resolve_registered_service_config).
       b. In-workspace: bounded walk up to workspace root for .artalized/.
          - Found: proceed to first-start or subsequent-start logic.
          - Not found: auto-create <workspace>/.artalized/ and proceed (AC-002).
       Warn when ~/.artalized/dev.json exists — it is ignored by the bounded walk (OQ-003).
    3. dev.json absent (first start): bind port 0, derive paths, write dev.json. A --port
       is bound instead for this run (EADDRINUSE -> DevConfigError, before dev.json is
       written); dev.json still records the derived defaults.
    4. dev.json present (subsequent start): read file, apply CLI overrides,
       bind the effective port (EADDRINUSE → DevConfigError with diagnostic).

    CLI flags (--port, --db) override the corresponding dev.json values for the current run
    only and are never written back (OQ-005).

    *log_path* is the launcher-provided server log file. Unlike the CLI overrides it IS
    written back, on first and subsequent starts alike, because it is a runtime value the
    server publishes rather than a per-run override -- an existing dev.json written before
    the field existed would otherwise never gain it.

    *registered_service_config_path* pins the per-user registered-service config
    location (default ``~/.artalized/registered-service.json``); overridable for tests
    so they never touch the caller's real home directory.
    *sandbox_mode* (``DevConfig.sandbox_mode``) is the persisted counterpart of the
    ambient ``ARTALIZED_SANDBOX`` env var (arch-005): a discoverable default for whether
    the engine subprocesses this server spawns run confined, visible in dev.json rather
    than only in whatever shell happened to start the server. Precedence is the ambient
    env var when it is explicitly set for *this* process -- it is the deliberate,
    ephemeral override for a single run and always wins -- falling back to the persisted
    dev.json value otherwise, which can keep the sandbox on but never switch it off. An explicitly-set ambient value is written back (refreshing
    the discoverable default) the same way *log_path* is; it is never inferred or
    defaulted when neither source has an opinion. Whichever source supplies it, the
    value is validated against the modes the engine accepts (``DevConfigError`` on
    anything else, so a typo fails this start rather than every engine subprocess
    mid-run) and any effective mode other than ``enforced`` is announced on every
    start.
    """
    resolved_registered_service_path = (
        registered_service_config_path
        if registered_service_config_path is not None
        else _REGISTERED_SERVICE_CONFIG_PATH
    )

    pinned_workspace: Path | None = None
    if config_dir is not None and is_git_workspace_root(config_dir):
        # REQ-PLATFORM-072: --config-dir names a git workspace root, so this server is
        # pinned to it. The search is bounded at that root (never an ancestor's
        # .artalized/) and registered-service.json is never consulted.
        pinned_workspace = config_dir.resolve()
        (pinned_workspace / ".artalized").mkdir(parents=True, exist_ok=True)
        project_root = pinned_workspace
    elif config_dir is not None:
        # Explicit operator override: unbounded search from the pinned directory.
        project_root = find_artalized_dir(config_dir)
        if project_root is None:
            return _resolve_registered_service_config(
                cli_port, cli_db, resolved_registered_service_path, log_path
            )
    else:
        workspace_root = find_workspace_root(cwd.resolve())

        if workspace_root is None:
            # REQ-PLATFORM-049: CWD is not inside a git workspace -- the case a
            # registered OS service always lands in (WorkingDirectory=%h).
            return _resolve_registered_service_config(
                cli_port, cli_db, resolved_registered_service_path, log_path
            )

        # OQ-003: warn when a home-level dev.json exists that would previously have
        # captured the anchor.  The bounded walk makes it invisible; the warning helps
        # developers clean up stale state during the transition.
        home_dev_json = Path.home() / DEV_RECORD
        if home_dev_json.exists():
            print(
                f"Warning: {home_dev_json} exists but is ignored — "
                "workspace-bounded anchor discovery is active. "
                "You can safely remove it."
            )

        project_root = find_artalized_dir(cwd, workspace_root)

        if project_root is None:
            # AC-002: in-workspace launch but no .artalized/ found — auto-create at
            # workspace root so every workspace owns its own dev session config.
            artalized_dir = workspace_root / ".artalized"
            artalized_dir.mkdir(parents=True, exist_ok=True)
            project_root = workspace_root

    config_path = project_root / DEV_RECORD

    if config_path.exists():
        # Subsequent start: read persisted values, apply CLI overrides transiently.
        data = read_dev_config(config_path)
        file_port = int(data["port"])
        file_db = Path(data["state_db_path"])
        file_ws = Path(data["workspace_path"])
        stored_log = data.get("log_path")
        stored_sandbox_mode = data.get("sandbox_mode")

        effective_port = cli_port if cli_port is not None else file_port
        effective_db = cli_db if cli_db is not None else file_db

        # Sandbox-mode precedence (arch-005): an explicitly-set ambient env var
        # always wins over the persisted value -- it is the deliberate, ephemeral
        # override for a single run. Absent that, the persisted value counts, except
        # one that would switch the sandbox off.
        ambient_sandbox_mode = _ambient_sandbox_mode()
        effective_sandbox_mode = (
            ambient_sandbox_mode
            if ambient_sandbox_mode is not None
            else _sandbox_mode_from_project(stored_sandbox_mode, config_path)
        )

        try:
            sock = _bind_known_port(host, effective_port)
        except OSError as exc:
            if exc.errno == errno.EADDRINUSE:
                raise DevConfigError(
                    _port_clash_message(effective_port, config_path, data, project_root)
                ) from exc
            raise

        # Refresh the persisted log path and/or sandbox mode when this start
        # introduces or changes either. The port and DB are deliberately left at
        # their persisted values -- the CLI overrides for those are transient,
        # whereas the log path and an explicit sandbox-mode override are
        # published/discoverable state.
        log_path_changed = log_path is not None and str(log_path) != stored_log
        sandbox_mode_changed = (
            ambient_sandbox_mode is not None and ambient_sandbox_mode != stored_sandbox_mode
        )
        if log_path_changed or sandbox_mode_changed:
            write_dev_config(
                config_path,
                file_port,
                file_db,
                file_ws,
                log_path=log_path
                if log_path is not None
                else (Path(stored_log) if stored_log else None),
                sandbox_mode=effective_sandbox_mode,
            )

        return DevConfig(
            port=sock.getsockname()[1],
            state_db_path=effective_db,
            workspace_path=file_ws,
            config_path=config_path,
            pre_bound_socket=sock,
            log_path=log_path
            if log_path is not None
            else (Path(stored_log) if stored_log else None),
            sandbox_mode=_announced_sandbox_mode(effective_sandbox_mode),
            pinned_workspace=pinned_workspace,
            port_source=_value_source("--port flag" if cli_port is not None else None, config_path),
            state_db_source=_value_source("--db flag" if cli_db is not None else None, config_path),
        )

    # First start: bind port 0 for race-free free-port selection, derive paths, write config.
    # dev.json records those derived defaults; --port and --db stay per-run overrides, as on
    # every later start. A --port is bound before dev.json is written, so a clash leaves
    # the workspace untouched and the next start is still a first start.
    default_sock, default_port = _bind_free_port(host)
    state_db_path = project_root / ".artalized" / "state.db"
    workspace_path = _xdg_workspace_path(project_root)
    ambient_sandbox_mode = _ambient_sandbox_mode()

    if cli_port is None:
        sock = default_sock
    else:
        try:
            sock = _bind_known_port(host, cli_port)
        except OSError as exc:
            default_sock.close()
            if exc.errno == errno.EADDRINUSE:
                raise DevConfigError(
                    _port_clash_message(cli_port, config_path, {}, project_root)
                ) from exc
            raise
        default_sock.close()
    effective_db = cli_db if cli_db is not None else state_db_path

    write_dev_config(
        config_path,
        default_port,
        state_db_path,
        workspace_path,
        log_path=log_path,
        sandbox_mode=ambient_sandbox_mode,
    )
    print(f"Created {config_path} (port={default_port})")

    return DevConfig(
        port=sock.getsockname()[1],
        state_db_path=effective_db,
        workspace_path=workspace_path,
        config_path=config_path,
        pre_bound_socket=sock,
        log_path=log_path,
        sandbox_mode=_announced_sandbox_mode(ambient_sandbox_mode),
        pinned_workspace=pinned_workspace,
        port_source="--port flag"
        if cli_port is not None
        else f"{config_path} (created on this first start)",
        state_db_source="--db flag"
        if cli_db is not None
        else f"{config_path} (created on this first start)",
    )
