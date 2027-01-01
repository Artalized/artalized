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

"""Installs another server version, restarts the service and puts the old version back on a failure.

The upgrade replaces the environment this file is installed in. So it is copied to
`~/.artalized/upgrade/` and run from there with the base Python interpreter and `-I`: it imports the
standard library only, and repeats what it shares with `artalized_pipeline.upgrade_state` (the file
names, the lock, the marker and the result).

Its one argument is the plan, a JSON file beside which the marker and the result live:

- `attempt_id`, `target_version`, `previous_version`, `manual_steps`
- `prefix`: the environment that holds the platform
- `runtime_record`: the file in which the server records its port, version and pid
- `environment`: variables for every command, on top of this process's own
- `upgrade`, `rollback`: the install commands, each `{"arguments": [...], "environment": {...}}`
- `stop`: commands (argument lists) that stop the service before an install; empty where the files
  of a running server can be replaced
- `restart`: commands that start the service, and restart it when it runs
- `rollback_restart`: the same for a rollback, where the failed version may not react to a stop
- `limits` (optional): other limits in seconds than `LIMITS`

The plan can hold credentials of a package index. It is removed when the attempt ends, and no
recorded text repeats them.
"""

import contextlib
import importlib.metadata
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlsplit

_DISTRIBUTION = "artalized"
_IN_PROGRESS_FILE = "in-progress.json"
_LAST_RESULT_FILE = "last-result.json"
_LOCK_FILE = "upgrade.lock"

#: Seconds per phase. The limit of a stop includes the wait until the server process is gone.
LIMITS: Mapping[str, float] = {"stop": 60, "install": 600, "restart": 60, "wait": 120}
#: Added to the limit of a phase in the marker's deadline, for the work between two phases.
_DEADLINE_MARGIN_SECONDS = 30
_POLL_SECONDS = 0.25
_HEALTH_TIMEOUT_SECONDS = 5
_REPLACE_ATTEMPTS = 20

_SUCCEEDED = "succeeded"
_ROLLED_BACK = "rolled_back"
_ROLLBACK_FAILED = "rollback_failed"
_NOT_STARTED = "not_started"

_EXIT_SUCCEEDED = 0
_EXIT_FAILED = 1
_EXIT_NOTHING_TO_DO = 2


class _StepFailed(Exception):
    """A phase failed. The message is recorded, so it holds no secret."""


class _Interrupted(BaseException):
    """This process was asked to end. Not an Exception, so that no phase takes it for a failure."""


class _MarkerLost(BaseException):
    """The marker is of another attempt, which now owns the service."""


# --- plan -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class _InstallCommand:
    arguments: list[str]
    environment: dict[str, str] = field(repr=False)


@dataclass(frozen=True)
class _Plan:
    attempt_id: str
    target_version: str
    previous_version: str
    manual_steps: list[str]
    prefix: Path
    runtime_record: Path
    environment: dict[str, str] = field(repr=False)
    upgrade: _InstallCommand
    rollback: _InstallCommand
    stop: list[list[str]]
    restart: list[list[str]]
    rollback_restart: list[list[str]]
    limits: dict[str, float]


def _read_plan(path: Path) -> _Plan:
    record = json.loads(path.read_text(encoding="utf-8"))
    return _Plan(
        attempt_id=record["attempt_id"],
        target_version=record["target_version"],
        previous_version=record["previous_version"],
        manual_steps=record["manual_steps"],
        prefix=Path(record["prefix"]),
        runtime_record=Path(record["runtime_record"]),
        environment=record["environment"],
        upgrade=_InstallCommand(**record["upgrade"]),
        rollback=_InstallCommand(**record["rollback"]),
        stop=record["stop"],
        restart=record["restart"],
        rollback_restart=record["rollback_restart"],
        limits={**LIMITS, **record.get("limits", {})},
    )


# --- marker and result ----------------------------------------------------------------------


class _Marker:
    """The marker of this attempt. Nothing here changes the marker of another one."""

    def __init__(self, directory: Path, attempt_id: str) -> None:
        self._directory = directory
        self._path = directory / _IN_PROGRESS_FILE
        self._attempt_id = attempt_id

    def take_over(self) -> bool:
        """Claim the marker, unless the server withdrew it or stopped waiting for this process."""
        with self._locked():
            record = _read_json(self._path)
            waiting = (
                record.get("attempt_id") == self._attempt_id
                and record.get("claimed") is False
                and record.get("deadline", 0) > time.time()
            )
            if waiting:
                deadline = time.time() + _DEADLINE_MARGIN_SECONDS
                _write_json(self._path, record | {"claimed": True, "deadline": deadline})
        return waiting

    def start_phase(self, phase: str, limit: float, plan: _Plan) -> None:
        with self._locked():
            if _read_json(self._path).get("attempt_id", self._attempt_id) != self._attempt_id:
                raise _MarkerLost
            _write_json(
                self._path,
                {
                    "attempt_id": self._attempt_id,
                    "target_version": plan.target_version,
                    "previous_version": plan.previous_version,
                    "phase": phase,
                    "deadline": time.time() + limit + _DEADLINE_MARGIN_SECONDS,
                    "claimed": True,
                },
            )

    def remove(self) -> None:
        with self._locked():
            if _read_json(self._path).get("attempt_id") == self._attempt_id:
                self._path.unlink()

    @contextlib.contextmanager
    def _locked(self) -> Iterator[None]:
        with (self._directory / _LOCK_FILE).open("a") as file:
            if sys.platform == "win32":
                import msvcrt

                file.seek(0)
                msvcrt.locking(file.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl

                fcntl.flock(file, fcntl.LOCK_EX)
            try:
                yield
            finally:
                if sys.platform == "win32":
                    file.seek(0)
                    msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)


def _read_json(path: Path) -> dict:
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        record = None
    return record if isinstance(record, dict) else {}


def _write_json(path: Path, record: Mapping[str, object]) -> None:
    """Replace `path` in one step with a file that only its owner can read."""
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as file:
            json.dump(record, file)
        _replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def _replace(source: str, target: Path) -> None:
    """Windows refuses to replace a file while another process reads it, so try again."""
    for attempts_left in reversed(range(_REPLACE_ATTEMPTS)):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if attempts_left == 0:
                raise
            time.sleep(0.05)


# --- secrets --------------------------------------------------------------------------------

# The bounded scheme keeps a search through one long word linear.
_URL_USER_INFO = re.compile(r"([A-Za-z][A-Za-z0-9+.-]{0,20}://)[^\s/'\"]*@")
_URL_QUERY = re.compile(r"(://[^\s?#'\"<>]*)[?#][^\s'\"<>]*")
_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.-]{0,20}://[^\s'\"]+")
_SECRET_NAME = re.compile(r"PASSWORD|PASSWD|TOKEN|SECRET|API_?KEY", re.IGNORECASE)
_TERMINAL_CODE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
#: A shorter value is more likely a switch such as `1` than a secret.
_SHORTEST_NAMED_SECRET = 4
#: The user name with which package indexes accept a token; it is no secret.
_TOKEN_USER = "__token__"
_REDACTED = "***"


def _secrets_in(texts: Sequence[str], environment: Mapping[str, str]) -> set[str]:
    """The credentials in the URLs of `texts` and `environment`, and the variables named as one."""
    secrets = {
        value
        for name, value in environment.items()
        if _SECRET_NAME.search(name) and len(value) >= _SHORTEST_NAMED_SECRET
    }
    for text in (*texts, *environment.values()):
        for url in _URL.findall(text):
            try:
                parts = urlsplit(url)
                found = [parts.username, parts.password, parts.query]
            except ValueError:
                continue
            found += [value for _name, value in parse_qsl(parts.query)]
            for secret in filter(None, found):
                secrets |= {secret, unquote(secret)}
    return secrets - {_TOKEN_USER}


def _without_secrets(text: str, secrets: set[str]) -> str:
    redacted = _URL_QUERY.sub(r"\1", _URL_USER_INFO.sub(r"\1", text))
    for secret in sorted(secrets, key=len, reverse=True):
        # Whole words only: a user name such as `ci` is also a part of other words.
        redacted = re.sub(rf"(?<!\w){re.escape(secret)}(?!\w)", _REDACTED, redacted)
    return redacted


# --- commands -------------------------------------------------------------------------------

_OUTPUT_BYTES_READ = 64 * 1024
_OUTPUT_LINES_KEPT = 8
_OUTPUT_CHARACTERS_KEPT = 1500


def _run_command(
    arguments: list[str], environment: Mapping[str, str], limit: float, name: str
) -> None:
    """Run one command within `limit` seconds; raise _StepFailed with the end of its output."""
    variables = {**os.environ, **environment}
    # A file instead of a pipe: a process the command leaves behind would keep a pipe open.
    with tempfile.TemporaryFile() as output:
        try:
            process = subprocess.Popen(
                arguments,
                env=variables,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except OSError as error:
            raise _StepFailed(f"{name} could not be run: {error.strerror}") from None
        try:
            exit_code = process.wait(timeout=max(limit, 0))
            ending = f"ended with exit code {exit_code}"
        except subprocess.TimeoutExpired:
            _kill_tree(process)
            exit_code, ending = None, f"was stopped after {limit:.0f} seconds"
        except BaseException:
            _kill_tree(process)
            raise
        if exit_code != 0:
            said = _end_of_output(output, _secrets_in(arguments, variables))
            raise _StepFailed(f"{name} {ending}" + (f": {said}" if said else ""))


def _kill_tree(process: subprocess.Popen) -> None:
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(process.pid)], capture_output=True, check=False
        )
    else:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
    process.wait()


def _end_of_output(output, secrets: set[str]) -> str:
    size = output.seek(0, os.SEEK_END)
    output.seek(max(0, size - _OUTPUT_BYTES_READ))
    text = _TERMINAL_CODE.sub("", output.read().decode("utf-8", errors="replace"))
    if size > _OUTPUT_BYTES_READ:
        # The first line can start inside a secret, which would then not be recognized.
        text = text.partition("\n")[2]
    lines = [line.strip() for line in _without_secrets(text, secrets).splitlines()]
    kept = " | ".join([line for line in lines if line][-_OUTPUT_LINES_KEPT:])
    printable = "".join(character for character in kept if character.isprintable())
    return printable[-_OUTPUT_CHARACTERS_KEPT:]


# --- the server -----------------------------------------------------------------------------


def _installed_version(prefix: Path) -> str | None:
    importlib.metadata.MetadataPathFinder.invalidate_caches()
    # The Python version, and with it the directory, can change with an install.
    directories = [*prefix.glob("lib/python*/site-packages"), prefix / "Lib" / "site-packages"]
    paths = [str(directory) for directory in directories]
    for distribution in importlib.metadata.distributions(name=_DISTRIBUTION, path=paths):
        return distribution.version
    return None


def _is_alive(pid: object) -> bool:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if sys.platform == "win32":
        return _is_alive_on_windows(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


def _is_alive_on_windows(pid: int) -> bool:
    """`os.kill` would end the process there."""
    import ctypes

    synchronize, access_denied, wait_timeout = 0x00100000, 5, 0x102
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]
    kernel.OpenProcess.restype = ctypes.c_void_p
    kernel.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    kernel.CloseHandle.argtypes = [ctypes.c_void_p]
    handle = kernel.OpenProcess(synchronize, False, pid)
    if not handle:
        return ctypes.get_last_error() == access_denied  # type: ignore[attr-defined]
    try:
        return kernel.WaitForSingleObject(handle, 0) == wait_timeout
    finally:
        kernel.CloseHandle(handle)


def _answers(port: object) -> bool:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(
            f"http://127.0.0.1:{port}/health", timeout=_HEALTH_TIMEOUT_SECONDS
        ) as reply:
            return reply.status == 200
    except (OSError, ValueError):
        return False
    except Exception:  # noqa: BLE001 -- http.client errors: something else answers on that port
        return False


def _process_identity(record: Mapping[str, object]) -> tuple[object, object]:
    return record.get("server_pid"), record.get("server_started_at")


# --- the attempt ----------------------------------------------------------------------------


class _Attempt:
    """One upgrade, with its rollback. `outcome` and the errors always tell how far it came."""

    def __init__(self, plan: _Plan, marker: _Marker) -> None:
        self._plan = plan
        self._marker = marker
        self.outcome = _NOT_STARTED
        self.error: str | None = None
        self.rollback_error: str | None = None

    def run(self) -> None:
        try:
            self._upgrade()
        except _Interrupted:
            self._record_interruption()

    def _upgrade(self) -> None:
        plan = self._plan
        self.error = self._failure_of(lambda: self._stop("stop"))
        if self.error is not None:
            self._start_again()
            return
        # Until the target or the previous version answers, the installation is in doubt.
        self.outcome = _ROLLBACK_FAILED
        self.error = self._failure_of(lambda: self._put(plan.upgrade, plan.target_version, ""))
        if self.error is None:
            self.outcome = _SUCCEEDED
            return
        self.rollback_error = self._failure_of(self._roll_back)
        if self.rollback_error is None:
            self.outcome = _ROLLED_BACK
        elif plan.stop:
            self._start_again()

    def _record_interruption(self) -> None:
        if self.outcome == _ROLLBACK_FAILED and self.error is not None:
            self.rollback_error = self.rollback_error or "the rollback was interrupted"
        elif self.outcome == _ROLLBACK_FAILED:
            self.error = "the upgrade was interrupted"
            self.rollback_error = "the previous version was not put back"
        elif self.outcome == _NOT_STARTED:
            self.error = self.error or "the upgrade was interrupted"

    @staticmethod
    def _failure_of(step: Callable[[], None]) -> str | None:
        try:
            step()
        except _StepFailed as failure:
            return str(failure)
        except Exception as error:  # noqa: BLE001 -- must end in a rollback; its text may hold a URL
            return f"unexpected {type(error).__name__}"
        return None

    def _roll_back(self) -> None:
        self._stop("rollback_stop")
        self._put(self._plan.rollback, self._plan.previous_version, "rollback_")

    def _put(self, command: _InstallCommand, version: str, prefix: str) -> None:
        """Install `version`, restart the service on it and wait until it answers."""
        plan = self._plan
        self._install(command, version, f"{prefix}install")
        before = _process_identity(_read_json(plan.runtime_record))
        self._restart(f"{prefix}restart", plan.rollback_restart if prefix else plan.restart)
        self._wait(version, before, f"{prefix}wait")

    def _start_phase(self, phase: str, kind: str) -> float:
        limit = self._plan.limits[kind]
        try:
            self._marker.start_phase(phase, limit, self._plan)
        except OSError as error:
            _log(f"the upgrade marker could not be renewed: {error.strerror}")
        return limit

    def _stop(self, phase: str) -> None:
        if not self._plan.stop:
            return
        limit = self._start_phase(phase, "stop")
        end = time.monotonic() + limit
        pid = _read_json(self._plan.runtime_record).get("server_pid")
        failure = None
        try:
            self._run_all(self._plan.stop, end, "the stop command")
        except _StepFailed as error:
            # A service that has already ended can refuse to be stopped.
            if pid is None or _is_alive(pid):
                raise
            failure = error
        while _is_alive(pid):
            if time.monotonic() >= end:
                raise _StepFailed(f"the server process {pid} still ran after {limit:.0f} seconds")
            time.sleep(_POLL_SECONDS)
        if failure is not None:
            _log(f"the server had already stopped; {failure}")

    def _install(self, command: _InstallCommand, version: str, phase: str) -> None:
        limit = self._start_phase(phase, "install")
        environment = {**self._plan.environment, **command.environment}
        _run_command(command.arguments, environment, limit, "the install command")
        installed = _installed_version(self._plan.prefix)
        if installed != version:
            found = f"version {installed}" if installed else "no version"
            raise _StepFailed(f"the install command left {found} installed instead of {version}")

    def _restart(self, phase: str, commands: list[list[str]]) -> None:
        limit = self._start_phase(phase, "restart")
        self._run_all(commands, time.monotonic() + limit, "the restart command")

    def _start_again(self) -> None:
        """Leave no stopped service behind. The attempt has failed already, so only log an error."""
        failure = self._failure_of(lambda: self._restart("restart", self._plan.restart))
        if failure is not None:
            _log(f"the service could not be started again: {failure}")

    def _run_all(self, commands: list[list[str]], end: float, name: str) -> None:
        for arguments in commands:
            _run_command(arguments, self._plan.environment, end - time.monotonic(), name)

    def _wait(self, version: str, before: tuple[object, object], phase: str) -> None:
        """Wait for a process other than `before` that records `version` and answers."""
        limit = self._start_phase(phase, "wait")
        end = time.monotonic() + limit
        while True:
            record = _read_json(self._plan.runtime_record)
            started = (
                record.get("server_version") == version
                and _process_identity(record) != before
                and _is_alive(record.get("server_pid"))
            )
            if started and _answers(record.get("port")):
                return
            if time.monotonic() >= end:
                raise _StepFailed(f"version {version} did not answer within {limit:.0f} seconds")
            time.sleep(_POLL_SECONDS)


def _log(message: str) -> None:
    # The process may have no usable output at all, as under a Windows task.
    with contextlib.suppress(OSError, ValueError, AttributeError):
        print(message, file=sys.stderr, flush=True)


def _interrupt(_signal_number: int, _frame: object) -> None:
    raise _Interrupted


def _set_signal_handlers(handler: Callable[[int, object], None] | signal.Handlers) -> None:
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signal_number, handler)


def _supervise(plan: _Plan, directory: Path) -> int:
    marker = _Marker(directory, plan.attempt_id)
    if not marker.take_over():
        _log("the server no longer waits for this upgrade; nothing was installed")
        return _EXIT_NOTHING_TO_DO
    attempt = _Attempt(plan, marker)
    try:
        attempt.run()
    except _MarkerLost:
        _log("another upgrade has started; this one ends without a result")
        return _EXIT_FAILED
    finally:
        _set_signal_handlers(signal.SIG_IGN)
    result = {
        "attempt_id": plan.attempt_id,
        "previous_version": plan.previous_version,
        "target_version": plan.target_version,
        "outcome": attempt.outcome,
        "error": attempt.error,
        "rollback_error": attempt.rollback_error,
        "manual_steps": plan.manual_steps,
        "finished_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    try:
        # Before the marker goes: whoever sees no marker any more finds the result.
        _write_json(directory / _LAST_RESULT_FILE, result)
    finally:
        marker.remove()
    return _EXIT_SUCCEEDED if attempt.outcome == _SUCCEEDED else _EXIT_FAILED


def main(arguments: Sequence[str]) -> int:
    if len(arguments) != 1:
        _log("usage: upgrade_supervisor.py PLAN_FILE")
        return _EXIT_NOTHING_TO_DO
    plan_path = Path(arguments[0]).absolute()
    _set_signal_handlers(_interrupt)
    try:
        return _supervise(_read_plan(plan_path), plan_path.parent)
    except (OSError, ValueError, KeyError, TypeError) as error:
        # The text of the error could quote the plan.
        _log(f"the upgrade could not be supervised: {type(error).__name__}")
        return _EXIT_FAILED
    except _Interrupted:
        return _EXIT_FAILED
    finally:
        plan_path.unlink(missing_ok=True)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
