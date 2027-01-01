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

"""Run a pipeline's exercises for a script step that is itself confined.

A step that measures a pipeline (the pipeline improver) has to run that pipeline, and every step of
that run needs a sandbox of its own. A sandbox cannot be built inside a sandbox, so the engine, which
runs outside, starts the exercise on the step's behalf (``capabilities.run_exercises``).

The step reaches the engine through a unix socket and only ever *asks*: :func:`parse_request` accepts
the few options a measurement needs, every path has to lie in the step's own workspace, and the engine
builds the command itself. The exercise's own checks are shell commands, so they are never run here:
``--no-assert`` is forced, and the step evaluates them inside its sandbox. A caller's ``--prepare``
command would run unconfined too and is refused; turning off commit signing in the fixture, which the
improver needs, is done by this module. The steps of the exercised pipeline run confined, exactly as in
any other run.
"""

from __future__ import annotations

import contextlib
import json
import os
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SOCKET_ENV_VAR = "ARTALIZED_EXERCISE_BROKER_SOCKET"
SOCKET_FILE_NAME = "exercise-broker.sock"

_ACCEPT_POLL_SECONDS = 0.2
_CLIENT_POLL_SECONDS = 0.5
_STOP_GRACE_SECONDS = 10
_REQUEST_LIMIT_BYTES = 256 * 1024
_UNIX_SOCKET_PATH_LIMIT = 107
_CONCURRENT_RUN_LIMIT = 4
_REFUSED_EXIT_CODE = 1
_BINDING_PROFILES = ("default", "mock")
_REQUEST_KEYS = frozenset(
    {
        "pipeline",
        "name",
        "workspace",
        "scratch_root",
        "binding_profile",
        "overlays",
        "pack",
        "pack_pipeline_id",
    }
)


class ExerciseRequestRefused(Exception):
    """The request asks for more than a measurement may have; the message names what."""


class BrokerSetupError(Exception):
    """The broker's socket cannot be created."""


@dataclass(frozen=True)
class ExerciseRequest:
    """One exercise run a confined step asked for, with every path checked."""

    pipeline: Path
    name: str
    scratch_root: Path
    binding_profile: str | None
    overlays: tuple[Path, ...]
    pack: str | None
    pack_pipeline_id: str | None


@dataclass(frozen=True)
class ExerciseAnswer:
    """What ``artalized-engine exercise run`` returned."""

    exit_code: int
    stdout: str
    stderr: str


# --- The confined side -------------------------------------------------------


def broker_socket() -> Path | None:
    """The broker this confined step may ask, or None when it holds none."""
    value = os.environ.get(SOCKET_ENV_VAR)
    return Path(value) if value else None


def request_exercise(socket_path: Path, request: Mapping[str, Any]) -> ExerciseAnswer:
    """Ask the engine outside the sandbox for one exercise run and wait for its answer.

    Ending the calling process closes the connection, which stops the run.
    """
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.connect(str(socket_path))
        connection.sendall(json.dumps(dict(request)).encode("utf-8") + b"\n")
        with connection.makefile("rb") as reader:
            answer = json.loads(reader.read().decode("utf-8") or "null")
    if answer is None:
        raise ConnectionError("the engine closed the connection without an answer")
    return ExerciseAnswer(answer["exit_code"], answer["stdout"], answer["stderr"])


# --- The engine's side -------------------------------------------------------


def _path_in(workspace: Path, value: Any, key: str) -> Path:
    """The real path *value* names, refused unless it lies in the workspace."""
    if not isinstance(value, str) or not value:
        raise ExerciseRequestRefused(f"{key} must be a path")
    path = (workspace / value).resolve()
    if not path.is_relative_to(workspace):
        raise ExerciseRequestRefused(f"{key} {value} lies outside the project")
    return path


def _optional_name(raw: Mapping[str, Any], key: str) -> str | None:
    value = raw.get(key)
    if value is None or value == "":
        return None
    if not isinstance(value, str) or value.startswith("-"):
        raise ExerciseRequestRefused(f"{key} {value!r} is not a name")
    return value


def parse_request(raw: Any, workspace: Path) -> ExerciseRequest:
    """Check a confined step's request.

    Raises:
        ExerciseRequestRefused: When it holds an unknown key, a malformed value, or a path
            outside *workspace*.
    """
    if not isinstance(raw, dict) or set(raw) - _REQUEST_KEYS:
        raise ExerciseRequestRefused("the request is malformed")
    root = workspace.resolve()
    if _path_in(root, raw.get("workspace"), "workspace") != root:
        raise ExerciseRequestRefused("only an exercise in the step's own project can be run")
    name = _optional_name(raw, "name")
    if name is None:
        raise ExerciseRequestRefused("the exercise needs a name")
    binding_profile = _optional_name(raw, "binding_profile")
    if binding_profile is not None and binding_profile not in _BINDING_PROFILES:
        raise ExerciseRequestRefused(f"binding_profile {binding_profile!r} is unknown")
    overlays = raw.get("overlays") or []
    if not isinstance(overlays, list):
        raise ExerciseRequestRefused("overlays must be a list")
    return ExerciseRequest(
        pipeline=_pipeline_file(root, raw.get("pipeline")),
        name=name,
        scratch_root=_path_in(root, raw.get("scratch_root"), "scratch_root"),
        binding_profile=binding_profile,
        overlays=tuple(_path_in(root, overlay, "overlay") for overlay in overlays),
        pack=_optional_name(raw, "pack"),
        pack_pipeline_id=_optional_name(raw, "pack_pipeline_id"),
    )


def _pipeline_file(workspace: Path, value: Any) -> Path:
    """The pipeline to exercise: a file of the project, its configuration or an installed pack."""
    from .config_root import config_root
    from .pack_resolution import platform_read_root

    if not isinstance(value, str) or not value:
        raise ExerciseRequestRefused("pipeline must be a path")
    path = (workspace / value).resolve()
    readable = (
        path.is_relative_to(workspace)
        or path.is_relative_to(config_root(workspace).resolve())
        or platform_read_root(workspace, path) is not None
    )
    if not readable or path.suffix != ".yaml" or not path.is_file():
        raise ExerciseRequestRefused(f"pipeline {value} is not a pipeline of this project")
    return path


def escaping_link(tree: Path, workspace: Path) -> Path | None:
    """The first link in *tree* that leads out of *workspace*, or None.

    The engine copies these files into the run's scratch workspace and follows links. A link planted
    by a confined step would hand it a file of the host.
    """
    candidates = [tree]
    for directory, names, files in os.walk(tree):
        candidates += [Path(directory) / entry for entry in (*names, *files)]
    links = (candidate for candidate in candidates if candidate.is_symlink())
    return next((link for link in links if not link.resolve().is_relative_to(workspace)), None)


def _copied_paths(request: ExerciseRequest, workspace: Path) -> Iterator[Path]:
    """Every file or folder of the workspace that the exercise run copies."""
    from .exercise_run import caller_content_paths, pipeline_sibling_files

    yield from request.overlays
    yield from pipeline_sibling_files(request.pipeline)
    yield from caller_content_paths(workspace)


def _snapshot_problem(request: ExerciseRequest, workspace: Path) -> str | None:
    """Why the exercise's starting repository may not be cloned by the engine, or None."""
    from .engine import PipelineStartupError
    from .exercise_run import select_exercise, snapshot_origin_path
    from .exercises import ExerciseError

    problem = None
    try:
        exercise = select_exercise(request.pipeline, "", request.name)
        snapshot = exercise.snapshot_path
        sources = [snapshot, snapshot_origin_path(snapshot)] if snapshot is not None else []
    except (ExerciseError, PipelineStartupError, OSError, subprocess.SubprocessError) as error:
        return str(error)
    outside = [source for source in sources if not source.resolve().is_relative_to(workspace)]
    if outside:
        problem = (
            f"test case {request.name!r} starts from {outside[0]}, which lies outside the project; "
            "put that repository in the project, or describe its files in the test case"
        )
    return problem


def refuse_unsafe_content(request: ExerciseRequest, workspace: Path) -> None:
    """Refuse a run that would copy something from outside the workspace into it."""
    root = workspace.resolve()
    problem = _snapshot_problem(request, root)
    if problem is None:
        links = (escaping_link(path, root) for path in _copied_paths(request, root))
        link = next((link for link in links if link is not None), None)
        problem = f"{link} leads out of the project" if link is not None else None
    if problem is not None:
        raise ExerciseRequestRefused(problem)


def build_command(
    request: ExerciseRequest, workspace: Path, config_root_path: Path | None
) -> list[str]:
    """The engine command for *request*; the caller's words appear only as checked values."""
    command = [sys.executable, "-m", "artalized_pipeline.cli"]
    if config_root_path is not None:
        command += ["--config-root", str(config_root_path)]
    command += ["exercise", "run", str(request.pipeline), request.name]
    command += ["--workspace", str(workspace), "--scratch-root", str(request.scratch_root)]
    command += ["--keep-workspace", "--no-assert", "--unsigned-commits", "--format", "json"]
    if request.binding_profile is not None:
        command += ["--binding-profile", request.binding_profile]
    if request.pack is not None:
        command += ["--pack", request.pack]
        if request.pack_pipeline_id is not None:
            command += ["--pack-pipeline-id", request.pack_pipeline_id]
    for overlay in request.overlays:
        command += ["--overlay", str(overlay)]
    return command


class ExerciseBroker:
    """Runs exercises for one confined step, for as long as that step runs.

    Args:
        workspace: The step's workspace; everything a request names has to lie in it.
        scratch_dir: Engine-owned directory that holds the socket.
        config_root_path: The project's config root when it lies outside the workspace.
        environment: The environment an exercise run gets.
        command_builder: Builds the engine command for a checked request.
    """

    def __init__(
        self,
        *,
        workspace: Path,
        scratch_dir: Path,
        config_root_path: Path | None,
        environment: Mapping[str, str],
        command_builder: Callable[..., list[str]] = build_command,
    ) -> None:
        self._workspace = workspace.resolve()
        self._config_root_path = config_root_path
        self._environment = dict(environment)
        self._command_builder = command_builder
        self._server: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._workers: list[threading.Thread] = []
        self._slots = threading.Semaphore(_CONCURRENT_RUN_LIMIT)
        self._stopping = threading.Event()
        self.socket_path = scratch_dir / SOCKET_FILE_NAME

    def __enter__(self) -> "ExerciseBroker":
        if len(str(self.socket_path)) > _UNIX_SOCKET_PATH_LIMIT:
            raise BrokerSetupError(f"the socket path {self.socket_path} is too long")
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(str(self.socket_path))
        os.chmod(self.socket_path, 0o600)
        server.listen(_CONCURRENT_RUN_LIMIT)
        server.settimeout(_ACCEPT_POLL_SECONDS)
        self._server = server
        self._accept_thread = threading.Thread(
            target=self._accept_loop, args=(server,), daemon=True
        )
        self._accept_thread.start()
        return self

    def __exit__(self, *_exception_info: object) -> None:
        """Stop accepting, and stop every exercise run that still goes on."""
        self._stopping.set()
        if self._accept_thread is not None:
            self._accept_thread.join()
        if self._server is not None:
            self._server.close()
        for worker in self._workers:
            worker.join(timeout=_STOP_GRACE_SECONDS * 2)
        self.socket_path.unlink(missing_ok=True)

    def _accept_loop(self, server: socket.socket) -> None:
        while not self._stopping.is_set():
            try:
                connection, _ = server.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            worker = threading.Thread(target=self._serve, args=(connection,), daemon=True)
            self._workers.append(worker)
            worker.start()

    def _serve(self, connection: socket.socket) -> None:
        with connection, contextlib.suppress(OSError):
            connection.settimeout(None)
            with connection.makefile("rb") as reader:
                line = reader.readline(_REQUEST_LIMIT_BYTES)
            answer = self._answer(line, connection)
            if answer is not None:
                connection.sendall(json.dumps(vars(answer)).encode("utf-8"))

    def _answer(self, line: bytes, connection: socket.socket) -> ExerciseAnswer | None:
        try:
            request = parse_request(json.loads(line.decode("utf-8")), self._workspace)
            refuse_unsafe_content(request, self._workspace)
        except (ExerciseRequestRefused, ValueError) as error:
            message = f"artalized-engine exercise run: {error}"
            return ExerciseAnswer(_REFUSED_EXIT_CODE, "", message)
        command = self._command_builder(request, self._workspace, self._config_root_path)
        with self._slots:
            return self._run(command, connection)

    def _run(self, command: Sequence[str], connection: socket.socket) -> ExerciseAnswer | None:
        """Run *command*; None when the step went away, which stops the run."""
        with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
            process = subprocess.Popen(
                command,
                cwd=self._workspace,
                env=self._environment,
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                start_new_session=True,
            )
            try:
                while process.poll() is None:
                    if self._stopping.is_set() or self._caller_left(connection):
                        return None
            finally:
                _stop_process_group(process)
            return ExerciseAnswer(process.returncode, _content(stdout), _content(stderr))

    @staticmethod
    def _caller_left(connection: socket.socket) -> bool:
        """Wait a moment for the caller to close the connection; it sends nothing more."""
        # select.select() refuses a file descriptor from 1024 up, which a busy process reaches.
        poller = select.poll()
        poller.register(connection, select.POLLIN)
        return bool(poller.poll(_CLIENT_POLL_SECONDS * 1000)) and connection.recv(1) == b""


def _content(stream: Any) -> str:
    stream.seek(0)
    return stream.read().decode("utf-8", errors="replace")


def _stop_process_group(process: subprocess.Popen) -> None:
    """End the exercise run and the engine worker it started."""
    for stop_signal in (signal.SIGTERM, signal.SIGKILL):
        if process.poll() is not None:
            break
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, stop_signal)
        deadline = time.monotonic() + _STOP_GRACE_SECONDS
        while process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
    # The worker shares the group; it must not outlive an exercise run that was stopped.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, signal.SIGKILL)
