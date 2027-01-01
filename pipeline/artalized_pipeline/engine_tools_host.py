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

"""Runs the engine's MCP server for one step, outside the sandbox of the step.

The server reads and writes the state database, which holds every project's runs, the sign-ins
and the grants. A step that could open that file could give itself any right, so the step gets a
socket instead: each connection to it is served by one MCP server process on the host, whose
identity the engine fixed. The step can use the engine's tools and nothing else of the database.
"""

import contextlib
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import IO

_SOCKET_NAME = "tools.sock"
_ACCEPT_POLL_SECONDS = 0.1
_STOP_TIMEOUT_SECONDS = 5
# An assistant opens one connection, and a new one after it lost the first.
_CONNECTION_LIMIT = 8
_DIAGNOSTIC_BYTES = 2000


class EngineToolsHost:
    """Serves the engine's MCP server on a unix socket while a step runs.

    Args:
        command: The MCP server program and its arguments.
        environment: The variables that name the run, the node and the database.
        working_directory: The workspace the server finds the node's contract and run in.
    """

    def __init__(
        self, command: Sequence[str], environment: Mapping[str, str], working_directory: Path
    ) -> None:
        self._command = list(command)
        self._environment = {**os.environ, **environment}
        self._working_directory = working_directory
        # A folder of its own with a short name: a socket path holds about 100 characters.
        self._directory = Path(tempfile.mkdtemp(prefix="artalized-tools-"))
        self.socket_path = self._directory / _SOCKET_NAME
        self._servers: list[tuple[subprocess.Popen[bytes], IO[bytes]]] = []
        self._stopping = threading.Event()
        self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._accept_thread = threading.Thread(
            target=self._accept_connections, name="engine-tools", daemon=True
        )

    def __enter__(self) -> "EngineToolsHost":
        try:
            self._listener.bind(str(self.socket_path))
            self._listener.listen(_CONNECTION_LIMIT)
            self._listener.settimeout(_ACCEPT_POLL_SECONDS)
        except BaseException:
            self._listener.close()
            shutil.rmtree(self._directory, ignore_errors=True)
            raise
        self._accept_thread.start()
        return self

    def __exit__(self, *_exception_info: object) -> None:
        self._stopping.set()
        self._accept_thread.join(timeout=_STOP_TIMEOUT_SECONDS)
        self._listener.close()
        for server, _ in self._servers:
            if server.poll() is None:
                # A server that waits for a person ends on this signal (REQ-PIPELINE-027).
                server.terminate()
        for server, diagnostics in self._servers:
            self._finish(server, diagnostics)
        shutil.rmtree(self._directory, ignore_errors=True)

    def _accept_connections(self) -> None:
        while not self._stopping.is_set():
            try:
                connection, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with connection:
                connection.settimeout(None)
                self._serve(connection)

    def _serve(self, connection: socket.socket) -> None:
        """Start one MCP server that speaks over *connection*; it holds the connection from then on."""
        running = [server for server, _ in self._servers if server.poll() is None]
        if len(running) >= _CONNECTION_LIMIT:
            return
        diagnostics = tempfile.TemporaryFile()
        try:
            server = subprocess.Popen(
                self._command,
                stdin=connection.fileno(),
                stdout=connection.fileno(),
                stderr=diagnostics,
                cwd=self._working_directory,
                env=self._environment,
            )
        except OSError as error:
            diagnostics.close()
            print(f"warning: the engine tools could not be started: {error}", file=sys.stderr)
        else:
            self._servers.append((server, diagnostics))

    @staticmethod
    def _finish(server: subprocess.Popen[bytes], diagnostics: IO[bytes]) -> None:
        """Wait for *server* and say on stderr why, when it ended with an error of its own."""
        try:
            exit_code = server.wait(timeout=_STOP_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            server.kill()
            exit_code = server.wait()
        with contextlib.closing(diagnostics):
            if exit_code > 0:
                size = diagnostics.seek(0, os.SEEK_END)
                diagnostics.seek(max(0, size - _DIAGNOSTIC_BYTES))
                details = diagnostics.read().decode(errors="replace").strip()
                print(
                    f"warning: the engine tools ended with exit code {exit_code}: {details}",
                    file=sys.stderr,
                )
