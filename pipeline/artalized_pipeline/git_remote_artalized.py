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

"""git remote helper that reaches the workspace origin through the engine's broker.

Installed inside a node's sandbox as ``git-remote-artalized`` and selected by
the engine-injected ``url.artalized::origin.insteadOf=<origin URL>`` override,
so a plain ``git push origin <branch>``, ``git ls-remote`` or ``git fetch``
needs no change. It implements git's ``connect`` capability: after git asks it
to connect to ``git-upload-pack`` or ``git-receive-pack`` it relays git's byte
stream over the unix socket named by ``ARTALIZED_GIT_BROKER_SOCKET``. All
policy lives in the broker outside the sandbox; this file holds none.

When no socket is present the node holds no origin access, and the helper
answers the connection with the refusal text in ``ARTALIZED_GIT_BROKER_REFUSAL``
as a git ``ERR`` packet, which git prints as the remote error.

The file is dependency-free on purpose: it runs on whatever Python the sandbox
baseline provides.
"""

import os
import socket
import sys
import threading

SOCKET_ENV_VAR = "ARTALIZED_GIT_BROKER_SOCKET"
REFUSAL_ENV_VAR = "ARTALIZED_GIT_BROKER_REFUSAL"
_CHUNK_BYTES = 65536
_DEFAULT_REFUSAL = "artalized: this node holds no access to the workspace origin"


def _write_all(descriptor: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(descriptor, view)
        view = view[written:]


def _error_packet(message: str) -> bytes:
    payload = b"ERR " + message.encode("utf-8", errors="replace")
    return b"%04x" % (len(payload) + 4) + payload


def _forward_stdin(connection: socket.socket) -> None:
    try:
        while True:
            chunk = os.read(0, _CHUNK_BYTES)
            if not chunk:
                break
            connection.sendall(chunk)
    except OSError:
        pass
    finally:
        try:
            connection.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def _relay(service: str) -> int:
    exit_code = 0
    socket_path = os.environ.get(SOCKET_ENV_VAR, "")
    _write_all(1, b"\n")
    if not socket_path:
        _write_all(1, _error_packet(os.environ.get(REFUSAL_ENV_VAR, _DEFAULT_REFUSAL)))
        return exit_code
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        connection.connect(socket_path)
        connection.sendall(service.encode("ascii", errors="replace") + b"\n")
    except OSError as error:
        _write_all(1, _error_packet(f"artalized: cannot reach the git broker: {error}"))
        return exit_code
    threading.Thread(target=_forward_stdin, args=(connection,), daemon=True).start()
    try:
        while True:
            chunk = connection.recv(_CHUNK_BYTES)
            if not chunk:
                break
            _write_all(1, chunk)
    except OSError:
        exit_code = 1
    return exit_code


def main() -> int:
    exit_code = 0
    while True:
        line = sys.stdin.buffer.readline()
        if not line or not line.strip():
            break
        command = line.decode("utf-8", errors="replace").strip()
        if command == "capabilities":
            _write_all(1, b"connect\n\n")
        elif command.startswith("connect "):
            exit_code = _relay(command.split(" ", 1)[1].strip())
            break
        else:
            _write_all(1, b"unsupported\n")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
