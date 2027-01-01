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

"""Connects the assistant of a step to the engine's MCP server, which runs outside the sandbox.

Run inside the sandbox as ``python -I engine_tools_relay.py <socket>``. It copies its input to the
socket and what comes back to its output, so the assistant sees an ordinary stdio MCP server.
The file imports nothing of this package, because the sandbox starts it on its own.
"""

import os
import socket
import sys
import threading

_CHUNK_BYTES = 65536


def _forward_input(connection: socket.socket) -> None:
    """Copy standard input to the socket and tell the server when it ends."""
    try:
        while chunk := os.read(sys.stdin.fileno(), _CHUNK_BYTES):
            connection.sendall(chunk)
        connection.shutdown(socket.SHUT_WR)
    except OSError:
        # The server is gone; the reading side ends the relay.
        pass


def _write_output(chunk: bytes) -> None:
    remaining = memoryview(chunk)
    while remaining:
        remaining = remaining[os.write(sys.stdout.fileno(), remaining) :]


def main() -> int:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        try:
            connection.connect(sys.argv[1])
        except OSError as error:
            print(f"the engine tools cannot be reached: {error}", file=sys.stderr)
            return 1
        threading.Thread(target=_forward_input, args=(connection,), daemon=True).start()
        try:
            while chunk := connection.recv(_CHUNK_BYTES):
                _write_output(chunk)
        except OSError:
            # The assistant closed its end, or the server was stopped.
            pass
    return 0


if __name__ == "__main__":
    # Ends without waiting for the input thread, which can still be reading.
    os._exit(main())
