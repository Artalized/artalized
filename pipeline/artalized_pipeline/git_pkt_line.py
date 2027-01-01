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

"""The git pkt-line wire format shared by the broker's relay and its refusals (REQ-SECURITY-012).

Pure byte framing: building ``ERR`` and sideband refusal packets, reading one packet from a stream and
recognizing a client that negotiated sideband. It holds no policy and opens no socket, so a change to
the wire format touches only this module.
"""


def packet(payload: bytes) -> bytes:
    """Frame ``payload`` as one pkt-line."""
    return b"%04x" % (len(payload) + 4) + payload


def error_packet(message: str) -> bytes:
    """Return a git ``ERR`` packet, which git prints as ``remote error: <message>``."""
    return packet(b"ERR " + message.encode("utf-8", errors="replace"))


SIDEBAND_FATAL_BAND = b"\x03"


def sideband_negotiated(commands: list[bytes]) -> bool:
    """Whether the client asked for sideband, so a late refusal must travel on band 3."""
    for payload in commands:
        if b"\0" in payload:
            return b"side-band" in payload.split(b"\0", 1)[1]
    return False


def refusal_after_commands(message: str, sideband: bool) -> bytes:
    """Return the packet that makes git print ``message`` and stop, once commands were sent.

    A client that negotiated sideband demultiplexes everything it reads, so a bare
    ``ERR`` packet would be misread as band 69; a fatal sideband packet is what
    prints as a remote error there.
    """
    if sideband:
        return packet(SIDEBAND_FATAL_BAND + message.encode("utf-8", errors="replace"))
    return error_packet(message)


def _read_exactly(stream, count: int) -> bytes | None:
    data = stream.read(count)
    return data if data is not None and len(data) == count else None


def read_packet(stream) -> tuple[bytes, bytes | None] | None:
    """Read one pkt-line, returning ``(raw bytes, payload)`` or ``None`` at end of stream.

    A special packet (flush, delimiter) has a ``None`` payload.
    """
    header = _read_exactly(stream, 4)
    if header is None:
        return None
    try:
        length = int(header, 16)
    except ValueError:
        return None
    if length < 4:
        return header, None
    body = _read_exactly(stream, length - 4)
    if body is None:
        return None
    return header + body, body
