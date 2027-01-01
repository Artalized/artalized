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

"""Reads the credential that a server on this computer keeps for its owner's own programs.

The server writes it at every start to a file that only the owner's account can read
(``artalized_server.local_credential``). It is offered to a server on this computer only.
"""

from pathlib import Path
from urllib.parse import urlsplit

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
_DEFAULT_PORTS = {"ws": 80, "wss": 443}


def read_local_credential(server_url: str) -> str | None:
    """Return the credential of the server at *server_url*, or ``None`` when there is none."""
    address = urlsplit(server_url)
    if address.hostname not in _LOOPBACK_HOSTS:
        return None
    port = address.port or _DEFAULT_PORTS.get(address.scheme)
    try:
        path = Path.home() / ".artalized" / "local-access" / str(port)
        credential = path.read_text(encoding="ascii").strip()
    except (OSError, ValueError):
        return None
    return credential or None
