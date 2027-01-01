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

"""Pure helpers for `artalized pair` (address-only QR pairing, REQ-UI-080)."""

from urllib.parse import urlsplit, urlunsplit

_WEBSOCKET_TO_HTTP = {"ws": "http", "wss": "https"}
_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}


def pairing_payload_for(server_url: str) -> str:
    """Return `scheme://host[:port][path]` for ``server_url``, address only.

    Maps ws/wss to http/https and drops userinfo, query, fragment and a trailing
    slash so the payload can never carry a credential. Mirrors the UI's
    `pairingPayloadFor`. Raises ValueError unless the result is http(s) with a host.
    """
    parts = urlsplit(server_url.strip())
    scheme = _WEBSOCKET_TO_HTTP.get(parts.scheme.lower(), parts.scheme.lower())
    host = parts.hostname
    if scheme not in ("http", "https") or not host:
        raise ValueError(f"not a valid http(s) server URL with a host: {server_url!r}")
    host_text = f"[{host}]" if ":" in host else host
    port = parts.port
    netloc = f"{host_text}:{port}" if port is not None else host_text
    return urlunsplit((scheme, netloc, parts.path.rstrip("/"), "", ""))


def is_loopback(url: str) -> bool:
    """Whether ``url`` points at this machine only (unreachable from another device)."""
    host = urlsplit(url).hostname
    return host is not None and host.lower() in _LOOPBACK_HOSTS
