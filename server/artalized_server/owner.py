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

"""Workspace owner identification for mutation authorisation.

The server identifies the workspace owner via two paths:

1. **Localhost trust** — a connection whose ``is_localhost`` flag is true is
   implicitly the workspace owner. This matches the trusted-local single-user
   contract the admin CLI relies on, where a process on the same host needs no
   Google sign-in. The WebSocket layer does not pass the flag for a website in
   the operator's browser or for a sandboxed step, which also arrive over
   loopback (``connection_trust``).
2. **Configured subject** — a connection whose ``is_localhost`` flag is false
   is the owner only when a server-configured ``owner_subject`` (the workspace
   owner's Google subject) is set and matches the authenticated session's
   ``user_sub``.

A caller that fails both paths is not the owner, and any mutation it attempts is
rejected with the ``not_authorized`` error code.

The decision is a pure function so it is exhaustively unit-testable without a
live WebSocket connection; the WebSocket layer supplies the loopback flag and
the session identity. Note that ``is_localhost`` is a *trust* decision, not a
raw fact: every outbound-dialling tunnel/mesh mechanism (Cloudflare Tunnel,
Tailscale, plain WireGuard) forwards the remote connection to loopback on the
server side, so the server's own socket peer address cannot distinguish a
tunnelled remote caller from a genuine local process. The WebSocket layer's
remote-access mode accounts for this by passing ``is_localhost=False``
unconditionally — regardless of the connection's real socket address — whenever
the operator has declared the server exposed beyond this host.
"""

# Host portion of a connection's remote address that counts as loopback. The
# IPv6 loopback and the textual ``localhost`` are included alongside the IPv4
# loopback so every local transport resolves to the owner-trust path.
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})


def is_loopback_host(host: str | None) -> bool:
    """Return whether ``host`` is a loopback address."""
    if host is None:
        return False
    # IPv6 mapped IPv4 loopback (``::ffff:127.0.0.1``) is also local.
    if host.startswith("::ffff:127."):
        return True
    return host in LOOPBACK_HOSTS


def is_owner_caller(
    *,
    is_localhost: bool,
    session_user_sub: str | None,
    owner_subject: str | None,
) -> bool:
    """Return whether the caller is the workspace owner.

    ``is_localhost`` is the resolved loopback status of the connection.
    ``session_user_sub`` is the authenticated session's Google subject (``None``
    when unauthenticated). ``owner_subject`` is the server-configured owner
    subject (``None`` when unset).
    """
    if is_localhost:
        return True
    if owner_subject is None or session_user_sub is None:
        return False
    return session_user_sub == owner_subject
