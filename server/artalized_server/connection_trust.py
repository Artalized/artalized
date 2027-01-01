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

"""Facts about who opened a connection, read before any message is handled.

The server trusts a local process of the operator as the workspace owner. Three callers
also arrive from this computer and are not the operator:

- **A web page.** A browser lets any website open a WebSocket to ``127.0.0.1`` and names
  the website in the ``Origin`` header, which the page cannot change. Programs send no
  such header. ``origin_is_allowed`` therefore accepts a request without the header and
  otherwise only an origin that the operator listed.
- **A sandboxed step.** A step with a network grant shares the network of the host, so it
  reaches the server as well. The sandbox gives every step a process namespace of its own,
  and the kernel reports which one a process is in. ``is_operator_process`` finds the
  process at the other end of the connection and accepts it only when it runs in the
  server's own namespace, under the server's own account.
- **A visitor through a tunnel or proxy on this computer.** Its last hop is a local process
  of the operator, such as ``cloudflared`` or ``tailscale serve``. Such a program names the
  visitor in a forwarding header and passes on the public name in ``Host``.
  ``is_addressed_locally`` accepts a request only without the first and with a local name in
  the second. A tunnel that forwards bare TCP leaves no such trace, which is why a server
  behind any tunnel has to run in remote-access mode.

A process that cannot be identified is not trusted. It can still sign in. On a system
without ``/proc`` there is no sandbox either, so every local process is accepted there.
"""

import ipaddress
import os
import socket
import struct
from pathlib import Path

from websockets.datastructures import Headers

from .owner import is_loopback_host

PROC = Path("/proc")
_SOCKET_TABLES = ("net/tcp", "net/tcp6")
_IPV4_MAPPED_PREFIX = "::ffff:"
_FORWARDING_HEADERS = (
    "Forwarded",
    "Via",
    "X-Forwarded-For",
    "X-Forwarded-Host",
    "X-Forwarded-Proto",
    "X-Real-IP",
    "CF-Connecting-IP",
    "CF-Ray",
    "Tailscale-User-Login",
)

Address = tuple[str, int]


def origin_is_allowed(origin: str | None, allowed_origins: frozenset[str]) -> bool:
    """Return whether a request with this ``Origin`` header may open a connection."""
    return origin is None or origin.rstrip("/").lower() in allowed_origins


def is_addressed_locally(headers: Headers) -> bool:
    """Return whether a request was made to this computer itself, not passed on by a proxy."""
    hosts = headers.get_all("Host")
    return (
        not any(name in headers for name in _FORWARDING_HEADERS)
        and len(hosts) == 1
        and _names_this_computer(hosts[0])
    )


def _names_this_computer(host_header: str) -> bool:
    """Return whether a ``Host`` value, with or without a port, is a name of this computer."""
    host = host_header.strip().lower()
    if host.startswith("["):
        host = host[1:].partition("]")[0]
    else:
        host = host.partition(":")[0]
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return is_loopback_host(host)
    # A client can be pointed at the address that a server on every interface listens on.
    return address.is_loopback or address.is_unspecified


def is_operator_process(client: Address, server: Address, proc: Path = PROC) -> bool:
    """Return whether the operator's own, unsandboxed process holds the *client* socket.

    ``client`` and ``server`` are the two ends of an accepted connection. A socket can be
    shared by several processes; every one of them has to qualify.
    """
    if not (proc / "self" / "ns" / "pid").exists():
        return True
    socket_owner = _find_socket(client, server, proc)
    if socket_owner is None or socket_owner[0] != os.getuid():
        return False
    own_namespace = _process_namespace(proc / "self")
    holder_namespaces = [
        _process_namespace(process) for process in _processes_holding(socket_owner[1], proc)
    ]
    return bool(holder_namespaces) and all(
        namespace is not None and namespace == own_namespace for namespace in holder_namespaces
    )


def _find_socket(client: Address, server: Address, proc: Path) -> tuple[int, str] | None:
    """Return the user id and inode of the connection's client end, or ``None``."""
    wanted = {
        (_table_address(client, mapped), _table_address(server, mapped)) for mapped in (False, True)
    }
    for table in _SOCKET_TABLES:
        try:
            lines = (proc / "self" / table).read_text(encoding="ascii").splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            fields = line.split()
            if (fields[1], fields[2]) in wanted and fields[9] != "0":
                return int(fields[7]), fields[9]
    return None


def _table_address(address: Address, mapped: bool) -> str:
    """Return *address* the way the kernel's socket tables write it.

    ``mapped`` writes an IPv4 address in the form a dual-stack IPv6 socket reports.
    """
    host, port = address[0].partition("%")[0], address[1]
    host = host.removeprefix(_IPV4_MAPPED_PREFIX)
    if ":" in host:
        packed = socket.inet_pton(socket.AF_INET6, host)
    elif mapped:
        packed = socket.inet_pton(socket.AF_INET6, _IPV4_MAPPED_PREFIX + host)
    else:
        packed = socket.inet_pton(socket.AF_INET, host)
    words = struct.unpack(f"={len(packed) // 4}I", packed)
    return "".join(f"{word:08X}" for word in words) + f":{port:04X}"


def _processes_holding(inode: str, proc: Path) -> list[Path]:
    """Return the readable processes that have the socket *inode* open."""
    link = f"socket:[{inode}]"
    holders = []
    for process in proc.iterdir():
        if process.name.isdigit() and _has_open_file(process, link):
            holders.append(process)
    return holders


def _has_open_file(process: Path, link: str) -> bool:
    try:
        return any(_read_link(descriptor) == link for descriptor in (process / "fd").iterdir())
    except OSError:
        return False


def _process_namespace(process: Path) -> str | None:
    return _read_link(process / "ns" / "pid")


def _read_link(path: Path) -> str | None:
    try:
        return os.readlink(path)
    except OSError:
        return None
