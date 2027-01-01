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

"""A website and a sandboxed step reach the server over loopback, and are not its owner."""

import shutil
import socket
import subprocess
import sys

import pytest
from websockets.datastructures import Headers

from artalized_server.connection_trust import (
    _table_address,
    is_addressed_locally,
    is_operator_process,
    origin_is_allowed,
)

_WEBSITE = "https://evil.example"

_CONNECT_AND_WAIT = """
import socket, sys
connection = socket.create_connection((sys.argv[1], int(sys.argv[2])))
print(connection.getsockname()[1], flush=True)
sys.stdin.read()
"""


@pytest.mark.parametrize(
    ("origin", "expected"),
    [
        (None, True),
        ("https://app.example.com", True),
        ("https://APP.example.com/", True),
        (_WEBSITE, False),
        ("null", False),
        ("", False),
        ("http://127.0.0.1:3000", False),
    ],
)
def test_only_listed_origins_are_allowed(origin, expected):
    assert origin_is_allowed(origin, frozenset({"https://app.example.com"})) is expected


@pytest.mark.parametrize(
    ("family", "host"), [(socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")]
)
def test_a_process_of_the_operator_is_recognised(family, host):
    try:
        listener = socket.create_server((host, 0), family=family)
    except OSError:
        pytest.skip(f"this machine has no {host}")
    with (
        listener,
        socket.create_connection(listener.getsockname()[:2]) as client,
        listener.accept()[0] as accepted,
    ):
        assert is_operator_process(client.getsockname()[:2], accepted.getsockname()[:2])


@pytest.mark.parametrize(
    ("host", "mapped", "expected"),
    [
        ("127.0.0.1", False, "0100007F:223D"),
        ("127.0.0.1", True, "0000000000000000FFFF00000100007F:223D"),
        ("::ffff:127.0.0.1", True, "0000000000000000FFFF00000100007F:223D"),
        ("::1", False, "00000000000000000000000001000000:223D"),
    ],
)
@pytest.mark.skipif(sys.byteorder == "big", reason="the expected values are little-endian")
def test_addresses_are_written_like_the_kernel_writes_them(host, mapped, expected):
    assert _table_address((host, 8765), mapped) == expected


def test_a_connection_that_no_process_holds_is_not_trusted():
    assert not is_operator_process(("127.0.0.1", 1), ("127.0.0.1", 2))


def _bubblewrap_available() -> bool:
    bubblewrap = shutil.which("bwrap")
    return (
        bubblewrap is not None
        and subprocess.run(
            [bubblewrap, "--ro-bind", "/", "/", "--unshare-user", "--unshare-pid", "true"],
            capture_output=True,
            check=False,
        ).returncode
        == 0
    )


@pytest.mark.skipif(not _bubblewrap_available(), reason="bubblewrap does not work here")
def test_a_sandboxed_process_with_the_host_network_is_not_trusted():
    with socket.create_server(("127.0.0.1", 0)) as listener:
        host, port = listener.getsockname()
        sandbox = ["bwrap", "--ro-bind", "/", "/", "--proc", "/proc", "--dev", "/dev"]
        sandbox += ["--unshare-user", "--unshare-pid"]
        with subprocess.Popen(
            [*sandbox, sys.executable, "-c", _CONNECT_AND_WAIT, host, str(port)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,  # unread-pipe-ok: the child writes one line and waits
        ) as process:
            accepted, client = listener.accept()
            with accepted:
                assert process.stdout.readline().strip() == str(client[1]).encode()
                assert not is_operator_process(client, (host, port))
            process.stdin.close()


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("localhost:8765", True),
        ("LOCALHOST", True),
        ("127.0.0.1:8765", True),
        ("127.0.0.53", True),
        ("[::1]:8765", True),
        ("0.0.0.0:8765", True),
        ("artalized.example.com", False),
        ("laptop.tailnet.ts.net:443", False),
        ("192.168.1.20:8765", False),
        ("localhost.evil.example", False),
        ("127.0.0.1.evil.example:8765", False),
        ("localhost@evil.example", False),
        ("", False),
    ],
)
def test_only_names_of_this_computer_are_local(host, expected):
    assert is_addressed_locally(Headers(Host=host)) is expected


@pytest.mark.parametrize(
    "header", ["X-Forwarded-For", "x-forwarded-proto", "Forwarded", "CF-Connecting-IP", "Via"]
)
def test_a_request_that_a_proxy_passed_on_is_not_local(header):
    headers = Headers(Host="localhost:8765")
    headers[header] = "203.0.113.7"
    assert not is_addressed_locally(headers)


def test_a_request_without_one_clear_host_is_not_local():
    twice = Headers([("Host", "localhost"), ("Host", "artalized.example.com")])
    assert not is_addressed_locally(Headers())
    assert not is_addressed_locally(twice)
