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

"""Test double for ``cloudflared`` (REQ-PLATFORM-050).

Accepts the CLI shapes the server's tunnel supervisor uses, runs a real TCP
forwarding proxy to the ``--url`` origin, and prints cloudflared-like log lines on
stderr. Env knobs: FAKE_CLOUDFLARED_STATE_DIR (pid / argv.json / proxy_port /
starts.log), FAKE_CLOUDFLARED_EXIT_AFTER (crash after N seconds),
FAKE_CLOUDFLARED_SLUG (fixed quick-tunnel hostname slug).
"""

import asyncio
import json
import os
import signal
import sys
from pathlib import Path
from urllib.parse import urlparse

USAGE = (
    "usage: cloudflared tunnel --no-autoupdate [--url URL] "
    "| tunnel --no-autoupdate run --url URL [--credentials-file F] NAME"
)


def parse_argv(argv):
    """Return (quick, origin_url, name) or None when the shape is unsupported."""
    if len(argv) < 2 or argv[0] != "tunnel" or argv[1] != "--no-autoupdate":
        return None
    rest = argv[2:]
    quick = not (rest and rest[0] == "run")
    if not quick:
        rest = rest[1:]
    origin = None
    name = None
    index = 0
    while index < len(rest):
        token = rest[index]
        if token in ("--url", "--credentials-file") and index + 1 < len(rest):
            if token == "--url":
                origin = rest[index + 1]
            index += 2
        elif token.startswith("--"):
            return None
        else:
            name = token
            index += 1
    if origin is None or (not quick and name is None):
        return None
    return quick, origin, name


async def _pipe(reader, writer):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except (ConnectionError, OSError):
        pass
    finally:
        writer.close()


def _make_handler(target_host, target_port):
    async def handle(client_reader, client_writer):
        try:
            server_reader, server_writer = await asyncio.open_connection(target_host, target_port)
        except OSError:
            client_writer.close()
            return
        await asyncio.gather(
            _pipe(client_reader, server_writer), _pipe(server_reader, client_writer)
        )

    return handle


async def _serve(quick, origin, state_dir):
    parsed = urlparse(origin)
    proxy = await asyncio.start_server(
        _make_handler(parsed.hostname or "127.0.0.1", parsed.port or 80), "127.0.0.1", 0
    )
    proxy_port = proxy.sockets[0].getsockname()[1]
    if state_dir is not None:
        (state_dir / "proxy_port").write_text(str(proxy_port))
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)
    if quick:
        slug = os.environ.get("FAKE_CLOUDFLARED_SLUG") or f"fake-{os.getpid()}"
        host = f"{slug}.trycloudflare.com"
        print("INF +--------------------------------------------------+", file=sys.stderr)
        print(f"INF |  https://{host}  |", file=sys.stderr)
        print("INF +--------------------------------------------------+", file=sys.stderr)
    print("INF Registered tunnel connection connIndex=0 location=fake", file=sys.stderr, flush=True)
    exit_after = os.environ.get("FAKE_CLOUDFLARED_EXIT_AFTER")
    code = 0
    if exit_after:
        try:
            await asyncio.wait_for(stop.wait(), timeout=float(exit_after))
        except asyncio.TimeoutError:
            code = 1
    else:
        await stop.wait()
    proxy.close()
    await proxy.wait_closed()
    return code


def main():
    parsed = parse_argv(sys.argv[1:])
    if parsed is None:
        print(USAGE, file=sys.stderr)
        return 2
    quick, origin, _name = parsed
    state_dir = None
    if os.environ.get("FAKE_CLOUDFLARED_STATE_DIR"):
        state_dir = Path(os.environ["FAKE_CLOUDFLARED_STATE_DIR"])
        state_dir.mkdir(parents=True, exist_ok=True)
        (state_dir / "pid").write_text(str(os.getpid()))
        (state_dir / "argv.json").write_text(json.dumps(sys.argv[1:]))
        with (state_dir / "starts.log").open("a") as starts:
            starts.write(f"{os.getpid()}\n")
    return asyncio.run(_serve(quick, origin, state_dir))


if __name__ == "__main__":
    sys.exit(main())
