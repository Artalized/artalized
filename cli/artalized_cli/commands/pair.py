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

"""One-shot handler for ``artalized pair``: render the server address as a QR code.

The QR encodes the address only (see `pairing.pairing_payload_for`); it never reads
or prints the session token.
"""

import sys
from argparse import Namespace

import segno

from ..config import Config
from ..pairing import is_loopback, pairing_payload_for
from . import EXIT_INPUT, EXIT_OK


def run(args: Namespace, config: Config | None) -> int:
    source_url = args.url or (config.server_url if config is not None else None)
    if source_url is None:
        print("error: no server URL to pair; pass --url URL", file=sys.stderr)
        return EXIT_INPUT
    try:
        payload = pairing_payload_for(source_url)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_INPUT

    segno.make(payload, error="m").terminal(out=sys.stdout, compact=True)
    print(f"Server URL: {payload}")
    if is_loopback(payload):
        print(
            "warning: this is a loopback address; another device cannot reach it. "
            "Re-run with --url <LAN or tunnel URL> (see doc/remote-access.md).",
            file=sys.stderr,
        )
    return EXIT_OK
