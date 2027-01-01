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

"""Starts the Artalized server for a tunnel demo or test, without a Google sign-in.

``artalized-server`` refuses ``--dev-identities`` together with ``--remote-access``: anyone on
the internet could present an identity whose token is known. This starter is for a run on your
own computer that lasts seconds. It replaces the Google check by the identities in the file named
by ``TUNNEL_DEMO_IDENTITIES``; the caller writes that file with tokens that nobody else knows.
Every argument goes to the server unchanged.
"""

import os
from pathlib import Path

from artalized_server import __main__ as server
from artalized_server.auth import load_dev_identities

IDENTITIES_VARIABLE = "TUNNEL_DEMO_IDENTITIES"


def main() -> None:
    identities = load_dev_identities(Path(os.environ[IDENTITIES_VARIABLE]))
    server.GoogleTokenVerifier = lambda _client_ids: identities
    server.main()


if __name__ == "__main__":
    main()
