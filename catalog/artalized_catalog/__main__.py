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

"""`artalized-catalog serve` — run the marketplace catalog HTTP service.

The catalog is an independent, standalone service (see `artalized_catalog`
module docstring): it is never started by, or required by, `artalized-server`
or `artalized-engine`, and nothing in this process ever dials out to fetch a
pack or add-on artifact.
"""

import argparse
import os
from pathlib import Path

from .api import build_server
from .store import DEFAULT_DB_PATH, CatalogStore

_DEFAULT_HOST = "127.0.0.1"
_DEFAULT_PORT = 8790

# Falls back to this environment variable when --moderator-token is not passed,
# so an operator can configure moderation without the secret appearing in a
# shell history or process list (`ps`).
_MODERATOR_TOKEN_ENV_VAR = "ARTALIZED_CATALOG_MODERATOR_TOKEN"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Artalized marketplace catalog")
    subparsers = parser.add_subparsers(dest="command", required=True)

    serve = subparsers.add_parser("serve", help="Run the catalog HTTP service")
    serve.add_argument("--host", default=_DEFAULT_HOST, help=f"Bind address (default {_DEFAULT_HOST})")
    serve.add_argument("--port", type=int, default=_DEFAULT_PORT, help=f"Bind port (default {_DEFAULT_PORT})")
    serve.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB_PATH,
        help=f"SQLite catalog DB path (default {DEFAULT_DB_PATH})",
    )
    serve.add_argument(
        "--moderator-token",
        default=None,
        help="Shared secret authenticating moderation actions (suspend/remove entry, list "
        "reports, reset a publisher's token). Falls back to the "
        f"{_MODERATOR_TOKEN_ENV_VAR} environment variable. Moderation is disabled if "
        "neither is set -- this deployment then has no way to act on abuse reports "
        "(REQ-PLATFORM-038 AC-002/AC-005) until the operator sets one.",
    )
    return parser


def main() -> None:
    args = _build_parser().parse_args()
    if args.command == "serve":
        store = CatalogStore(args.db)
        moderator_token = args.moderator_token or os.environ.get(_MODERATOR_TOKEN_ENV_VAR)
        httpd = build_server(store, args.host, args.port, moderator_token)
        print(f"Artalized catalog running on http://{args.host}:{httpd.server_port}")
        print(f"Catalog DB: {args.db}")
        print("Moderation: enabled" if moderator_token else "Moderation: disabled (no moderator token configured)")
        try:
            httpd.serve_forever()
        finally:
            httpd.server_close()
            store.close()


if __name__ == "__main__":
    main()
