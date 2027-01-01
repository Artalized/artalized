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

"""A loopback site for the update-check tests: a package index and a signed platform manifest."""

import base64
import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from artalized_pipeline.publisher_signing import generate_keypair, sign_statement

JSON_INDEX = "application/vnd.pypi.simple.v1+json"
MANIFEST_PATH = "/downloads/platform/latest.json"


@dataclass
class UpdateSite:
    """Answers `pages` by path (without query) and records every request it receives."""

    base_url: str = ""
    #: path -> (status, headers, body)
    pages: dict[str, tuple[int, dict[str, str], bytes]] = field(default_factory=dict)
    #: (path with query, Authorization header or None)
    requests: list[tuple[str, str | None]] = field(default_factory=list)

    @property
    def manifest_url(self) -> str:
        return self.base_url + MANIFEST_PATH

    def requested_paths(self) -> list[str]:
        return [path for path, _authorization in self.requests]

    def serve(self, path: str, body: bytes, content_type: str = "text/html") -> None:
        self.pages[path] = (200, {"Content-Type": content_type}, body)

    def serve_status(self, path: str, status: int, **headers: str) -> None:
        self.pages[path] = (status, headers, b"")

    def serve_json_index(self, prefix: str, files: list[dict]) -> str:
        """Serve the artalized project page below `prefix`; returns the index URL."""
        page = {"meta": {"api-version": "1.1"}, "name": "artalized", "files": files}
        self.serve(f"{prefix}/artalized/", json.dumps(page).encode(), JSON_INDEX)
        return f"{self.base_url}{prefix}/"

    def serve_manifest(self, private_key: str, body: bytes | None = None) -> None:
        content = body if body is not None else manifest_body()
        self.serve(MANIFEST_PATH, content, "application/json")
        signature = sign_statement(private_key, content) + "\n"
        self.serve(MANIFEST_PATH + ".sig", signature.encode(), "text/plain")


def manifest_body(versions: dict[str, int] | None = None, **overrides: object) -> bytes:
    majors = versions if versions is not None else {"0.1.0": 1, "0.2.0": 2}
    manifest = {
        "schema": 1,
        "package": "artalized",
        "published_at": "2026-12-24T10:00:00Z",
        "latest": list(majors)[-1],
        "versions": [
            {"version": version, "public_api_version": f"{major}.0.0", "public_api_major": major}
            for version, major in majors.items()
        ],
        "added_later": True,
        **overrides,
    }
    return json.dumps(manifest).encode()


def wheel(version: str, **fields: object) -> dict:
    name = f"artalized-{version}-py3-none-any.whl"
    return {"filename": name, "url": f"/files/{name}", "hashes": {}, **fields}


def key_pair() -> tuple[str, str]:
    """(private key, public key), both base64 as the platform manifest code takes them."""
    private_key, public_key = generate_keypair()
    encoded = public_key.removeprefix("ed25519:")
    assert len(base64.b64decode(encoded)) == 32
    return private_key, encoded


@contextmanager
def update_site() -> Iterator[UpdateSite]:
    site = UpdateSite()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            site.requests.append((self.path, self.headers.get("Authorization")))
            status, headers, body = site.pages.get(self.path.split("?")[0], (404, {}, b""))
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            """Keep the test output free of access lines."""

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    site.base_url = f"http://127.0.0.1:{server.server_address[1]}"
    thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
    thread.start()
    try:
        yield site
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
