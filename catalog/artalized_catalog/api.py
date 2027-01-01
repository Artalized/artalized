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

"""The catalog's HTTP surface: registration, submission, search, and lookup.

Every route below returns JSON metadata and nothing else -- there is no route
that streams a file or proxies an origin. That is what keeps AC-003 ('the
catalog never serves the artifact bytes') true structurally: this module holds
no code path capable of reading pack or add-on bytes at all, so there is
nothing here that *could* be misconfigured into serving them.

Built on the standard library's `http.server` rather than a web framework: the
catalog's whole surface is five small routes with no templating, sessions, or
streaming needs, so a dependency-free router keeps the component trivially
buildable and testable in isolation (Independent Testability), matching the
platform's own preference for the smallest tool that does the job.
"""

import json
import re
import secrets
from collections.abc import Callable
from email.message import Message
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .entries import EntryValidationError, parse_report, parse_submission
from .store import (
    AuthenticationError,
    CatalogStore,
    ConfusableNameError,
    EntryNotFoundError,
    PublisherNotFoundError,
    PublisherRegistrationError,
)

_ENTRY_ID_ROUTE = re.compile(r"^/v1/entries/(?P<entry_id>[^/]+)$")
_ENTRY_DOWNLOADS_ROUTE = re.compile(r"^/v1/entries/(?P<entry_id>[^/]+)/downloads$")
_ENTRY_REPORTS_ROUTE = re.compile(r"^/v1/entries/(?P<entry_id>[^/]+)/reports$")
_ENTRY_SUSPEND_ROUTE = re.compile(r"^/v1/entries/(?P<entry_id>[^/]+)/suspend$")
_ENTRY_REMOVE_ROUTE = re.compile(r"^/v1/entries/(?P<entry_id>[^/]+)/remove$")
_PUBLISHER_RESET_TOKEN_ROUTE = re.compile(r"^/v1/publishers/(?P<publisher_id>[^/]+)/reset-token$")

_MAX_BODY_BYTES = 64 * 1024


class ApiError(Exception):
    """A request-handling failure carrying the HTTP status it maps to."""

    def __init__(self, status: HTTPStatus, code: str, message: str, field: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.field = field


def _bearer_token(headers: Message) -> str:
    header = headers.get("Authorization", "")
    if not header.startswith("Bearer "):
        raise ApiError(
            HTTPStatus.UNAUTHORIZED,
            "missing_bearer_token",
            "submission requires 'Authorization: Bearer <publisher-token>'",
        )
    return header[len("Bearer ") :].strip()


def _authenticate(store: CatalogStore, headers: Message) -> tuple[str, str]:
    token = _bearer_token(headers)
    try:
        return store.authenticate(token)
    except AuthenticationError as exc:
        raise ApiError(HTTPStatus.UNAUTHORIZED, "invalid_token", str(exc)) from exc


def _authenticate_moderator(moderator_token: str | None, headers: Message) -> None:
    """Gate a moderation action (suspend/remove/reports/token-reset) on the operator's secret.

    The moderator token is a single per-deployment shared secret the operator
    supplies when starting `artalized-catalog serve` -- matching the spec's
    recorded default that moderation authority is delegated to whoever
    operates the deployment, not centralized in a platform account system.
    When the operator has not configured one, moderation fails closed rather
    than accepting any bearer or none at all.
    """
    if moderator_token is None:
        raise ApiError(
            HTTPStatus.SERVICE_UNAVAILABLE,
            "moderation_not_configured",
            "this catalog deployment has no moderator token configured; moderation "
            "actions are unavailable until the operator sets one (see 'artalized-catalog "
            "serve --moderator-token')",
        )
    presented = _bearer_token(headers)
    if not secrets.compare_digest(presented, moderator_token):
        raise ApiError(
            HTTPStatus.UNAUTHORIZED, "invalid_moderator_token", "moderator token does not match"
        )


def _handle_register_publisher(store: CatalogStore, body: dict) -> tuple[HTTPStatus, dict]:
    try:
        publisher_id, token = store.register_publisher(
            name=body.get("name"), email=body.get("email")
        )
    except PublisherRegistrationError as exc:
        raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_registration", str(exc)) from exc
    return HTTPStatus.CREATED, {
        "publisher_id": publisher_id,
        "token": token,
        "note": "the token is shown once and is not recoverable; store it now",
    }


def _handle_submit_entry(store: CatalogStore, headers: Message, body: dict) -> tuple[HTTPStatus, dict]:
    publisher_id, publisher_name = _authenticate(store, headers)
    try:
        submission = parse_submission(body)
    except EntryValidationError as exc:
        raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_submission", str(exc), exc.field) from exc
    try:
        entry = store.upsert_entry(publisher_id, publisher_name, submission)
    except ConfusableNameError as exc:
        raise ApiError(HTTPStatus.CONFLICT, "confusable_name", str(exc), "name") from exc
    return HTTPStatus.OK, entry.as_wire()


def _handle_report_entry(store: CatalogStore, entry_id: str, body: dict) -> tuple[HTTPStatus, dict]:
    try:
        submission = parse_report(body)
    except EntryValidationError as exc:
        raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_report", str(exc), exc.field) from exc
    try:
        report = store.create_report(entry_id, submission.reporter, submission.reason)
    except EntryNotFoundError as exc:
        raise ApiError(HTTPStatus.NOT_FOUND, "entry_not_found", str(exc)) from exc
    return HTTPStatus.CREATED, report.as_wire()


def _handle_list_reports(
    store: CatalogStore, moderator_token: str | None, headers: Message, query_params: dict
) -> tuple[HTTPStatus, dict]:
    _authenticate_moderator(moderator_token, headers)
    entry_id = query_params.get("entry_id", [None])[0]
    reports = store.list_reports(entry_id)
    return HTTPStatus.OK, {"reports": [report.as_wire() for report in reports]}


def _handle_suspend_entry(
    store: CatalogStore, moderator_token: str | None, headers: Message, entry_id: str
) -> tuple[HTTPStatus, dict]:
    _authenticate_moderator(moderator_token, headers)
    try:
        entry = store.suspend_entry(entry_id)
    except EntryNotFoundError as exc:
        raise ApiError(HTTPStatus.NOT_FOUND, "entry_not_found", str(exc)) from exc
    return HTTPStatus.OK, entry.as_wire()


def _handle_remove_entry(
    store: CatalogStore, moderator_token: str | None, headers: Message, entry_id: str
) -> tuple[HTTPStatus, dict]:
    _authenticate_moderator(moderator_token, headers)
    try:
        entry = store.remove_entry(entry_id)
    except EntryNotFoundError as exc:
        raise ApiError(HTTPStatus.NOT_FOUND, "entry_not_found", str(exc)) from exc
    return HTTPStatus.OK, entry.as_wire()


def _handle_reset_publisher_token(
    store: CatalogStore, moderator_token: str | None, headers: Message, publisher_id: str
) -> tuple[HTTPStatus, dict]:
    _authenticate_moderator(moderator_token, headers)
    try:
        new_token = store.reset_publisher_token(publisher_id)
    except PublisherNotFoundError as exc:
        raise ApiError(HTTPStatus.NOT_FOUND, "publisher_not_found", str(exc)) from exc
    return HTTPStatus.OK, {
        "publisher_id": publisher_id,
        "token": new_token,
        "note": "the token is shown once and is not recoverable; store it now",
    }


def _handle_search_entries(store: CatalogStore, query_params: dict) -> tuple[HTTPStatus, dict]:
    q = query_params.get("q", [None])[0]
    kind = query_params.get("kind", [None])[0]
    if kind is not None and kind not in ("pack", "addon"):
        raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_kind", "'kind' must be 'pack' or 'addon'")
    entries = store.search_entries(q, kind)
    return HTTPStatus.OK, {"entries": [entry.as_wire() for entry in entries]}


def _handle_get_entry(store: CatalogStore, entry_id: str) -> tuple[HTTPStatus, dict]:
    try:
        entry = store.get_entry(entry_id)
    except EntryNotFoundError as exc:
        raise ApiError(HTTPStatus.NOT_FOUND, "entry_not_found", str(exc)) from exc
    return HTTPStatus.OK, entry.as_wire()


def _handle_not_found(method: str, path: str) -> tuple[HTTPStatus, dict]:
    raise ApiError(HTTPStatus.NOT_FOUND, "not_found", f"no route for {method} {path}")


def _handle_record_download(store: CatalogStore, entry_id: str) -> tuple[HTTPStatus, dict]:
    try:
        entry = store.record_download(entry_id)
    except EntryNotFoundError as exc:
        raise ApiError(HTTPStatus.NOT_FOUND, "entry_not_found", str(exc)) from exc
    return HTTPStatus.OK, entry.as_wire()


def make_handler(
    store: CatalogStore, moderator_token: str | None = None
) -> type[BaseHTTPRequestHandler]:
    """Build a request handler class bound to *store* and an optional *moderator_token*.

    A closure-built class rather than passing the store on `self` because
    `http.server` instantiates the handler once per request with a fixed
    constructor signature it owns -- the class itself is the extension point.

    *moderator_token* gates suspend/remove/report-listing/publisher-token-reset
    (see `_authenticate_moderator`); leaving it unset (the default) disables
    those actions entirely rather than granting them to any caller.
    """

    class CatalogRequestHandler(BaseHTTPRequestHandler):
        server_version = "artalized-catalog/1"

        def log_message(self, format: str, *args) -> None:
            pass  # Quiet by default; operators wanting access logs run behind a proxy that logs.

        def _read_json_body(self) -> dict:
            declared_length = self.headers.get("Content-Length", "0")
            # A negative length would read until the caller hangs up, past the limit below.
            if not (declared_length.isascii() and declared_length.isdigit()):
                raise ApiError(
                    HTTPStatus.BAD_REQUEST,
                    "invalid_content_length",
                    "Content-Length must be a whole number of bytes",
                )
            length = int(declared_length)
            if length > _MAX_BODY_BYTES:
                raise ApiError(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    "body_too_large",
                    f"request body exceeds {_MAX_BODY_BYTES} bytes",
                )
            raw = self.rfile.read(length) if length else b""
            if not raw:
                return {}
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError as exc:
                raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_json", str(exc)) from exc
            if not isinstance(parsed, dict):
                raise ApiError(HTTPStatus.BAD_REQUEST, "invalid_json", "body must be a JSON object")
            return parsed

        def _write_json(self, status: HTTPStatus, payload: dict) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _dispatch(self, handler: Callable[[], tuple[HTTPStatus, dict]]) -> None:
            try:
                status, payload = handler()
            except ApiError as exc:
                self._write_json(
                    exc.status,
                    {"error": {"code": exc.code, "message": exc.message, "field": exc.field}},
                )
                return
            self._write_json(status, payload)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/v1/health":
                self._dispatch(lambda: (HTTPStatus.OK, {"status": "ok"}))
                return
            if parsed.path == "/v1/entries":
                params = parse_qs(parsed.query)
                self._dispatch(lambda: _handle_search_entries(store, params))
                return
            if parsed.path == "/v1/reports":
                params = parse_qs(parsed.query)
                self._dispatch(
                    lambda: _handle_list_reports(store, moderator_token, self.headers, params)
                )
                return
            match = _ENTRY_ID_ROUTE.match(parsed.path)
            if match:
                entry_id = match.group("entry_id")
                self._dispatch(lambda: _handle_get_entry(store, entry_id))
                return
            self._dispatch(lambda: _handle_not_found("GET", parsed.path))

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/v1/publishers":
                self._dispatch(lambda: _handle_register_publisher(store, self._read_json_body()))
                return
            if parsed.path == "/v1/entries":
                self._dispatch(
                    lambda: _handle_submit_entry(store, self.headers, self._read_json_body())
                )
                return
            match = _ENTRY_DOWNLOADS_ROUTE.match(parsed.path)
            if match:
                entry_id = match.group("entry_id")
                self._dispatch(lambda: _handle_record_download(store, entry_id))
                return
            match = _ENTRY_REPORTS_ROUTE.match(parsed.path)
            if match:
                entry_id = match.group("entry_id")
                self._dispatch(
                    lambda: _handle_report_entry(store, entry_id, self._read_json_body())
                )
                return
            match = _ENTRY_SUSPEND_ROUTE.match(parsed.path)
            if match:
                entry_id = match.group("entry_id")
                self._dispatch(
                    lambda: _handle_suspend_entry(store, moderator_token, self.headers, entry_id)
                )
                return
            match = _ENTRY_REMOVE_ROUTE.match(parsed.path)
            if match:
                entry_id = match.group("entry_id")
                self._dispatch(
                    lambda: _handle_remove_entry(store, moderator_token, self.headers, entry_id)
                )
                return
            match = _PUBLISHER_RESET_TOKEN_ROUTE.match(parsed.path)
            if match:
                publisher_id = match.group("publisher_id")
                self._dispatch(
                    lambda: _handle_reset_publisher_token(
                        store, moderator_token, self.headers, publisher_id
                    )
                )
                return
            self._dispatch(lambda: _handle_not_found("POST", parsed.path))

    return CatalogRequestHandler


def build_server(
    store: CatalogStore, host: str, port: int, moderator_token: str | None = None
) -> ThreadingHTTPServer:
    """Build a bound, not-yet-serving HTTP server for *store*.

    Kept separate from `serve_forever` so tests and the CLI can bind an
    ephemeral port (`port=0`) and read back the assigned one before calling
    `serve_forever` on it.
    """
    handler_cls = make_handler(store, moderator_token)
    return ThreadingHTTPServer((host, port), handler_cls)
