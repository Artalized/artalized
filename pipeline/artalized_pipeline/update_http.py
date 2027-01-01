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

"""Small, bounded HTTP reads for the update check, and the one way an index URL is shown.

A package index URL can carry credentials, as user info or in its query. Nothing in this module
puts a requested URL, or the text of a library exception that may quote one, into an error: every
message names the URL as `redact_index_url` returns it.
"""

import base64
import http.client
import ssl
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import IO
from urllib.parse import SplitResult, unquote, urlsplit, urlunsplit

__all__ = ["FetchedPage", "UpdateFetchError", "fetch", "redact_index_url"]

_USER_AGENT = "artalized-update-check"
_UNREADABLE_URL = "<unreadable URL>"
_CHUNK_BYTES = 64 * 1024


class UpdateFetchError(Exception):
    """A page could not be read. The message is safe to show; `status` is the HTTP status."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class FetchedPage:
    """The body of a page and its media type, without parameters."""

    body: bytes
    media_type: str


def redact_index_url(url: str) -> str:
    """`url` without its user info, query and fragment, for a message, a log line or a command."""
    try:
        parts = urlsplit(url)
        host = _host_and_port(parts)
    except ValueError:
        return _UNREADABLE_URL
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def fetch(url: str, *, timeout_seconds: float, max_bytes: int, accept: str = "*/*") -> FetchedPage:
    """Read `url` within `timeout_seconds` in total and `max_bytes`, else raise UpdateFetchError.

    User info in the URL is sent as basic authentication, and only to the host it was given for.
    """
    shown_url = redact_index_url(url)
    deadline = time.monotonic() + timeout_seconds
    try:
        opener = urllib.request.build_opener(_SafeRedirectHandler)
        with opener.open(_request(url, accept), timeout=timeout_seconds) as response:
            body = _read_bounded(response, shown_url, deadline, max_bytes)
            media_type = response.headers.get_content_type()
    except urllib.error.HTTPError as error:
        error.close()
        raise UpdateFetchError(f"{shown_url} answered HTTP {error.code}", error.code) from None
    except (OSError, http.client.HTTPException, ValueError) as error:
        raise UpdateFetchError(f"{shown_url} could not be read: {_cause(error)}") from None
    return FetchedPage(body, media_type)


def _host_and_port(parts: SplitResult) -> str:
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    return host if parts.port is None else f"{host}:{parts.port}"


def _request(url: str, accept: str) -> urllib.request.Request:
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise UpdateFetchError(f"{redact_index_url(url)} is not an http or https URL")
    bare_url = urlunsplit((parts.scheme, _host_and_port(parts), parts.path, parts.query, ""))
    request = urllib.request.Request(
        bare_url, headers={"User-Agent": _USER_AGENT, "Accept": accept, "Cache-Control": "no-cache"}
    )
    if parts.username is not None:
        user_info = f"{unquote(parts.username)}:{unquote(parts.password or '')}"
        encoded = base64.b64encode(user_info.encode()).decode("ascii")
        request.add_unredirected_header("Authorization", f"Basic {encoded}")
    return request


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Keeps credentials on the host they were given for and never leaves https for http."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: http.client.HTTPMessage,
        newurl: str,
    ) -> urllib.request.Request | None:
        source, target = urlsplit(req.full_url), urlsplit(newurl)
        if source.scheme == "https" and target.scheme != "https":
            raise UpdateFetchError(
                f"{redact_index_url(req.full_url)} redirects to an address without https"
            )
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        authorization = req.unredirected_hdrs.get("Authorization")
        same_origin = (source.scheme, source.netloc) == (target.scheme, target.netloc)
        if redirected is not None and authorization is not None and same_origin:
            redirected.add_unredirected_header("Authorization", authorization)
        return redirected


def _read_bounded(
    response: http.client.HTTPResponse, shown_url: str, deadline: float, max_bytes: int
) -> bytes:
    body = bytearray()
    while chunk := response.read1(_CHUNK_BYTES):
        body += chunk
        if len(body) > max_bytes:
            raise UpdateFetchError(f"{shown_url} answered more than {max_bytes} bytes")
        if time.monotonic() > deadline:
            raise UpdateFetchError(f"{shown_url} did not answer in time")
    return bytes(body)


def _cause(error: Exception) -> str:
    """Why a request failed, without the exception's own text, which may quote the URL."""
    reason = error.reason if isinstance(error, urllib.error.URLError) else error
    if isinstance(reason, TimeoutError):
        cause = "timed out"
    elif isinstance(reason, ssl.SSLCertVerificationError):
        cause = f"certificate not accepted ({reason.verify_message})"
    elif isinstance(reason, OSError) and reason.strerror:
        cause = reason.strerror
    else:
        cause = type(reason).__name__
    return cause
