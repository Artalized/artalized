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

"""The files that a package index lists for the platform.

Reads the project page of a simple index, as JSON (PEP 691) or HTML (PEP 503). The update check
and scripts/release-platform-manifest.py both use it, so the server and the manifest agree about
which versions exist.
"""

import json
from dataclasses import dataclass, field
from html.parser import HTMLParser
from urllib.parse import unquote, urldefrag, urljoin, urlsplit, urlunsplit

from packaging.tags import Tag
from packaging.utils import (
    InvalidSdistFilename,
    InvalidWheelFilename,
    canonicalize_name,
    parse_sdist_filename,
    parse_wheel_filename,
)
from packaging.version import InvalidVersion, Version

from artalized_pipeline.platform_version import PLATFORM_DISTRIBUTION
from artalized_pipeline.update_http import FetchedPage, UpdateFetchError, fetch, redact_index_url

__all__ = ["IndexFile", "read_index_files"]

_ACCEPT = (
    "application/vnd.pypi.simple.v1+json, "
    "application/vnd.pypi.simple.v1+html;q=0.2, text/html;q=0.1"
)
_MAX_PAGE_BYTES = 16 * 1024 * 1024
_SHA256_FRAGMENT = "sha256="


@dataclass(frozen=True)
class IndexFile:
    """One wheel or sdist of the platform. `url` may carry credentials, as that of the index."""

    filename: str
    version: Version
    #: What the wheel runs on; None for an sdist.
    tags: frozenset[Tag] | None
    url: str = field(repr=False)
    sha256: str | None
    requires_python: str | None
    yanked: bool


@dataclass(frozen=True)
class _Link:
    """A file as the page lists it, before its name is read."""

    filename: str
    url: str
    sha256: str | None
    requires_python: str | None
    yanked: bool


def read_index_files(index_url: str, *, timeout_seconds: float) -> list[IndexFile]:
    """The platform's files on the index at `index_url`; files with another name are left out.

    Raises UpdateFetchError when the page cannot be fetched or read; its `status` is 404 when the
    index does not know the package.
    """
    parts = urlsplit(index_url)
    path = f"{parts.path.rstrip('/')}/{PLATFORM_DISTRIBUTION}/"
    page_url = urlunsplit(parts._replace(path=path))
    page = fetch(
        page_url, timeout_seconds=timeout_seconds, max_bytes=_MAX_PAGE_BYTES, accept=_ACCEPT
    )
    try:
        links = _parse_page(page, page_url)
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        raise UpdateFetchError(
            f"{redact_index_url(index_url)} gave an answer that cannot be read"
        ) from None
    files = (_platform_file(link) for link in links)
    return [file for file in files if file is not None]


def _parse_page(page: FetchedPage, page_url: str) -> list[_Link]:
    text = page.body.decode("utf-8")
    if page.media_type.endswith("json"):
        links = _parse_json(text, page_url)
    else:
        parser = _AnchorParser(page_url)
        parser.feed(text)
        parser.close()
        links = parser.links
    return links


def _parse_json(text: str, page_url: str) -> list[_Link]:
    return [
        _Link(
            filename=entry["filename"],
            url=urljoin(page_url, entry["url"]),
            sha256=entry.get("hashes", {}).get("sha256"),
            requires_python=entry.get("requires-python"),
            # `yanked` is false, true or the reason, and an empty reason still yanks the file.
            yanked=entry.get("yanked", False) is not False,
        )
        for entry in json.loads(text)["files"]
    ]


class _AnchorParser(HTMLParser):
    """Collects the file links of an HTML project page."""

    def __init__(self, page_url: str) -> None:
        super().__init__()
        self._page_url = page_url
        self.links: list[_Link] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        reference = attributes.get("href")
        if tag == "a" and reference:
            url, fragment = urldefrag(urljoin(self._page_url, reference))
            has_digest = fragment.startswith(_SHA256_FRAGMENT)
            self.links.append(
                _Link(
                    filename=unquote(urlsplit(url).path.rsplit("/", 1)[-1]),
                    url=url,
                    sha256=fragment.removeprefix(_SHA256_FRAGMENT) if has_digest else None,
                    requires_python=attributes.get("data-requires-python"),
                    yanked="data-yanked" in attributes,
                )
            )


def _platform_file(link: _Link) -> IndexFile | None:
    """The file with its version, or None when it is not a wheel or sdist of the platform."""
    tags: frozenset[Tag] | None = None
    try:
        if link.filename.endswith(".whl"):
            name, version, _build, tags = parse_wheel_filename(link.filename)
        else:
            name, version = parse_sdist_filename(link.filename)
    except (InvalidWheelFilename, InvalidSdistFilename, InvalidVersion):
        return None
    if name != canonicalize_name(PLATFORM_DISTRIBUTION):
        return None
    return IndexFile(
        filename=link.filename,
        version=version,
        tags=tags,
        url=link.url,
        sha256=link.sha256,
        requires_python=link.requires_python,
        yanked=link.yanked,
    )
