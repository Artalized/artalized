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

"""Read the declaration that a released pack publishes beside its archive.

Every release of a pack such as git-ops attaches ``<pack>-<version>.declaration.json``: the
``packs`` entry with the archive's address, digest and signature. ``artalized pack add`` accepts its
HTTPS address or a local copy in place of a catalog name. Reading it decides nothing about trust:
the server applies the same digest, signature and version gates as to a hand-written entry.
"""

import json
import urllib.error
import urllib.request
from pathlib import Path

from artalized_cli.catalog_client import CatalogError

_REQUEST_TIMEOUT_SECONDS = 10.0
_MAX_DECLARATION_BYTES = 64 * 1024
_ORIGIN_KINDS = (("origin", "sha256"), ("git", "ref"))


class InvalidDeclarationError(CatalogError):
    code = "invalid_declaration"


class DeclarationUnreachableError(CatalogError):
    code = "declaration_unreachable"


def names_declaration(spec: str) -> bool:
    """Whether the argument of ``pack add`` is a declaration file instead of a catalog name."""
    return "://" in spec or spec.endswith(".json")


def read_declaration(location: str) -> dict:
    """Return the ``packs`` entry at *location*, an ``https://`` address or a path.

    Raises:
        DeclarationUnreachableError: The file cannot be fetched or read.
        InvalidDeclarationError: The address is not HTTPS or the file is not a pack declaration.
    """
    raw = _fetch(location) if "://" in location else _read_file(location)
    if len(raw) > _MAX_DECLARATION_BYTES:
        raise InvalidDeclarationError(f"{location} is too large to be a pack declaration")
    try:
        entry = json.loads(raw)
    except ValueError as exc:
        raise InvalidDeclarationError(f"{location} is not valid JSON: {exc}") from exc
    if not _is_pack_entry(entry):
        raise InvalidDeclarationError(
            f"{location} is not a pack declaration: it needs a 'name' and either 'origin' with "
            "'sha256' or 'git' with 'ref'"
        )
    return entry


def _is_pack_entry(entry: object) -> bool:
    return (
        isinstance(entry, dict)
        and _is_text(entry.get("name"))
        and any(_is_text(entry.get(a)) and _is_text(entry.get(b)) for a, b in _ORIGIN_KINDS)
    )


def _is_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _read_file(location: str) -> bytes:
    try:
        with Path(location).expanduser().open("rb") as file:
            return file.read(_MAX_DECLARATION_BYTES + 1)
    except OSError as exc:
        raise DeclarationUnreachableError(f"could not read {location}: {exc.strerror}") from exc


def _fetch(location: str) -> bytes:
    _require_https(location, location)
    try:
        with urllib.request.urlopen(location, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            _require_https(response.geturl(), location)
            return response.read(_MAX_DECLARATION_BYTES + 1)
    except urllib.error.HTTPError as exc:
        raise DeclarationUnreachableError(f"{location} answered HTTP {exc.code}") from exc
    except OSError as exc:
        reason = getattr(exc, "reason", exc)
        raise DeclarationUnreachableError(f"{location} could not be reached: {reason}") from exc


def _require_https(address: str, location: str) -> None:
    if not address.lower().startswith("https://"):
        raise InvalidDeclarationError(f"{location} is not served over HTTPS")
