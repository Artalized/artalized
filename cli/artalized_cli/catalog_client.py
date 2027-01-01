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

"""Catalog lookup for ``artalized pack add`` (REQ-CLI-036).

The marketplace catalog stays discovery only: this module reads a pack's pinned
origin and digest out of it once, and the declaration written from that entry
carries them, so no later install ever consults the catalog. Nothing here
installs or writes anything.

Three concerns, each a small function so ``commands.pack`` stays orchestration:

* which catalog to ask -- the project layer overrides the per-user layer, which
  overrides the built-in default (:func:`resolve_catalog_url`);
* asking it -- an exact-name lookup over the catalog's substring search
  (:func:`fetch_pack_records`);
* choosing a record -- the pinned version, or the newest one whose supported
  platform range includes the running platform (:func:`select_pack_record`).
"""

import json
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from artalized_cli.config import validate_catalog_url
from artalized_pipeline.config_root import config_root
from artalized_pipeline.deploy import (
    ManifestCompatibilityError,
    PackVersionError,
    parse_pack_version,
    version_satisfies_range,
)

# The deployed catalog (REQ-PLATFORM-043). Overridable by ``[catalog] url`` in the
# per-user config and again by ``catalog.url`` in the workspace's project config.
DEFAULT_CATALOG_URL: str = "https://catalog.artalized.com"

_REQUEST_TIMEOUT_SECONDS: float = 10.0

# Orders an unversioned record below every versioned one.
_UNVERSIONED_ORDINAL: tuple[int, int, int] = (-1, -1, -1)


class CatalogError(Exception):
    """A catalog lookup that cannot produce a pack record to install.

    Carries a machine-readable ``code`` so the command layer prints the
    ``error[<code>]: <message>`` envelope the rest of the CLI uses.
    """

    code: str = "catalog_error"


class InvalidPackSpecError(CatalogError):
    code = "invalid_pack_spec"


class CatalogUnreachableError(CatalogError):
    code = "catalog_unreachable"


class PackNotListedError(CatalogError):
    code = "pack_not_listed"


class PackVersionNotListedError(CatalogError):
    code = "pack_version_not_listed"


class NoCompatibleVersionError(CatalogError):
    code = "no_compatible_version"


class PackSuspendedError(CatalogError):
    code = "pack_suspended"


def parse_pack_spec(spec: str) -> tuple[str, str | None]:
    """Split ``<name>`` or ``<name>@<version>`` into the name and an optional version."""
    name, separator, version = spec.partition("@")
    name = name.strip()
    version = version.strip()
    if not name or "@" in version or (separator and not version):
        raise InvalidPackSpecError(f"pack must be '<name>' or '<name>@<version>', got {spec!r}")
    return name, (version or None)


def read_project_catalog_url(workspace_root: Path) -> str | None:
    """Read ``catalog.url`` from ``config.json`` in the workspace's config root, if it sets one."""
    config_path = config_root(workspace_root) / "config.json"
    if not config_path.is_file():
        return None
    try:
        data = json.loads(config_path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise CatalogError(f"could not read {config_path}: {exc}") from exc
    catalog_section = data.get("catalog") if isinstance(data, dict) else None
    if not isinstance(catalog_section, dict) or "url" not in catalog_section:
        return None
    return validate_catalog_url(catalog_section["url"], str(config_path))


def resolve_catalog_url(*, project_url: str | None, user_url: str | None) -> str:
    """Pick the catalog to ask: project layer, then per-user layer, then the built-in default."""
    for candidate in (project_url, user_url):
        if candidate is not None:
            return candidate
    return DEFAULT_CATALOG_URL


def fetch_pack_records(catalog_url: str, name: str) -> list[dict]:
    """Return every catalog record for the pack named exactly ``name``.

    The catalog only offers a substring search, so the query result is filtered
    client-side to ``kind: pack`` entries whose name matches exactly. A removed
    record never appears on the catalog's discovery surface; one is dropped here
    too so a stale answer cannot resurrect it.

    Raises:
        CatalogUnreachableError: The catalog cannot be reached or answers with
            something that is not a catalog listing.
    """
    query = urllib.parse.urlencode({"q": name, "kind": "pack"})
    url = f"{catalog_url.rstrip('/')}/v1/entries?{query}"
    try:
        with urllib.request.urlopen(url, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            payload = json.loads(response.read())
    except urllib.error.HTTPError as exc:
        raise CatalogUnreachableError(
            f"catalog at {catalog_url} answered HTTP {exc.code} for {name!r}"
        ) from exc
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        reason = getattr(exc, "reason", exc)
        raise CatalogUnreachableError(
            f"catalog at {catalog_url} could not be reached: {reason}"
        ) from exc
    except ValueError as exc:
        raise CatalogUnreachableError(
            f"catalog at {catalog_url} returned a response that is not valid JSON: {exc}"
        ) from exc
    entries = payload.get("entries") if isinstance(payload, dict) else None
    if not isinstance(entries, list):
        raise CatalogUnreachableError(
            f"catalog at {catalog_url} returned a response that is not a catalog listing"
        )
    return [
        entry
        for entry in entries
        if isinstance(entry, dict)
        and entry.get("kind") == "pack"
        and entry.get("name") == name
        and entry.get("status") != "removed"
    ]


def _version_ordinal(record: dict) -> tuple[int, int, int]:
    version = record.get("version")
    if not isinstance(version, str) or not version:
        return _UNVERSIONED_ORDINAL
    try:
        return parse_pack_version(version)
    except PackVersionError:
        return _UNVERSIONED_ORDINAL


def _last_updated(record: dict) -> str:
    signals = record.get("trust_signals")
    return str(signals.get("last_updated", "")) if isinstance(signals, dict) else ""


def _is_newer(candidate: dict, incumbent: dict) -> bool:
    return (_version_ordinal(candidate), _last_updated(candidate)) > (
        _version_ordinal(incumbent),
        _last_updated(incumbent),
    )


def _supports_platform(record: dict, platform_version: str) -> bool:
    declared = record.get("supported_artalized_version")
    if not isinstance(declared, str) or not declared:
        return False
    try:
        return version_satisfies_range(declared, platform_version)
    except ManifestCompatibilityError:
        return False


def _describe(records: list[dict]) -> str:
    versions = sorted({str(record.get("version") or "unversioned") for record in records})
    return ", ".join(versions)


def _pinned_record(records: list[dict], name: str, version: str) -> dict:
    try:
        wanted = parse_pack_version(version)
    except PackVersionError as exc:
        raise InvalidPackSpecError(f"{version!r} is not a pack version: {exc}") from exc
    matches = [r for r in records if r.get("version") == version] or [
        r for r in records if r.get("version") and _version_ordinal(r) == wanted
    ]
    if not matches:
        raise PackVersionNotListedError(
            f"the catalog lists pack {name!r} but not version {version} "
            f"(listed: {_describe(records)})"
        )
    return max(matches, key=lambda r: (_version_ordinal(r), _last_updated(r)))


def _newest_compatible_record(records: list[dict], name: str, platform_version: str) -> dict:
    compatible = [r for r in records if _supports_platform(r, platform_version)]
    if not compatible:
        raise NoCompatibleVersionError(
            f"no catalogued version of pack {name!r} supports platform version "
            f"{platform_version} (listed: {_describe(records)})"
        )
    newest = compatible[0]
    for record in compatible[1:]:
        if _is_newer(record, newest):
            newest = record
    return newest


def select_pack_record(
    records: list[dict], name: str, version: str | None, platform_version: str
) -> dict:
    """Choose the catalog record to install.

    With ``version`` the record for exactly that version is chosen; without one,
    the newest record whose supported platform range includes
    ``platform_version``. A pinned version is not checked against the platform
    range here: the server's install path applies the version gate to the pack
    it fetches, so an incompatible pin is refused there with the one message
    every install gives. A suspended record is refused, naming the suspension.

    Raises:
        PackNotListedError: The catalog has no record for the name.
        PackVersionNotListedError: The pinned version is not catalogued.
        NoCompatibleVersionError: No record supports the running platform.
        PackSuspendedError: The chosen record is suspended.
    """
    if not records:
        raise PackNotListedError(f"the catalog does not list a pack named {name!r}")
    chosen = (
        _pinned_record(records, name, version)
        if version is not None
        else _newest_compatible_record(records, name, platform_version)
    )
    if chosen.get("status") == "suspended":
        shown = chosen.get("version") or "unversioned"
        raise PackSuspendedError(
            f"the catalog entry for pack {name!r} ({shown}) is suspended by the catalog "
            "operator; it will not be added"
        )
    return chosen
