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

"""Workspace configuration sources a pack declares (REQ-PIPELINE-141).

A pack's ``manifest.json`` may carry a ``config_sources`` object naming the
workspace files that hold configuration, in overlay order, and which dotted key
of those files each of its pipelines' config settings (REQ-PIPELINE-055) reads::

    "config_sources": {
      "files": [".tool/config.json", ".tool/user-config.json"],
      "settings": {
        "review_mode": {"key": "review.mode", "values": ["strict", "lenient"]}
      }
    }

A file entry is a path, or an object that adds ``conditions`` the file must satisfy to be
read at all. A condition compares one dotted key, read from named earlier files, with a
literal; the pack can state the layering a tool itself applies (a personal file read only
when the project does not share its compiled output) and the platform reproduces it::

    {"file": ".tool/user-config.json", "scope": "user",
     "conditions": [{"key": "output.audience", "op": "!=", "literal": "team",
                     "operand_files": [".tool/config.json"], "absent_value": "me"}]}

The platform reads only what the pack declares and names no tool-specific path.
At run start each setting resolves in the order per-run override (refused for a
sourced setting), workspace value, then the ``<stem>.config.json`` default.

The declared files are read once per run tree: :func:`read_source_snapshot` takes the
snapshot, the run row records it, and a resume or a nested pipeline resolves from
the record and never reads the files again. The snapshot holds only the values of
the keys the pack maps, never a whole file, so a secret sitting elsewhere in a
configuration file is never copied. Because the run record stores values in plain
text, a pack must not map a secret value.
"""

import json
import logging
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import TypeGuard, TypeVar

from .models import ConfigSettingDeclaration, ConfigValueType
from .repository_types import ReachScope

MANIFEST_FIELD = "config_sources"

ORIGIN_OVERRIDE = "override"
ORIGIN_WORKSPACE = "workspace"
ORIGIN_DEFAULT = "default"
#: A value only the engine supplies (REQ-PIPELINE-144): never overridden, never read from a file.
ORIGIN_ENGINE = "engine"

#: The id prefix reserved for engine-provided settings; no pipeline or pack declares an id in it.
ENGINE_SETTING_PREFIX = "engine."

#: Accepted spellings for a boolean config setting; anything else is refused, never coerced.
BOOLEAN_TRUE_SPELLINGS: frozenset[str] = frozenset({"true", "1", "yes", "on"})
BOOLEAN_FALSE_SPELLINGS: frozenset[str] = frozenset({"false", "0", "no", "off"})

logger = logging.getLogger(__name__)

_DOTTED_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*(\.[A-Za-z_][A-Za-z0-9_-]*)*$")
_ALLOWED_KEYS = frozenset({"files", "settings", "location_selector", "resolve"})
_ALLOWED_SETTING_KEYS = frozenset({"key", "values"})
_ALLOWED_FILE_KEYS = frozenset({"file", "scope", "conditions", "external", "locations"})
_ALLOWED_CONDITION_KEYS = frozenset({"key", "op", "literal", "operand_files", "absent_value"})
_ALLOWED_SELECTOR_KEYS = frozenset({"key", "operand_files", "absent_value"})
_ALLOWED_LOCATION_KEYS = frozenset({"footprint", "path", "kind", "order", "find"})

LOCATION_IN_TREE = "in-tree"
LOCATION_COMPANION = "companion"
_LOCATION_KINDS = (LOCATION_IN_TREE, LOCATION_COMPANION)

OPERATOR_EQUALS = "=="
OPERATOR_NOT_EQUALS = "!="
#: Holds for any value except an empty one, ``false``, ``False`` and ``0`` (the upstream workflow build reads it the same way).
OPERATOR_TRUTHY = "truthy"
_OPERATORS = (OPERATOR_EQUALS, OPERATOR_NOT_EQUALS, OPERATOR_TRUTHY)
_FALSY_TEXTS = frozenset({"", "false", "False", "0"})

FILE_INCLUDED = "included"
FILE_EXCLUDED = "excluded"
FILE_ABSENT = "absent"


class ConfigSourcesError(ValueError):
    """A ``config_sources`` declaration or a workspace value it names is unusable.

    The message names the setting id, or the file, the problem belongs to.
    """


@dataclass(frozen=True)
class ConfigSourceSetting:
    """One pipeline config setting and the dotted workspace key it reads.

    ``values`` is the optional list of allowed values, as the text a ``when:`` literal
    or a resolved value is compared against; ``None`` allows any value of the type.
    """

    setting_id: str
    key: str
    values: tuple[str, ...] | None = None


@dataclass(frozen=True)
class SourceCondition:
    """One condition a source file must satisfy to be read (REQ-PIPELINE-141).

    The value of the dotted ``key`` is read from the ``operand_files`` (the later file winning),
    or from every earlier file of the declaration when ``None``; a key none of them holds reads
    as ``absent_value``, and as the empty text when there is none. ``literal`` is the text the
    value is compared with, ``None`` for the ``truthy`` operator.
    """

    key: str
    operator: str
    literal: str | None = None
    operand_files: tuple[str, ...] | None = None
    absent_value: str | None = None

    def describe(self) -> str:
        """The condition as a pack author writes it, for a reason in the run record."""
        if self.operator == OPERATOR_TRUTHY:
            return f"{self.key} is truthy"
        return f"{self.key} {self.operator} {self.literal!r}"


@dataclass(frozen=True)
class LocationSelector:
    """The setting that picks which location set of a file applies (REQ-PIPELINE-141).

    The value of the dotted ``key`` is read from the ``operand_files``, the later file winning;
    a key none of them holds reads as ``absent_value``. A file's location applies when its
    ``footprint`` member equals that value.
    """

    key: str
    operand_files: tuple[str, ...]
    absent_value: str = ""


@dataclass(frozen=True)
class SourceLocation:
    """One place a declared file is read from under one value of the location selector.

    ``selector_value`` is the ``footprint`` member of the declaration: the selector value this
    location belongs to. ``path`` is workspace-relative for an ``in-tree`` location; for a
    ``companion`` one only its last segment (the file name) is used, joined to the directory
    the pack's ``find`` command prints. Locations of one set are tried in ascending ``order``.
    """

    selector_value: str
    path: str
    kind: str
    order: int
    find: str | None = None

    @property
    def file_name(self) -> str:
        return PurePosixPath(self.path).name


@dataclass(frozen=True)
class SourceFile:
    """One declared configuration file: its path, an informational scope, its conditions and locations."""

    path: str
    scope: str | None = None
    conditions: tuple[SourceCondition, ...] = ()
    external: bool | None = None
    locations: tuple[SourceLocation, ...] = ()


@dataclass(frozen=True)
class ConfigSources:
    """The parsed ``config_sources`` declaration of one pack."""

    pack: str
    files: tuple[SourceFile, ...]
    settings: tuple[ConfigSourceSetting, ...]
    location_selector: LocationSelector | None = None
    resolve: str | None = None

    @property
    def paths(self) -> tuple[str, ...]:
        """The declared file paths in overlay order."""
        return tuple(entry.path for entry in self.files)

    def setting(self, setting_id: str) -> ConfigSourceSetting | None:
        """The declaration of *setting_id*, or ``None`` when it has no workspace source."""
        return next((entry for entry in self.settings if entry.setting_id == setting_id), None)

    def entry(self, path: str) -> SourceFile | None:
        """The declared file at *path*, or ``None``."""
        return next((entry for entry in self.files if entry.path == path), None)


@dataclass(frozen=True)
class ResolvedSetting:
    """A config setting's value for one run and where that value came from."""

    value: str
    origin: str

    def to_dict(self) -> dict[str, str]:
        return {"value": self.value, "origin": self.origin}


@dataclass
class RunConfigContext:
    """What a run supplies to resolve one pipeline's config settings (REQ-PIPELINE-141).

    ``recorded_pipelines`` and ``recorded_sources`` are what the run row already holds, so a
    resume, a retry or a nested pipeline reuses them and never reads the files again.
    ``new_source_snapshot`` and ``new_source_files`` are filled by the resolution with the snapshot
    it took and its per-file report, for the caller to record; ``new_resolved_packs`` names the packs
    whose snapshot a ``resolve`` command produced (REQ-PIPELINE-147).
    """

    overrides: dict[str, str] = field(default_factory=dict)
    inherited: dict[str, str] = field(default_factory=dict)
    inherited_origins: dict[str, str] = field(default_factory=dict)
    recorded_pipelines: dict[str, dict[str, dict[str, str]]] = field(default_factory=dict)
    recorded_sources: dict[str, dict[str, object]] = field(default_factory=dict)
    new_source_snapshot: dict[str, dict[str, object]] = field(default_factory=dict)
    recorded_source_files: dict[str, list[dict[str, str]]] = field(default_factory=dict)
    new_source_files: dict[str, list[dict[str, str]]] = field(default_factory=dict)
    new_resolved_packs: set[str] = field(default_factory=set)


def scalar_text(value: object) -> str:
    """The text of a JSON scalar as a config setting stores it (booleans as true/false)."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _is_scalar(value: object) -> bool:
    return isinstance(value, (str, int, float, bool))


def is_scalar_list(value: object) -> TypeGuard[list]:
    """Whether *value* is a JSON list holding only scalars (the shape of a list-valued setting)."""
    return isinstance(value, list) and all(_is_scalar(item) for item in value)


def list_text(items: list) -> str:
    """The text of a list-valued setting: its items joined by ``", "``.

    The upstream workflow build's own rendering of a list setting (``flatten_config`` in its
    ``compile.py``, which ``substitute_variables`` substitutes): ``", ".join(str(item) ...)``, each
    item as Python's ``str`` renders it. One rendering for a declared default, a workspace value, a
    region operand and a ``${...}`` site keeps upstream text byte-identical.
    """
    return ", ".join(str(item) for item in items)


def _safe_relative_path(path: object) -> TypeGuard[str]:
    if not isinstance(path, str) or not path.strip() or "\\" in path or "\x00" in path:
        return False
    posix = PurePosixPath(path)
    return (
        not posix.is_absolute()
        and ".." not in posix.parts
        and not path.startswith("~")
        and not re.match(r"^[A-Za-z]:", path)
    )


def _parse_setting(setting_id: object, body: object) -> ConfigSourceSetting:
    if not isinstance(setting_id, str) or not setting_id.strip():
        raise ConfigSourcesError("config_sources settings keys must be non-empty setting ids")
    if setting_id.startswith(ENGINE_SETTING_PREFIX):
        raise ConfigSourcesError(
            f"config_sources setting '{setting_id}' is refused: the '{ENGINE_SETTING_PREFIX}' "
            f"prefix is reserved for settings the engine provides and no workspace file supplies"
        )
    if not isinstance(body, dict):
        raise ConfigSourcesError(
            f"config_sources setting '{setting_id}' must be an object with a 'key'"
        )
    unknown = sorted(set(body) - _ALLOWED_SETTING_KEYS)
    if unknown:
        raise ConfigSourcesError(
            f"config_sources setting '{setting_id}' has unknown field(s) {unknown}; "
            f"expected {sorted(_ALLOWED_SETTING_KEYS)}"
        )
    key = body.get("key")
    if not isinstance(key, str) or not _DOTTED_KEY_RE.match(key):
        raise ConfigSourcesError(
            f"config_sources setting '{setting_id}' needs a dotted 'key' such as 'review.mode'; "
            f"got {key!r}"
        )
    raw_values = body.get("values")
    values: tuple[str, ...] | None = None
    if raw_values is not None:
        if not isinstance(raw_values, list) or not raw_values:
            raise ConfigSourcesError(
                f"config_sources setting '{setting_id}' 'values' must be a non-empty list"
            )
        if not all(_is_scalar(item) for item in raw_values):
            raise ConfigSourcesError(
                f"config_sources setting '{setting_id}' 'values' must hold only strings, "
                f"numbers or booleans"
            )
        values = tuple(scalar_text(item) for item in raw_values)
    return ConfigSourceSetting(setting_id=setting_id, key=key, values=values)


def _parse_operand_files(
    raw: object, owner: str, key: str, allowed: tuple[str, ...], where: str
) -> tuple[str, ...]:
    """The ``operand_files`` of a condition or the selector: a non-empty list of declared paths."""
    if not isinstance(raw, list) or not raw:
        raise ConfigSourcesError(
            f"{owner}: the 'operand_files' of the {where} on {key!r} must be a non-empty list "
            f"of declared file paths"
        )
    for named in raw:
        if named not in allowed:
            raise ConfigSourcesError(
                f"{owner}: the {where} on {key!r} reads from {named!r}, which is not "
                f"{'an earlier entry' if where == 'condition' else 'an entry'} of 'files'"
            )
    return tuple(raw)


def _parse_absent_value(raw: object, owner: str, key: str, where: str) -> str | None:
    if raw is not None and not _is_scalar(raw):
        raise ConfigSourcesError(
            f"{owner}: the 'absent_value' of the {where} on {key!r} must be a string, number or "
            f"boolean; got {raw!r}"
        )
    return None if raw is None else scalar_text(raw)


def _parse_condition(
    condition: object, path: str, earlier_paths: tuple[str, ...]
) -> SourceCondition:
    """One condition of the file at *path*; ``operand_files`` may name only the *earlier_paths*."""
    owner = f"config_sources file {path!r}"
    if not isinstance(condition, dict):
        raise ConfigSourcesError(f"{owner}: each condition must be an object with 'key' and 'op'")
    unknown = sorted(set(condition) - _ALLOWED_CONDITION_KEYS)
    if unknown:
        raise ConfigSourcesError(
            f"{owner}: condition has unknown field(s) {unknown}; "
            f"expected {sorted(_ALLOWED_CONDITION_KEYS)}"
        )
    key = condition.get("key")
    if not isinstance(key, str) or not _DOTTED_KEY_RE.match(key):
        raise ConfigSourcesError(f"{owner}: a condition needs a dotted 'key'; got {key!r}")
    operator = condition.get("op")
    if operator not in _OPERATORS:
        raise ConfigSourcesError(
            f"{owner}: condition on {key!r} has 'op' {operator!r}; "
            f"expected one of {list(_OPERATORS)}"
        )
    literal = condition.get("literal")
    if operator == OPERATOR_TRUTHY:
        if literal is not None:
            raise ConfigSourcesError(f"{owner}: the truthy condition on {key!r} takes no 'literal'")
    elif not _is_scalar(literal):
        raise ConfigSourcesError(
            f"{owner}: condition on {key!r} needs a string, number or "
            f"boolean 'literal' for '{operator}'; got {literal!r}"
        )
    raw_operands = condition.get("operand_files")
    operand_files = (
        None
        if raw_operands is None
        else _parse_operand_files(raw_operands, owner, key, earlier_paths, "condition")
    )
    return SourceCondition(
        key=key,
        operator=operator,
        literal=None if literal is None else scalar_text(literal),
        operand_files=operand_files,
        absent_value=_parse_absent_value(condition.get("absent_value"), owner, key, "condition"),
    )


def _parse_location(location: object, path: str) -> SourceLocation:
    """One entry of the ``locations`` of the file at *path*."""
    owner = f"config_sources file {path!r}"
    if not isinstance(location, dict):
        raise ConfigSourcesError(
            f"{owner}: each location must be an object with 'footprint', 'path', 'kind' and 'order'"
        )
    unknown = sorted(set(location) - _ALLOWED_LOCATION_KEYS)
    if unknown:
        raise ConfigSourcesError(
            f"{owner}: location has unknown field(s) {unknown}; "
            f"expected {sorted(_ALLOWED_LOCATION_KEYS)}"
        )
    selector_value = location.get("footprint")
    if not isinstance(selector_value, str) or not selector_value.strip():
        raise ConfigSourcesError(f"{owner}: a location needs a non-empty 'footprint'")
    kind = location.get("kind")
    if kind not in _LOCATION_KINDS:
        raise ConfigSourcesError(
            f"{owner}: location under {selector_value!r} has 'kind' {kind!r}; "
            f"expected one of {list(_LOCATION_KINDS)}"
        )
    order = location.get("order")
    if not isinstance(order, int) or isinstance(order, bool) or order < 1:
        raise ConfigSourcesError(
            f"{owner}: location under {selector_value!r} needs an integer 'order' of 1 or more; "
            f"got {order!r}"
        )
    location_path = location.get("path")
    find = location.get("find")
    if find is not None and (not isinstance(find, str) or not find.strip() or "\x00" in find):
        raise ConfigSourcesError(f"{owner}: the 'find' of a location must be a non-empty command")
    if kind == LOCATION_IN_TREE:
        if find is not None:
            raise ConfigSourcesError(f"{owner}: an in-tree location takes no 'find'")
        if not _safe_relative_path(location_path):
            raise ConfigSourcesError(
                f"{owner}: the in-tree location {location_path!r} must be a workspace-relative "
                f"path that does not leave the workspace (a '~' path is a companion location "
                f"with a 'find' command)"
            )
    else:
        if find is None:
            raise ConfigSourcesError(
                f"{owner}: the companion location {location_path!r} needs a 'find' command that "
                f"prints the companion directory; the platform never resolves a '~' path itself"
            )
        if (
            not isinstance(location_path, str)
            or not PurePosixPath(location_path).name.endswith(".json")
            or PurePosixPath(location_path).name.startswith(".")
            or location_path.endswith("/")
            or "\\" in location_path
            or "\x00" in location_path
        ):
            raise ConfigSourcesError(
                f"{owner}: the companion location {location_path!r} must end in the name of a "
                f"JSON file"
            )
    return SourceLocation(
        selector_value=selector_value,
        path=location_path,
        kind=kind,
        order=order,
        find=find,
    )


def _parse_locations(raw: object, path: str) -> tuple[SourceLocation, ...]:
    if not isinstance(raw, list) or not raw:
        raise ConfigSourcesError(
            f"config_sources file {path!r}: 'locations' must be a non-empty list"
        )
    locations = tuple(_parse_location(item, path) for item in raw)
    seen: set[tuple[str, int]] = set()
    for location in locations:
        slot = (location.selector_value, location.order)
        if slot in seen:
            raise ConfigSourcesError(
                f"config_sources file {path!r}: two locations under "
                f"{location.selector_value!r} share order {location.order}"
            )
        seen.add(slot)
    return locations


def _parse_file_entry(entry: object, pack: str, earlier_paths: tuple[str, ...]) -> SourceFile:
    """One ``files`` entry: a path, or an object with ``file`` and optional ``scope``, ``conditions``, ``external`` and ``locations``."""
    body = {"file": entry} if isinstance(entry, str) else entry
    if not isinstance(body, dict):
        raise ConfigSourcesError(
            f"config_sources file {entry!r} of pack '{pack}' must be a path or an object with 'file'"
        )
    unknown = sorted(set(body) - _ALLOWED_FILE_KEYS)
    if unknown:
        raise ConfigSourcesError(
            f"config_sources file {body.get('file')!r} of pack '{pack}' has unknown field(s) "
            f"{unknown}; expected {sorted(_ALLOWED_FILE_KEYS)}"
        )
    path = body.get("file")
    if not _safe_relative_path(path):
        raise ConfigSourcesError(
            f"config_sources file {path!r} of pack '{pack}' must be a workspace-relative "
            f"path that does not leave the workspace"
        )
    if path in earlier_paths:
        raise ConfigSourcesError(f"config_sources file {path!r} of pack '{pack}' is declared twice")
    scope = body.get("scope")
    if scope is not None and (not isinstance(scope, str) or not scope.strip()):
        raise ConfigSourcesError(
            f"config_sources file {path!r}: 'scope' must be a non-empty string"
        )
    external = body.get("external")
    if external is not None and not isinstance(external, bool):
        raise ConfigSourcesError(f"config_sources file {path!r}: 'external' must be a boolean")
    raw_conditions = body.get("conditions", [])
    if not isinstance(raw_conditions, list):
        raise ConfigSourcesError(f"config_sources file {path!r}: 'conditions' must be a list")
    conditions = tuple(_parse_condition(item, path, earlier_paths) for item in raw_conditions)
    locations = _parse_locations(body["locations"], path) if "locations" in body else ()
    return SourceFile(
        path=path, scope=scope, conditions=conditions, external=external, locations=locations
    )


def _parse_files(raw_files: list, pack: str) -> tuple[SourceFile, ...]:
    """The ``files`` entries in overlay order; a condition may read only files declared before its own."""
    parsed: list[SourceFile] = []
    for entry in raw_files:
        parsed.append(_parse_file_entry(entry, pack, tuple(item.path for item in parsed)))
    return tuple(parsed)


def _refuse_ambiguous_in_tree_locations(entry: SourceFile, owner: str) -> None:
    """Refuse a selector operand file whose in-tree locations of different sets disagree at one order.

    The selector is read before its own value is known, from the in-tree locations of every set,
    so two sets naming different in-tree paths at the same order would make the winner depend on
    declaration order.
    """
    path_at_order: dict[int, str] = {}
    for location in entry.locations:
        if location.kind != LOCATION_IN_TREE:
            continue
        if path_at_order.setdefault(location.order, location.path) != location.path:
            raise ConfigSourcesError(
                f"{owner}: operand file {entry.path!r} has in-tree locations that name different "
                f"paths at order {location.order}; the selector is read before the set is known"
            )


def _parse_location_selector(
    raw: object, pack: str, files: tuple[SourceFile, ...]
) -> LocationSelector | None:
    """The ``location_selector``, required exactly when some file declares ``locations``."""
    declares_locations = any(entry.locations for entry in files)
    if raw is None:
        if declares_locations:
            raise ConfigSourcesError(
                f"config_sources of pack '{pack}' has files with 'locations' but no "
                f"'location_selector' naming the setting that selects the location set"
            )
        return None
    owner = f"config_sources location_selector of pack '{pack}'"
    if not isinstance(raw, dict):
        raise ConfigSourcesError(f"{owner} must be an object with 'key' and 'operand_files'")
    unknown = sorted(set(raw) - _ALLOWED_SELECTOR_KEYS)
    if unknown:
        raise ConfigSourcesError(
            f"{owner} has unknown field(s) {unknown}; expected {sorted(_ALLOWED_SELECTOR_KEYS)}"
        )
    key = raw.get("key")
    if not isinstance(key, str) or not _DOTTED_KEY_RE.match(key):
        raise ConfigSourcesError(f"{owner} needs a dotted 'key'; got {key!r}")
    operand_files = _parse_operand_files(
        raw.get("operand_files"), owner, key, tuple(entry.path for entry in files), "selector"
    )
    for named in operand_files:
        if next(entry for entry in files if entry.path == named).conditions:
            raise ConfigSourcesError(
                f"{owner}: operand file {named!r} carries conditions; the selector reads only "
                f"files that are always read"
            )
    for named in operand_files:
        _refuse_ambiguous_in_tree_locations(next(e for e in files if e.path == named), owner)
    absent_value = _parse_absent_value(raw.get("absent_value"), owner, key, "selector")
    if not declares_locations:
        raise ConfigSourcesError(
            f"{owner} is declared but no file of the pack declares 'locations'"
        )
    return LocationSelector(key=key, operand_files=operand_files, absent_value=absent_value or "")


def _parse_resolve(raw: object, pack: str) -> str | None:
    """The ``resolve`` command, or ``None`` when the pack declares none."""
    if raw is not None and (not isinstance(raw, str) or not raw.strip() or "\x00" in raw):
        raise ConfigSourcesError(
            f"config_sources of pack '{pack}': 'resolve' must be a non-empty command"
        )
    return raw


def parse_config_sources(manifest: Mapping[str, object], pack: str) -> ConfigSources | None:
    """Parse the ``config_sources`` of a pack manifest, or ``None`` when it declares none.

    Raises:
        ConfigSourcesError: an entry is malformed, or a path is absolute or leaves the
            workspace. The message names the setting id (or the offending path).
    """
    declared = manifest.get(MANIFEST_FIELD)
    if declared is None:
        return None
    if not isinstance(declared, dict):
        raise ConfigSourcesError(f"config_sources of pack '{pack}' must be an object")
    unknown = sorted(set(declared) - _ALLOWED_KEYS)
    if unknown:
        raise ConfigSourcesError(
            f"config_sources of pack '{pack}' has unknown field(s) {unknown}; "
            f"expected {sorted(_ALLOWED_KEYS)}"
        )
    resolve = _parse_resolve(declared.get("resolve"), pack)
    raw_files = declared.get("files", [] if resolve else None)
    if not isinstance(raw_files, list) or (not raw_files and resolve is None):
        raise ConfigSourcesError(
            f"config_sources of pack '{pack}' needs 'files', a non-empty list of "
            f"workspace-relative paths (or a 'resolve' command)"
        )
    files = _parse_files(raw_files, pack)
    selector = _parse_location_selector(declared.get("location_selector"), pack, files)
    raw_settings = declared.get("settings")
    if not isinstance(raw_settings, dict):
        raise ConfigSourcesError(
            f"config_sources of pack '{pack}' needs 'settings', a map from a config setting id "
            f"to its dotted key"
        )
    settings = tuple(_parse_setting(setting_id, body) for setting_id, body in raw_settings.items())
    return ConfigSources(
        pack=pack, files=files, settings=settings, location_selector=selector, resolve=resolve
    )


def load_config_sources(
    pack_root: Path | None, pack: str, *, files_only: bool = False
) -> ConfigSources | None:
    """The ``config_sources`` the pack at *pack_root* declares, or ``None`` when it declares none.

    A manifest that is absent or is not a JSON object declares none; a malformed
    declaration raises :class:`ConfigSourcesError`. With *files_only* the ``settings`` map is
    left unread (a pack build selection needs the files and conditions, not the settings).
    """
    manifest: object = None
    if pack_root is not None:
        try:
            manifest = json.loads((pack_root / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            manifest = None
    if not isinstance(manifest, dict):
        return None
    declared = manifest.get(MANIFEST_FIELD)
    if files_only and isinstance(declared, dict):
        manifest = {**manifest, MANIFEST_FIELD: {**declared, "settings": {}}}
    return parse_config_sources(manifest, pack)


def declared_settings(pipeline_paths: list[Path]) -> dict[str, list[object]]:
    """The defaults the ``<stem>.config.json`` files beside *pipeline_paths* declare, by setting id."""
    declared: dict[str, list[object]] = {}
    for pipeline_path in pipeline_paths:
        sibling = pipeline_path.parent / f"{pipeline_path.stem}.config.json"
        try:
            document = json.loads(sibling.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(document, dict):
            for key, default in document.items():
                if isinstance(key, str):
                    declared.setdefault(key.strip(), []).append(default)
    return declared


def _default_type(default: object) -> ConfigValueType:
    """The type a ``<stem>.config.json`` default declares; a list of scalars is a string (its rendered text)."""
    if isinstance(default, bool):
        return ConfigValueType.BOOLEAN
    if isinstance(default, (int, float)):
        return ConfigValueType.NUMBER
    return ConfigValueType.STRING


def registration_problems(
    sources: ConfigSources, declared: Mapping[str, list[object]]
) -> list[str]:
    """What pack registration refuses in *sources*, one problem per setting id (REQ-PIPELINE-141).

    A mapped setting id that no pipeline of the pack declares in its ``<stem>.config.json``,
    and a declared default that is not among the setting's allowed ``values``, so a pack cannot
    ship a default its own gate refuses.
    """
    problems: list[str] = []
    for entry in sources.settings:
        defaults = declared.get(entry.setting_id)
        if defaults is None:
            problems.append(
                f"config_sources setting '{entry.setting_id}' is declared by no pipeline of pack "
                f"'{sources.pack}' in its <stem>.config.json"
            )
            continue
        for default in defaults:
            value_type = _default_type(default)
            allowed = allowed_value_texts(entry, value_type)
            if allowed is not None and canonical_value_text(default, value_type) not in allowed:
                problems.append(
                    f"config_sources setting '{entry.setting_id}': the default {default!r} in "
                    f"<stem>.config.json is not among its values {list(entry.values or ())}"
                )
    return problems


def _held_value(document: Mapping[str, object], key: str) -> object:
    node: object = document
    for segment in key.split("."):
        node = node.get(segment) if isinstance(node, dict) else None
    return node


def _load_json_object(path: Path, label: str) -> dict | None:
    """The JSON object in the file at *path*, ``None`` when it does not exist."""
    if not path.is_file():
        return None
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ConfigSourcesError(
            f"declared configuration file '{label}' exists but does not parse: {exc}"
        ) from exc
    if not isinstance(document, dict):
        raise ConfigSourcesError(
            f"declared configuration file '{label}' exists but does not parse: "
            f"it must hold a JSON object"
        )
    return document


#: Runs a pack's ``resolve`` command with the workspace as working directory and returns the JSON
#: object it printed, keyed by setting id.
SettingsResolver = Callable[[str, Path], dict[str, object]]

#: Runs a pack's ``find`` command with the workspace as working directory and returns the
#: companion directory it prints; raises :class:`ConfigSourcesError` when the command fails.
CompanionFinder = Callable[[str, Path], Path]


class _CompanionDirectories:
    """The companion directories a run resolves, each ``find`` command run at most once.

    A run tree takes one snapshot, so the commands run once per run tree, and only when a
    companion location is consulted (an in-tree file found first needs none). Without a
    *finder* no companion location can be resolved: the in-tree locations are the whole truth.
    The object only discovers directories; whether an in-tree file may resolve outside the
    workspace is decided by the reader, which is handed its reach explicitly.
    """

    def __init__(self, workspace_root: Path, finder: CompanionFinder | None) -> None:
        self._workspace_root = workspace_root
        self._finder = finder
        self._resolved: dict[str, Path] = {}

    @property
    def available(self) -> bool:
        return self._finder is not None

    def directory(self, command: str) -> Path:
        if self._finder is None:
            raise RuntimeError(
                "no companion finder: check 'available' before resolving a directory"
            )
        if command not in self._resolved:
            self._resolved[command] = self._finder(command, self._workspace_root)
        return self._resolved[command]


@dataclass(frozen=True)
class _LocatedDocument:
    """What reading one declared file's locations found: its document and where it came from."""

    document: dict | None
    path: str | None = None
    kind: str | None = None


def _selected_locations(entry: SourceFile, selector_value: str | None) -> list[SourceLocation]:
    """The locations to try for *entry*, by ascending ``order``.

    A file without ``locations`` has its own path as the one in-tree location. With ``locations``,
    those of the *selector_value* set; ``None`` selects every in-tree location of any set (how the
    selector's own operand files are read, since the selector is not known yet).
    """
    if not entry.locations:
        return [SourceLocation(selector_value or "", entry.path, LOCATION_IN_TREE, 1)]
    candidates = [
        location
        for location in entry.locations
        if (selector_value is None and location.kind == LOCATION_IN_TREE)
        or location.selector_value == selector_value
    ]
    unique = {(item.kind, item.path, item.find, item.order): item for item in candidates}
    return sorted(unique.values(), key=lambda item: item.order)


def _companion_file(location: SourceLocation, companions: _CompanionDirectories) -> Path:
    if location.find is None:
        raise RuntimeError(f"the companion location {location.path!r} has no 'find' command")
    return (companions.directory(location.find) / location.file_name).resolve()


def _in_tree_may_leave_workspace(
    entry: SourceFile,
    resolved: Path,
    selector_value: str | None,
    companions: _CompanionDirectories,
) -> bool:
    """Whether the in-tree file that resolves to *resolved*, outside the workspace, is a link to a companion file.

    Under a configuration that keeps the file outside the repository the tool links it into the
    tree; that link is accepted only when its target is exactly a resolved companion location of
    the same file in the selected set (every set while the selector is still being read). Any
    other path leaving the workspace stays refused.
    """
    if not companions.available:
        return False
    return any(
        _companion_file(location, companions) == resolved
        for location in entry.locations
        if location.kind == LOCATION_COMPANION
        and (selector_value is None or location.selector_value == selector_value)
    )


def _read_in_tree(
    entry: SourceFile,
    location: SourceLocation,
    selector_value: str | None,
    scope: ReachScope,
    confine: bool,
    companions: _CompanionDirectories,
) -> dict | None:
    """Read an in-tree location; with *confine* a file outside *scope* is refused unless it links to a companion file.

    Pack build selection passes ``confine=False``: it reads the project's own files through whatever links they are.
    """
    try:
        resolved = (scope.workspace_root / location.path).resolve()
    except (OSError, RuntimeError, ValueError) as exc:
        raise ConfigSourcesError(
            f"declared configuration file '{location.path}' cannot be resolved: {exc}"
        ) from exc
    inside = scope.contains(resolved)
    if (
        confine
        and not inside
        and not _in_tree_may_leave_workspace(entry, resolved, selector_value, companions)
    ):
        raise ConfigSourcesError(
            f"declared configuration file '{location.path}' resolves outside the workspace, "
            f"to {resolved}{scope.refusal_detail(Path(location.path))}"
        )
    return _load_json_object(resolved, location.path)


def _locate_document(
    entry: SourceFile,
    selector_value: str | None,
    scope: ReachScope,
    confine: bool,
    companions: _CompanionDirectories,
) -> _LocatedDocument:
    """Read *entry* from its first existing location in the selected set, by ascending ``order``."""
    for location in _selected_locations(entry, selector_value):
        if location.kind == LOCATION_IN_TREE:
            document = _read_in_tree(entry, location, selector_value, scope, confine, companions)
            shown = location.path
        elif companions.available:
            path = _companion_file(location, companions)
            document, shown = _load_json_object(path, str(path)), str(path)
        else:
            continue
        if document is not None:
            return _LocatedDocument(document, shown, location.kind)
    return _LocatedDocument(None)


@dataclass(frozen=True)
class SourceSnapshot:
    """What one read of a pack's declared files took: the mapped values and a report per file.

    ``files`` holds, in overlay order, one ``{"file", "status", "reason"}`` per declared file (and its
    ``scope`` when the pack states one): ``included`` (read), ``excluded`` (a condition did not hold,
    so the file was never read) or ``absent`` (it does not exist). A file declared with ``locations``
    also records the ``path`` it was read from and its ``kind`` (``in-tree`` or ``companion``).
    """

    values: dict[str, object]
    files: list[dict[str, str]]


def _operand_value(
    key: str,
    operand_files: tuple[str, ...] | None,
    absent_value: str | None,
    documents: Mapping[str, dict | None],
) -> tuple[str, str]:
    """The text an operand compares and where it came from: a file path, ``absent_value`` or ``unset``.

    Reads the *operand_files* (every earlier file when it names none), the later file winning;
    *documents* holds a file's JSON object, ``None`` when it is absent or excluded.
    """
    names = operand_files if operand_files is not None else tuple(documents)
    value: object = None
    origin = "unset"
    for name in names:
        document = documents.get(name)
        held = _held_value(document, key) if document is not None else None
        if held is not None:
            value, origin = held, name
    if value is None and absent_value is not None:
        return absent_value, "absent_value"
    if value is None:
        return "", origin
    if not _is_scalar(value):
        raise ConfigSourcesError(
            f"condition key '{key}' holds {value!r} in '{origin}', which is not a "
            f"string, number or boolean"
        )
    return scalar_text(value), origin


def _condition_holds(condition: SourceCondition, text: str) -> bool:
    if condition.operator == OPERATOR_TRUTHY:
        return text not in _FALSY_TEXTS
    if condition.operator == OPERATOR_EQUALS:
        return text == condition.literal
    return text != condition.literal


def _file_verdict(entry: SourceFile, documents: Mapping[str, dict | None]) -> tuple[bool, str]:
    """Whether *entry* is read, and the reason for the record: the first condition that fails, else all that held."""
    held: list[str] = []
    for condition in entry.conditions:
        text, origin = _operand_value(
            condition.key, condition.operand_files, condition.absent_value, documents
        )
        found = f"{condition.key} is {text!r} (from {origin})"
        if not _condition_holds(condition, text):
            return False, f"condition {condition.describe()} did not hold: {found}"
        held.append(f"{condition.describe()} ({found})")
    return True, ("conditions held: " + "; ".join(held)) if held else "no conditions"


def _selector_value(
    sources: ConfigSources,
    scope: ReachScope,
    confine: bool,
    companions: _CompanionDirectories,
) -> tuple[str, str] | None:
    """The value of the pack's location selector and where it came from, ``None`` when it declares none.

    The operand files are read from their in-tree locations of any set: which set applies is what
    is being decided. Under a configuration that keeps the file outside the repository, the
    in-tree file is the link to the companion one (or absent, and the value is the declared
    ``absent_value``).
    """
    selector = sources.location_selector
    if selector is None:
        return None
    documents = {
        name: _locate_document(
            _declared_entry(sources, name), None, scope, confine, companions
        ).document
        for name in selector.operand_files
    }
    return _operand_value(selector.key, selector.operand_files, selector.absent_value, documents)


def _declared_entry(sources: ConfigSources, path: str) -> SourceFile:
    """The declared file at *path*, which the selector names as an operand."""
    entry = sources.entry(path)
    if entry is None:
        raise ConfigSourcesError(
            f"pack '{sources.pack}': the location selector reads {path!r}, which is not a declared file"
        )
    return entry


def _absent_reason(entry: SourceFile, selector_value: str | None) -> str:
    if entry.locations and not any(
        location.selector_value == selector_value for location in entry.locations
    ):
        return f"the file declares no location under {selector_value!r}"
    return "the file does not exist"


def _read_layers(
    scope: ReachScope,
    sources: ConfigSources,
    finder: CompanionFinder | None,
    *,
    tolerate_unreadable: bool,
) -> tuple[list[dict | None], list[dict[str, str]]]:
    """One document and one report entry per declared file, in overlay order.

    A file is read only when each of its conditions holds, in declaration order against the files
    before it; a file with ``locations`` is read from the first existing location of the set the
    selector picks. With *tolerate_unreadable* a file that does not parse, resolves outside the
    workspace or whose companion cannot be found is simply not read, as pack build selection needs.
    """
    confine = not tolerate_unreadable
    companions = _CompanionDirectories(scope.workspace_root, finder)
    selected = None
    if sources.location_selector is not None:
        selected = _read_or_none(
            lambda: _selector_value(sources, scope, confine, companions), tolerate_unreadable
        )
    selector_value = selected[0] if selected is not None else None
    selector_origin = selected[1] if selected is not None else ""
    documents: dict[str, dict | None] = {}
    report: list[dict[str, str]] = []
    for entry in sources.files:
        read, reason = _read_or_none(
            lambda: _file_verdict(entry, documents), tolerate_unreadable
        ) or (False, "a condition could not be evaluated")
        located = _LocatedDocument(None)
        if read:
            located = (
                _read_or_none(
                    lambda: _locate_document(entry, selector_value, scope, confine, companions),
                    tolerate_unreadable,
                )
                or located
            )
        documents[entry.path] = located.document
        if not read:
            status = FILE_EXCLUDED
        elif located.document is None:
            status, reason = FILE_ABSENT, _absent_reason(entry, selector_value)
        else:
            status = FILE_INCLUDED
        if entry.locations and read and sources.location_selector is not None:
            reason += (
                f"; {sources.location_selector.key} is {selector_value!r} (from {selector_origin})"
            )
        report_entry = {"file": entry.path, "status": status, "reason": reason}
        if entry.scope is not None:
            report_entry["scope"] = entry.scope
        if located.document is not None and entry.locations:
            report_entry["path"] = located.path or ""
            report_entry["kind"] = located.kind or ""
        report.append(report_entry)
    return list(documents.values()), report


_ReadResult = TypeVar("_ReadResult")


def _read_or_none(read: Callable[[], _ReadResult], tolerate: bool) -> _ReadResult | None:
    """The result of *read*, or ``None`` when it refuses and *tolerate* is set."""
    try:
        return read()
    except ConfigSourcesError:
        if not tolerate:
            raise
        return None


def _resolved_snapshot(
    sources: ConfigSources,
    command: str,
    workspace_root: Path,
    resolver: SettingsResolver | None,
) -> SourceSnapshot:
    """The values the pack's ``resolve`` *command* printed, keeping only declared setting ids."""
    if resolver is None:
        raise ConfigSourcesError(
            f"pack '{sources.pack}' declares a resolve command but the run supplies no way to run it"
        )
    try:
        printed = resolver(command, workspace_root)
    except ConfigSourcesError as exc:
        raise ConfigSourcesError(f"pack '{sources.pack}': {exc}") from exc
    values: dict[str, object] = {}
    for key, value in printed.items():
        if sources.setting(key) is None:
            logger.warning(
                "pack '%s' resolve command %r printed '%s', which is not a declared setting; ignored",
                sources.pack,
                sources.resolve,
                key,
            )
        else:
            values[key] = value
    return SourceSnapshot(values=values, files=[])


def read_source_snapshot(
    scope: ReachScope,
    sources: ConfigSources,
    finder: CompanionFinder | None = None,
    resolver: SettingsResolver | None = None,
) -> SourceSnapshot:
    """Snapshot the workspace value of every mapped setting, the later file winning per key.

    A file is read only when each of its conditions holds, in declaration order against the
    files before it; a file whose condition fails is never opened, so it cannot refuse the run.
    A setting no read file holds is absent from the values; a declared file that does not exist is
    skipped. Only the mapped keys are kept, never a whole file. A *finder* runs a companion
    location's ``find`` command (see :data:`CompanionFinder`); without one, companion locations
    are not consulted.

    Raises:
        ConfigSourcesError: a file that is read exists but does not parse, resolves outside the
            workspace (other than a link to its companion location), or a ``find`` command fails,
            naming the file or the command.
    """
    if sources.resolve is not None:
        return _resolved_snapshot(sources, sources.resolve, scope.workspace_root, resolver)
    documents, report = _read_layers(scope, sources, finder, tolerate_unreadable=False)
    values: dict[str, object] = {}
    for setting in sources.settings:
        for document in documents:
            held = _held_value(document, setting.key) if document is not None else None
            if held is not None:
                values[setting.setting_id] = held
    return SourceSnapshot(values=values, files=report)


def lenient_setting_text(workspace_root: Path, sources: ConfigSources, key: str) -> str | None:
    """The text of the dotted *key* across the declared files, the later file winning, or ``None``.

    The reading pack build selection uses, which never refuses: a file that does not parse or is
    not usable holds nothing, a condition that cannot be evaluated leaves its file out, and no
    ``find`` command runs, so only in-tree locations count (a footprint that keeps the file
    outside the repository links it into the tree).
    """
    documents, _ = _read_layers(
        ReachScope.for_workspace(workspace_root), sources, None, tolerate_unreadable=True
    )
    value: object = None
    for document in documents:
        held = _held_value(document, key) if document is not None else None
        if held is not None:
            value = held
    return None if value is None else scalar_text(value)


def canonical_value_text(value: object, value_type: ConfigValueType) -> str | None:
    """The one text a scalar of the declared type is stored and compared as, or ``None`` when it is not one.

    Booleans are ``true`` or ``false`` (any accepted spelling), numbers are an integer text when
    the value is whole and the float text otherwise, strings are themselves. Allowed ``values``,
    ``when:`` literals and recorded values are all compared in this form. A string setting also
    takes a list of scalars, whose text is :func:`list_text`.
    """
    text: str | None = None
    if is_scalar_list(value):
        text = list_text(value) if value_type == ConfigValueType.STRING else None
    elif _is_scalar(value):
        raw_text = scalar_text(value).strip()
        if value_type == ConfigValueType.BOOLEAN:
            is_number = isinstance(value, (int, float)) and not isinstance(value, bool)
            if not is_number and raw_text.lower() in BOOLEAN_TRUE_SPELLINGS:
                text = "true"
            elif not is_number and raw_text.lower() in BOOLEAN_FALSE_SPELLINGS:
                text = "false"
        elif value_type == ConfigValueType.NUMBER and not isinstance(value, bool):
            try:
                number = float(raw_text)
            except ValueError:
                number = None
            if number is not None:
                text = str(int(number)) if number.is_integer() else repr(number)
        elif value_type == ConfigValueType.STRING:
            text = scalar_text(value)
    return text


def allowed_value_texts(
    entry: ConfigSourceSetting, value_type: ConfigValueType
) -> frozenset[str] | None:
    """The canonical texts of the setting's allowed ``values``, ``None`` when it lists none."""
    if entry.values is None:
        return None
    return frozenset(
        text
        for item in entry.values
        if (text := canonical_value_text(item, value_type)) is not None
    )


def _canonical_workspace_value(
    entry: ConfigSourceSetting, declaration: ConfigSettingDeclaration, raw: object
) -> str:
    """The canonical text of a workspace value of the declared type, or raise naming setting, key and value."""
    text = canonical_value_text(raw, declaration.type)
    if text is None:
        raise ConfigSourcesError(
            f"config setting '{entry.setting_id}': workspace key '{entry.key}' holds {raw!r}, "
            f"which is not a valid {declaration.type.value}"
        )
    allowed = allowed_value_texts(entry, declaration.type)
    if allowed is not None and text not in allowed:
        raise ConfigSourcesError(
            f"config setting '{entry.setting_id}': workspace key '{entry.key}' holds {text!r}, "
            f"which is not among the allowed values {list(entry.values or ())}"
        )
    return text


def _canonical_source_value(
    sources: ConfigSources,
    entry: ConfigSourceSetting,
    declaration: ConfigSettingDeclaration,
    raw: object,
) -> str:
    """:func:`_canonical_workspace_value`, naming the pack and command when a ``resolve`` command printed *raw*."""
    try:
        return _canonical_workspace_value(entry, declaration, raw)
    except ConfigSourcesError as exc:
        if sources.resolve is None:
            raise
        raise ConfigSourcesError(
            f"pack '{sources.pack}' resolve command {sources.resolve!r}: {exc}"
        ) from exc


def refused_override_problem(sources: ConfigSources, setting_id: str) -> str | None:
    """Why a per-run override of *setting_id* is refused, or ``None`` when it has no workspace source."""
    entry = sources.setting(setting_id)
    if entry is None:
        return None
    origin = (
        f"resolved by the pack's command {sources.resolve!r}"
        if sources.resolve is not None
        else f"read from the workspace key '{entry.key}' of {list(sources.paths)}"
    )
    return (
        f"config override '{setting_id}' is refused: the setting is {origin}, and the pack's "
        f"own scripts read the same configuration, so an override would make the gates and the "
        f"scripts disagree; set the workspace configuration instead"
    )


def _yields_to_workspace(
    entry: ConfigSourceSetting | None,
    setting_id: str,
    source_values: Mapping[str, object],
    inherited_origins: Mapping[str, str] | None,
) -> bool:
    """Whether the parent's value is only a default that the child's own workspace value replaces.

    A parent value that no workspace file or override set (origin ``default``, for example a
    parent from a pack that declares no sources) does not beat a value the child's own
    workspace source holds; with no such value the parent's default still binds the tree.
    """
    parent_origin = (inherited_origins or {}).get(setting_id, ORIGIN_DEFAULT)
    return entry is not None and setting_id in source_values and parent_origin == ORIGIN_DEFAULT


def resolve_settings(
    declared_config: Mapping[str, ConfigSettingDeclaration],
    sources: ConfigSources | None,
    source_values: Mapping[str, object],
    *,
    recorded: Mapping[str, Mapping[str, str]] | None = None,
    inherited: Mapping[str, str] | None = None,
    inherited_origins: Mapping[str, str] | None = None,
    overrides: Mapping[str, str] | None = None,
) -> dict[str, ResolvedSetting]:
    """Resolve every declared setting of one pipeline for a run.

    A setting the run already recorded keeps its recorded value and origin (a resume or a
    retry never resolves again). Otherwise the value is the parent's (a nested pipeline),
    else the per-run override, else the workspace value, else the file default.

    Raises:
        ConfigSourcesError: a workspace value is not of the declared type or is not among
            the allowed values.
    """
    resolved: dict[str, ResolvedSetting] = {}
    for setting_id, declaration in declared_config.items():
        entry = sources.setting(setting_id) if sources is not None else None
        if recorded and setting_id in recorded:
            resolved[setting_id] = ResolvedSetting(
                recorded[setting_id]["value"], recorded[setting_id]["origin"]
            )
        elif (
            inherited
            and setting_id in inherited
            and not _yields_to_workspace(entry, setting_id, source_values, inherited_origins)
        ):
            origin = (inherited_origins or {}).get(setting_id, ORIGIN_DEFAULT)
            resolved[setting_id] = ResolvedSetting(inherited[setting_id], origin)
        elif overrides and setting_id in overrides:
            resolved[setting_id] = ResolvedSetting(overrides[setting_id], ORIGIN_OVERRIDE)
        elif sources is not None and entry is not None and setting_id in source_values:
            text = _canonical_source_value(sources, entry, declaration, source_values[setting_id])
            resolved[setting_id] = ResolvedSetting(text, ORIGIN_WORKSPACE)
        else:
            resolved[setting_id] = ResolvedSetting(declaration.value, ORIGIN_DEFAULT)
    return resolved
