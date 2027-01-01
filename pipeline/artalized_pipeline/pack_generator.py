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

"""Pack `generator` declaration: parser, load-time validator and extension discovery.

An extension pack may declare, in `manifest.json`, a generator that produces
another pack from the workspace's own inputs. The declaration is data only; the
platform decides when and how the command runs.

    "generator": {
      "pack": "<generated pack name>",
      "command": ["<program>", "...", "{output}", "..."],
      "inputs": {"paths": ["<workspace-relative path or glob>"], "settings": ["<dotted.name>"]},
      "runtime_paths": ["<workspace-relative path or glob>"],
      "executables": ["<bare command name>"],
      "requires": ["<platform feature>"]
    }

Generating extensions are discovered only from the packs the workspace declares in
`.artalized/dependencies.json`, so a workspace that declares none never reaches
generation code.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from .config_sources import ConfigSourcesError, lenient_setting_text, load_config_sources
from .pack_dependencies import pack_name_problem, read_declared_packs
from .pack_resolution import _name_collision_message, resolve_pack_root

MANIFEST_FILENAME = "manifest.json"
GENERATOR_FIELD = "generator"
OUTPUT_PLACEHOLDER = "{output}"
_GENERATOR_KEYS = frozenset(
    {"pack", "command", "inputs", "runtime_paths", "executables", "requires"}
)
_INPUT_KEYS = frozenset({"paths", "settings"})
_SETTING_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*(\.[A-Za-z_][A-Za-z0-9_-]*)*$")


class GeneratorDeclarationError(ValueError):
    """Raised when a manifest `generator` declaration is malformed or collides."""


@dataclass(frozen=True)
class GeneratorDeclaration:
    """A parsed generator: the pack it produces and what it may read and run."""

    pack: str
    command: tuple[str, ...]
    input_paths: tuple[str, ...]
    input_settings: tuple[str, ...]
    runtime_paths: tuple[str, ...]
    executables: tuple[str, ...]
    requires: tuple[str, ...] = ()


@dataclass(frozen=True)
class GeneratorOwner:
    """The declared extension that generates a pack."""

    extension: str
    declaration: GeneratorDeclaration
    pack_root: Path


def generator_setting(workspace_root: Path, owner: GeneratorOwner, name: str) -> str | None:
    """Return the value of the dotted setting *name* the generating extension's own `config_sources` hold.

    The extension declares the workspace files its generator reads settings from; an extension
    that declares none, or a setting no declared file holds, reads as unset.
    """
    try:
        sources = load_config_sources(owner.pack_root, owner.extension, files_only=True)
    except ConfigSourcesError:
        return None
    return None if sources is None else lenient_setting_text(workspace_root, sources, name)


def _fail(path: str, problem: str) -> GeneratorDeclarationError:
    return GeneratorDeclarationError(f"Invalid {path}: {problem}")


def _require_object(value: Any, path: str) -> dict:
    if not isinstance(value, dict):
        raise _fail(path, "must be an object")
    return value


def _refuse_unknown_keys(mapping: dict, allowed: frozenset[str], path: str) -> None:
    for key in mapping:
        if key not in allowed:
            allowed_text = ", ".join(sorted(allowed))
            raise _fail(f"{path}.{key}", f"unknown key; expected one of {allowed_text}")


def _string_list(raw: Any, path: str) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise _fail(path, "must be a list")
    for index, item in enumerate(raw):
        if not isinstance(item, str) or not item.strip():
            raise _fail(f"{path}[{index}]", "must be a non-empty string")
    return tuple(raw)


def _relative_paths(raw: Any, path: str) -> tuple[str, ...]:
    paths = _string_list(raw, path)
    for index, entry in enumerate(paths):
        posix = PurePosixPath(entry)
        if posix.is_absolute() or ".." in posix.parts or re.match(r"^[A-Za-z]:|\\\\", entry):
            raise _fail(f"{path}[{index}]", "must be relative to the workspace and contain no '..'")
    return paths


def _parse_pack(raw: Any, declaring_pack: str | None) -> str:
    path = f"{GENERATOR_FIELD}.pack"
    if not isinstance(raw, str) or not raw.strip():
        raise _fail(path, "is required and must be a non-empty string")
    problem = pack_name_problem(raw)
    if problem is not None:
        raise _fail(path, f"pack name {raw!r}, {problem}")
    if raw == declaring_pack:
        raise _fail(path, "must differ from the declaring pack")
    return raw


def _parse_command(raw: Any) -> tuple[str, ...]:
    path = f"{GENERATOR_FIELD}.command"
    if not isinstance(raw, list) or not raw:
        raise _fail(path, "must be a non-empty list of strings")
    command = _string_list(raw, path)
    if sum(argument.count(OUTPUT_PLACEHOLDER) for argument in command) != 1:
        raise _fail(path, f"must contain the {OUTPUT_PLACEHOLDER} placeholder exactly once")
    return command


def _parse_settings(raw: Any, path: str) -> tuple[str, ...]:
    settings = _string_list(raw, path)
    for index, name in enumerate(settings):
        if not _SETTING_NAME.match(name):
            raise _fail(f"{path}[{index}]", f"{name!r} is not a dotted setting name")
    return settings


def _parse_executables(raw: Any) -> tuple[str, ...]:
    path = f"{GENERATOR_FIELD}.executables"
    executables = _string_list(raw, path)
    seen: set[str] = set()
    for index, name in enumerate(executables):
        if "/" in name or "\\" in name:
            raise _fail(f"{path}[{index}]", f"{name!r} must be a bare command name, not a path")
        if name in seen:
            raise _fail(f"{path}[{index}]", f"duplicate executable {name!r}")
        seen.add(name)
    return executables


def parse_generator(manifest: dict) -> GeneratorDeclaration | None:
    """Parse the manifest's `generator` object; None when the pack declares none.

    Raises:
        GeneratorDeclarationError: Naming the offending field path.
    """
    raw = manifest.get(GENERATOR_FIELD)
    if raw is None:
        return None
    mapping = _require_object(raw, GENERATOR_FIELD)
    _refuse_unknown_keys(mapping, _GENERATOR_KEYS, GENERATOR_FIELD)
    inputs = _require_object(mapping.get("inputs", {}), f"{GENERATOR_FIELD}.inputs")
    _refuse_unknown_keys(inputs, _INPUT_KEYS, f"{GENERATOR_FIELD}.inputs")
    declaring_pack = manifest.get("name")
    return GeneratorDeclaration(
        pack=_parse_pack(
            mapping.get("pack"), declaring_pack if isinstance(declaring_pack, str) else None
        ),
        command=_parse_command(mapping.get("command")),
        input_paths=_relative_paths(inputs.get("paths"), f"{GENERATOR_FIELD}.inputs.paths"),
        input_settings=_parse_settings(
            inputs.get("settings"), f"{GENERATOR_FIELD}.inputs.settings"
        ),
        runtime_paths=_relative_paths(
            mapping.get("runtime_paths"), f"{GENERATOR_FIELD}.runtime_paths"
        ),
        executables=_parse_executables(mapping.get("executables")),
        requires=_string_list(mapping.get("requires"), f"{GENERATOR_FIELD}.requires"),
    )


def load_pack_generator(pack_dir: Path, pack_name: str) -> GeneratorDeclaration | None:
    """Read a pack's manifest and validate its `generator` declaration.

    Raises:
        GeneratorDeclarationError: If the declaration is malformed; the message
            names the pack and the offending field path.
    """
    manifest_path = pack_dir / MANIFEST_FILENAME
    if not manifest_path.is_file():
        return None
    manifest = json.loads(manifest_path.read_text())
    try:
        return parse_generator(manifest)
    except GeneratorDeclarationError as error:
        raise GeneratorDeclarationError(f"Pack '{pack_name}': {error}") from error


def generating_extensions(workspace_root: Path) -> dict[str, GeneratorOwner]:
    """Map each generated pack name to the declared extension that generates it.

    Built only from the packs the workspace declares, and empty without reading
    anything else when it declares none.

    Raises:
        GeneratorDeclarationError: If two declared extensions generate one name.
    """
    declared = read_declared_packs(workspace_root)
    owners: dict[str, GeneratorOwner] = {}
    for entry in declared or ():
        pack_root = resolve_pack_root(workspace_root, entry.name)
        if pack_root is None:
            continue
        declaration = load_pack_generator(pack_root, entry.name)
        if declaration is None:
            continue
        earlier = owners.get(declaration.pack)
        if earlier is not None and earlier.extension != entry.name:
            raise GeneratorDeclarationError(
                _name_collision_message(
                    declaration.pack,
                    f"the extension '{earlier.extension}'",
                    f"the extension '{entry.name}'",
                )
            )
        owners[declaration.pack] = GeneratorOwner(entry.name, declaration, pack_root)
    return owners
