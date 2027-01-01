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

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from .config_root import config_root

# The platform's single source of default model ids per tier. A project's
# ``llm_model_mapping.json`` only overrides these alias by alias; a project
# that declares nothing resolves every tier to the id below.
DEFAULT_MODEL_IDS: Mapping[str, str] = MappingProxyType(
    {
        "haiku": "claude-haiku-5-5",
        "sonnet": "claude-sonnet-5-5",
        "opus": "claude-opus-5-5",
    }
)


class ModelMappingError(Exception):
    """Raised when a logical model name cannot be resolved."""


_GEMMA_SECTION_KEY = "gemma"
_GEMMA_RESERVED_KEYS = ("endpoint", "api_key_env")


@dataclass(frozen=True)
class GemmaConfig:
    """The ``gemma`` section of ``llm_model_mapping.json``.

    ``tiers`` maps a tier alias to a Gemma model id; ``endpoint`` and
    ``api_key_env`` are the optional reserved keys of the section. All are
    empty when the section is absent.
    """

    tiers: dict[str, str]
    endpoint: str | None
    api_key_env: str | None


def load_model_mapping(workspace_root: Path) -> dict[str, str]:
    """Load the logical-to-versioned model name mapping for a workspace.

    Starts from :data:`DEFAULT_MODEL_IDS` and applies the optional
    ``.artalized/llm_model_mapping.json`` on top: each entry overrides the
    default for that alias, and extra aliases are added. The reserved
    ``gemma`` key is a section for the Gemma backend (see
    :func:`load_gemma_config`), never an alias, so it is excluded here. The
    file is never written, so a project that declares no overrides carries
    no copy.

    Args:
        workspace_root: Root of the target workspace (contains ``.artalized/``).

    Returns:
        Dict mapping logical names (e.g. ``"sonnet"``) to versioned model IDs
        (e.g. ``"claude-sonnet-5-5"``).

    Raises:
        ModelMappingError: If the file exists but is not valid JSON, is not a
            JSON object, holds a non-string value, or has a malformed
            ``gemma`` section.
    """
    mapping_path = _mapping_path(workspace_root)
    overrides = _read_mapping_object(mapping_path)
    gemma_section = overrides.pop(_GEMMA_SECTION_KEY, None)
    _require_string_object(overrides, mapping_path)
    _parse_gemma_section(gemma_section, mapping_path)
    return {**DEFAULT_MODEL_IDS, **overrides}


def load_gemma_config(workspace_root: Path) -> GemmaConfig:
    """Load the ``gemma`` section of the workspace's ``llm_model_mapping.json``.

    Raises:
        ModelMappingError: If the file is invalid or the section is malformed.
    """
    mapping_path = _mapping_path(workspace_root)
    overrides = _read_mapping_object(mapping_path)
    return _parse_gemma_section(overrides.get(_GEMMA_SECTION_KEY), mapping_path)


def _mapping_path(workspace_root: Path) -> Path:
    return config_root(workspace_root) / "llm_model_mapping.json"


def _read_mapping_object(mapping_path: Path) -> dict:
    """Parse the mapping file; an absent file is an empty object."""
    parsed: object = {}
    if mapping_path.exists():
        try:
            with mapping_path.open() as f:
                parsed = json.load(f)
        except json.JSONDecodeError as exc:
            raise ModelMappingError(
                f"llm_model_mapping.json is not valid JSON: {mapping_path} — {exc}"
            ) from exc
    if not isinstance(parsed, dict):
        raise ModelMappingError(
            f"llm_model_mapping.json must be a JSON object of alias to model id: {mapping_path}"
        )
    return parsed


def _parse_gemma_section(section: object, mapping_path: Path) -> GemmaConfig:
    """Validate the ``gemma`` section and split tiers from the reserved keys."""
    if section is None:
        return GemmaConfig(tiers={}, endpoint=None, api_key_env=None)
    if not isinstance(section, dict):
        raise ModelMappingError(
            f"llm_model_mapping.json 'gemma' must be a JSON object: {mapping_path}"
        )
    for key, value in section.items():
        if not isinstance(value, str):
            raise ModelMappingError(
                f"llm_model_mapping.json 'gemma' entry '{key}' must be a string: {mapping_path}"
            )
    tiers = {key: value for key, value in section.items() if key not in _GEMMA_RESERVED_KEYS}
    return GemmaConfig(
        tiers=tiers,
        endpoint=section.get("endpoint"),
        api_key_env=section.get("api_key_env"),
    )


def _require_string_object(value: object, mapping_path: Path) -> None:
    """Fail fast when an override file is not a JSON object of string ids."""
    if not isinstance(value, dict):
        raise ModelMappingError(
            f"llm_model_mapping.json must be a JSON object of alias to model id: {mapping_path}"
        )
    for alias, model_id in value.items():
        if not isinstance(model_id, str):
            raise ModelMappingError(
                f"llm_model_mapping.json alias '{alias}' must map to a string model id: "
                f"{mapping_path}"
            )


def resolve_model(logical_name: str, mapping: dict[str, str]) -> str:
    """Resolve a logical model name to a versioned model ID.

    Args:
        logical_name: The logical name declared on a pipeline node
            (e.g. ``"sonnet"``).
        mapping: Mapping loaded by :func:`load_model_mapping`.

    Returns:
        Versioned model ID string (e.g. ``"claude-sonnet-5-5"``).

    Raises:
        ModelMappingError: If ``logical_name`` is not present in ``mapping``.
    """
    if logical_name not in mapping:
        raise ModelMappingError(
            f"Logical model name '{logical_name}' not among the platform defaults or the project's llm_model_mapping.json; "
            f"available: {sorted(mapping)}"
        )
    return mapping[logical_name]


def served_model_mismatch_warning(
    tier: str | None, requested_id: str | None, served_model: str | None
) -> str | None:
    """Return a warning when the served model differs from the requested id.

    Ids are compared exactly as the CLI reports them. Returns ``None`` when
    nothing was requested or served (nothing to compare) or when they match.
    """
    if not requested_id or not served_model or requested_id == served_model:
        return None
    return (
        f"warning: model tier '{tier}' requested '{requested_id}' but the tool served "
        f"'{served_model}'; the mapping id may be retired or unavailable"
    )
