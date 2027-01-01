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

"""Reader and validator for the committed project ``.artalized/config.json``.

This is distinct from the home-level CLI config (``~/.artalized/config.toml``,
see ``artalized_cli.config``): the project config is JSON, source-controlled, and shared
by everyone working on the project. The server already reads its ``models`` map;
this module adds the CLI-side reader for the ``aliases`` section that maps short
names to pipeline references — bare ``<pipeline>`` or qualified
``<pack>:<pipeline>``. There are two alias layers: the per-user ``[aliases]``
table in ``~/.artalized/config.toml`` sits underneath the project layer, and a
project alias of the same name wins silently (REQ-CLI-029). No pack contributes
an alias (REQ-CLI-020), so the user and the project own the short-name
namespace between them.

All validation is performed eagerly at load time so configuration errors surface
at startup rather than mid-invocation, per the "Fail Fast at Startup" principle.
"""

import json
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

from artalized_cli.config import user_config_path as default_user_config_path
from artalized_cli.pipeline_reference import (
    PipelineReferenceError,
    parse_pipeline_reference,
)
from artalized_cli.project_scope import ResolvedProject
from artalized_cli.run_mode import (
    CONFIG_KEY as _RUN_MODE_KEY,
)
from artalized_cli.run_mode import (
    CONFIG_SECTION as _RUN_MODE_SECTION,
)
from artalized_cli.run_mode import (
    InvalidRunModeError,
    validate_run_mode,
)

# Top-level CLI verbs an alias must not shadow. Kept in sync with the
# subparsers registered in ``artalized_cli.app.build_arg_parser`` (``allowlist``,
# ``server``) plus the ``run`` verb that triggers a pipeline and the ``runs``
# verb that re-attaches to one, the ``worktrees`` verb that lists occupied
# worktrees, and the ``project`` verb that registers a repository (REQ-CLI-029).
# An alias is resolved only when the typed token
# is not one of these reserved verbs, so a shadowing alias would be silently
# unreachable — it is rejected at parse time instead.
#
# ``attach`` and ``status`` are deliberately absent: grouping the re-attach
# surface under a single ``runs`` verb costs one reserved token instead of two
# and leaves exactly the short names a user would want as pipeline aliases
# available.
RESERVED_VERBS: frozenset[str] = frozenset(
    {"allowlist", "people", "server", "run", "runs", "worktrees", "project"}
)

_CONFIG_RELATIVE_PATH = Path(".artalized") / "config.json"


class ProjectConfigError(ValueError):
    """Raised when the project config is unreadable, malformed, or invalid.

    Carries a machine-readable ``code`` and a human-readable message so callers
    can format both structured and console output. The command layer translates
    this into the documented exit-code convention.
    """

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


@dataclass(frozen=True)
class ProjectConfig:
    """Resolved, validated project configuration.

    ``aliases`` maps a validated short name to the pipeline reference it
    resolves to (bare or qualified). An empty mapping means no aliases are
    configured (a missing config file or a missing ``aliases`` section both
    yield this).

    ``default_run_mode`` carries the project's opinion on whether ``artalized
    run`` blocks or returns immediately, or ``None`` when the project expresses
    none. It is the weakest configured layer: the per-user config overrides it.

    ``user_aliases`` carries the per-user ``[aliases]`` layer from
    ``~/.artalized/config.toml``. ``effective_aliases`` merges it underneath
    ``aliases``, so a project alias of the same name wins silently.
    """

    aliases: dict[str, str] = field(default_factory=dict)
    default_run_mode: str | None = None
    user_aliases: dict[str, str] = field(default_factory=dict)
    user_config_file: str = ""
    project_config_file: str = ""

    @property
    def effective_aliases(self) -> dict[str, str]:
        """Return the user aliases overlaid by the project aliases (project wins)."""
        return {**self.user_aliases, **self.aliases}

    def alias_target(self, name: str) -> str | None:
        """Return the pipeline reference ``name`` is aliased to, else ``None``.

        A ``None`` result means the typed token is not an alias, so the caller
        resolves it directly as a bare or qualified pipeline reference. The
        target is deliberately returned raw and unresolved: the caller resolves
        it exactly once through the reference layers and never feeds it back
        through the alias map, so an alias can never chain to another alias
        (REQ-CLI-020 AC-005).

        """
        return self.effective_aliases.get(name)


def find_project_config(start: Path, registered: ResolvedProject | None = None) -> Path | None:
    """Walk up from ``start`` to the first ancestor holding ``.artalized/config.json``.

    ``registered`` is the caller's project as the connected server's registration
    resolved it. When the registration decided, ``config.json`` is read from its
    config root instead (it wins over any in-repo copy). Returns the config file
    path, or ``None`` when no config exists (the project defines none).
    """
    if registered is not None and registered.source == "registration":
        registered_config = registered.config_root / "config.json"
        return registered_config if registered_config.is_file() else None
    current = start.resolve()
    while True:
        candidate = current / _CONFIG_RELATIVE_PATH
        if candidate.is_file():
            return candidate
        parent = current.parent
        if parent == current:
            return None
        current = parent


def _validate_aliases(alias_pairs: list[tuple[str, object]], config_path: Path) -> dict[str, str]:
    """Validate the raw ``aliases`` key/value pairs and return a normalised mapping.

    ``alias_pairs`` is the list of ``(short_name, target)`` pairs exactly as they
    appeared in the JSON object, *before* ``json`` collapses any duplicate keys.
    Receiving pairs rather than a dict is what makes the AC-005 duplicate / conflict
    check possible: a dict would already have silently kept only the last value.

    Rejects, at parse time with a clear error:
      - an alias short name that shadows a reserved CLI verb (AC-004);
      - a duplicate / conflicting short name — the same short name defined more
        than once in the ``aliases`` object (AC-005);
      - an alias whose target is empty, a non-string, or not a well-formed
        pipeline reference (REQ-CLI-020 AC-001).
    """
    validated: dict[str, str] = {}
    for short_name, target in alias_pairs:
        if not isinstance(short_name, str) or not short_name:
            raise ProjectConfigError(
                "invalid_aliases",
                f"alias short name in {config_path} must be a non-empty string; got {short_name!r}",
            )
        if short_name in RESERVED_VERBS:
            reserved = ", ".join(sorted(RESERVED_VERBS))
            raise ProjectConfigError(
                "reserved_alias",
                f"alias {short_name!r} in {config_path} shadows a built-in CLI "
                f"command; reserved names: {reserved}",
            )
        if not isinstance(target, str) or not target:
            raise ProjectConfigError(
                "invalid_aliases",
                f"alias {short_name!r} in {config_path} must map to a non-empty "
                f"pipeline identifier string; got {target!r}",
            )
        # An alias target is a pipeline reference, so it must match the same
        # grammar a typed token does. Reference *syntax* is checkable without
        # the server, so it is rejected here at parse time; whether the target
        # resolves (and whether it is ambiguous) is decided at invocation
        # against the live registered pipeline list.
        try:
            parse_pipeline_reference(target)
        except PipelineReferenceError as exc:
            raise ProjectConfigError(
                "invalid_aliases",
                f"alias {short_name!r} in {config_path} has a malformed target: {exc}",
            ) from exc
        if short_name in validated:
            raise ProjectConfigError(
                "duplicate_alias",
                f"alias {short_name!r} in {config_path} is defined more than once "
                f"with conflicting targets ({validated[short_name]!r} vs "
                f"{target!r})",
            )
        validated[short_name] = target

    return validated


class _PairCapture(dict):
    """A ``dict`` that also remembers the original (pre-collapse) key/value pairs.

    Used as the JSON ``object_pairs_hook`` for the whole document, but only the
    top-level ``aliases`` object's preserved pairs are consumed — so its validator
    can detect a short name declared more than once (AC-005). Every object,
    including the server-owned ``models`` section, still behaves as a plain
    ``dict`` with normal JSON last-value semantics, so duplicate-key detection is
    scoped to aliases and never asserts ownership over sections the CLI does not
    validate.
    """

    def __init__(self, pairs: list[tuple[str, object]]) -> None:
        super().__init__(pairs)
        self.pairs = pairs


def _extract_alias_pairs(raw_aliases: object, config_path: Path) -> list[tuple[str, object]]:
    """Return the ``aliases`` object's key/value pairs without collapsing duplicates.

    A standard ``json`` parse keeps only the last value for a duplicated key, which
    would hide an AC-005 duplicate alias. The document is parsed with
    :class:`_PairCapture` as the ``object_pairs_hook``, so a JSON object arrives as
    a ``_PairCapture`` carrying its original pairs. Any other type means ``aliases``
    is not a JSON object at all.
    """
    if not isinstance(raw_aliases, _PairCapture):
        raise ProjectConfigError(
            "invalid_aliases",
            f"'aliases' in {config_path} must be an object mapping short names "
            f"to full pipeline identifiers; got {type(raw_aliases).__name__}",
        )
    return raw_aliases.pairs


def load_user_aliases(path: Path | None = None) -> dict[str, str]:
    """Read and validate the ``[aliases]`` table of the per-user config.

    ``path`` defaults to ``~/.artalized/config.toml``. A missing file or a file
    without an ``[aliases]`` table yields ``{}``. TOML itself rejects a repeated
    key, so no duplicate check is needed beyond :func:`_validate_aliases`.
    """
    config_path = path if path is not None else default_user_config_path()
    if not config_path.is_file():
        return {}
    try:
        data = tomllib.loads(config_path.read_text())
    except OSError as exc:
        raise ProjectConfigError(
            "config_unreadable",
            f"could not read {config_path}: {exc}",
        ) from exc
    except tomllib.TOMLDecodeError as exc:
        raise ProjectConfigError(
            "config_invalid_toml",
            f"{config_path} is not valid TOML: {exc}",
        ) from exc
    if "aliases" not in data:
        return {}
    table = data["aliases"]
    if not isinstance(table, dict):
        raise ProjectConfigError(
            "invalid_aliases",
            f"'aliases' in {config_path} must be a table mapping short names "
            f"to pipeline identifiers; got {type(table).__name__}",
        )
    return _validate_aliases(list(table.items()), config_path)


def load_project_config(
    start: Path | None = None,
    *,
    user_config_path: Path | None = None,
    registered: ResolvedProject | None = None,
) -> ProjectConfig:
    """Load and validate the project config by walking up from ``start``.

    ``start`` defaults to the current working directory. A missing config file
    yields a :class:`ProjectConfig` with no project aliases. A present-but-malformed
    file, or an invalid ``aliases`` section, raises :class:`ProjectConfigError`
    so the caller can fail fast at startup. ``user_config_path`` overrides the
    per-user config file the ``user_aliases`` layer is read from, and
    ``registered`` is passed on to :func:`find_project_config`.
    """
    user_aliases = load_user_aliases(user_config_path)
    user_config_file = str(
        user_config_path if user_config_path is not None else default_user_config_path()
    )
    origin = (start or Path.cwd()).resolve()
    config_path = find_project_config(origin, registered)
    if config_path is None:
        return ProjectConfig(user_aliases=user_aliases, user_config_file=user_config_file)

    try:
        raw_text = config_path.read_text()
    except OSError as exc:
        raise ProjectConfigError(
            "config_unreadable",
            f"could not read {config_path}: {exc}",
        ) from exc

    try:
        data = json.loads(raw_text, object_pairs_hook=_PairCapture)
    except json.JSONDecodeError as exc:
        raise ProjectConfigError(
            "config_invalid_json",
            f"{config_path} is not valid JSON: {exc}",
        ) from exc

    default_run_mode = _extract_default_run_mode(data, config_path)

    if "aliases" not in data:
        return ProjectConfig(
            default_run_mode=default_run_mode,
            user_aliases=user_aliases,
            user_config_file=user_config_file,
            project_config_file=str(config_path),
        )

    alias_pairs = _extract_alias_pairs(data["aliases"], config_path)
    aliases = _validate_aliases(alias_pairs, config_path)
    return ProjectConfig(
        aliases=aliases,
        default_run_mode=default_run_mode,
        user_aliases=user_aliases,
        user_config_file=user_config_file,
        project_config_file=str(config_path),
    )


def _extract_default_run_mode(data: dict, config_path: Path) -> str | None:
    """Read and validate ``cli.default_run_mode``, or return ``None``.

    Absent ``cli`` section or absent key means the project expresses no opinion.
    A present-but-invalid value is rejected here, at parse time, so it can never
    surface mid-invocation.
    """
    cli_section = data.get(_RUN_MODE_SECTION)
    if cli_section is None:
        return None
    if not isinstance(cli_section, dict):
        raise ProjectConfigError(
            "invalid_cli_section",
            f"'{_RUN_MODE_SECTION}' in {config_path} must be an object; got "
            f"{type(cli_section).__name__}",
        )
    if _RUN_MODE_KEY not in cli_section:
        return None
    try:
        return validate_run_mode(cli_section[_RUN_MODE_KEY], str(config_path))
    except InvalidRunModeError as exc:
        raise ProjectConfigError(exc.code, str(exc)) from exc
