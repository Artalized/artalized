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

"""Config-conditional regions and config sites in an agent's instruction text (REQ-PIPELINE-143).

An agent node's instruction text (its inline ``prompt:``, its ``additional_context`` and its
node bundle's ``context.md``) may carry text that applies only under a configuration, and
values the text names. The engine resolves both when the node starts, from the run's resolved
settings (REQ-PIPELINE-141), so one pipeline file serves every configuration and the agent
receives text that already follows the run.

Markup and grammar
------------------

This module is Artalized's own implementation of a format it shares with the upstream workflow
build: export schema version 1 . It accepts the same markup and
condition grammar and resolves a text to the same result, so a generator can pass upstream text
through unchanged::

    <!-- if: git.remote == "github" && review.strict -->
    ...kept when every operand holds...
    <!-- elif: review.mode != "off" -->
    ...
    <!-- else -->
    ...
    <!-- fi -->

A condition is a conjunction (``&&``) of operands: ``key`` (truthy: anything but empty,
``false``, ``False`` and ``0``), ``key == "value"`` or ``key != "value"``, compared as text.
A key is the id of a setting the pipeline's ``<stem>.config.json`` declares (dotted ids are
allowed); a ``${key}`` or ``${config.<id>}`` site names the same settings. Regions nest, and
the first arm whose condition holds is kept at every level. Inside fenced or inline code, markers
and sites only describe the markup, so they stay exactly as written; an
inline span is still searched for sites, as upstream does, a fenced block is not.

What the agent reads: at most one arm per region survives, and no marker does. Config values
go in where a surviving site names a declared setting; a site naming anything else keeps its
``${...}`` form. Dropped arms leave no gap behind, because the finished text never has more than
one empty line in a row, starts and ends on content and closes with a single newline. Text that
uses neither feature is handed over byte for byte.

A script node's ``reference:`` document (REQ-PIPELINE-125) is instruction text for the Agent
Watchdog's repair and resolves the same way, from the same settings, when the repair reads it;
its decisions join the failed node run's record under the source ``reference``.

The platform reads only declared settings and their allowed values from the pack and learns
no tool-specific key.
"""

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TypeGuard

from .config_sources import scalar_text
from .models import ConfigSettingDeclaration

SOURCE_PROMPT = "prompt"
SOURCE_ADDITIONAL_CONTEXT = "additional_context"
SOURCE_BUNDLE = "bundle"
SOURCE_REFERENCE = "reference"

#: The versions of the upstream export schema (``$defs.schema_version.const``) whose marked-region markup the patterns below implement. A pipeline may
#: declare ``region_markup_version``; a version not listed here is refused at startup instead
#: of being parsed by guesswork.
IMPLEMENTED_EXPORT_SCHEMA_VERSIONS: frozenset[int] = frozenset({1})

# The one definition of the markup. Each marker has a pattern of its own; together they accept
# the same marker set upstream's compiler does.
_IF_OPEN = re.compile(r"<!-- if: (?P<cond>[^>]+?) -->")
_ELIF = re.compile(r"<!-- elif: (?P<elif_condition>[^>]+?) -->")
_ELSE = re.compile(r"<!-- else -->")
_FI = re.compile(r"<!-- fi -->")
# One operand of a condition: a setting id, optionally compared with a quoted literal.
_OPERAND = re.compile(
    r"""
    \A\s*
    (?P<setting>[^\s>=!]+)
    \s*
    (?:(?P<operator>[=!]=)\s*"(?P<literal>[^"]*)")?
    \s*\Z
    """,
    re.VERBOSE,
)
_FENCE_BLOCK = re.compile(r"```.*?```", re.DOTALL)
_BACKTICK_SPAN = re.compile(r"`[^`\n]+`")
_SITE = re.compile(r"\$\{(?P<name>[A-Za-z_][A-Za-z0-9_.]*)\}")
_MARKER = re.compile("|".join(pattern.pattern for pattern in (_IF_OPEN, _ELIF, _ELSE, _FI)))

_KIND_IF = "if"
_KIND_ELIF = "elif"
_KIND_ELSE = "else"

REASON_CONDITION_FALSE = "condition_false"
REASON_EARLIER_ARM_KEPT = "earlier_arm_kept"
REASON_ENCLOSING_ARM_DROPPED = "enclosing_arm_dropped"

#: A recorded value is stored in plain text and returned by the run API, so it is capped.
RECORDED_VALUE_LIMIT = 512
_CONFIG_PREFIX = "config."
_FALSY_TEXT = ("false", "False", "0")


class PromptRegionError(ValueError):
    """A region of an instruction text is malformed."""


@dataclass(frozen=True)
class _Atom:
    key: str
    operator: str | None
    literal: str | None


@dataclass(frozen=True)
class _Branch:
    """One arm of a region: its condition (``None`` on ``else``) and its body, text and nested regions."""

    kind: str
    condition: str | None
    atoms: tuple[_Atom, ...] | None
    body: tuple["str | _Region", ...]


@dataclass(frozen=True)
class _Region:
    """One ``if`` ... ``fi`` chain: its number (in opening order, per text), line, enclosing arm and arms."""

    number: int
    line: int
    parent: tuple[int, str] | None
    branches: tuple[_Branch, ...]


@dataclass
class _OpenRegion:
    number: int
    line: int
    parent: tuple[int, str] | None
    pending_kind: str
    pending_condition: str | None
    branches: list[_Branch] = field(default_factory=list)
    segments: list["str | _Region"] = field(default_factory=list)


@dataclass(frozen=True)
class _Parsed:
    """The text with its code stashed, as alternating literal segments and regions."""

    segments: tuple["str | _Region", ...]
    stash: dict[str, str]


@dataclass(frozen=True)
class ResolvedText:
    """An instruction text after resolution, and what the resolution decided.

    ``applied`` is false for a text that carried no region and no site, which is returned as it
    came; the caller then resolves its other ``${...}`` scopes as it always did.
    """

    text: str
    applied: bool = False
    regions: tuple[dict, ...] = ()
    substitutions: tuple[dict, ...] = ()
    warnings: tuple[str, ...] = ()
    source: str = ""

    @property
    def has_record(self) -> bool:
        return self.applied


def has_markup(text: str | None) -> TypeGuard[str]:
    """Whether *text* may carry a region or a site; a text without either passes through unchanged."""
    return text is not None and ("<!--" in text or "${" in text)


def markup_version_problem(declared: object) -> str | None:
    """Why a pipeline's declared ``region_markup_version`` cannot be honored, or ``None``.

    The version is the upstream export schema version the pipeline's region markup was
    generated against. One this engine does not implement is refused rather than guessed at.
    """
    if declared is None or (
        isinstance(declared, int)
        and not isinstance(declared, bool)
        and declared in IMPLEMENTED_EXPORT_SCHEMA_VERSIONS
    ):
        return None
    return (
        f"'region_markup_version' {declared!r} is not an export schema version this engine "
        f"implements (implemented: {sorted(IMPLEMENTED_EXPORT_SCHEMA_VERSIONS)}); its instruction "
        f"text regions would not be parsed by guesswork"
    )


def unbalanced_fence_warning(text: str | None) -> str | None:
    """Return a warning when *text* holds an unpaired ``` delimiter, else ``None``.

    Fences are matched two by two from the top, so an odd count means example code further down
    may be resolved as if it were instruction text. The pipeline still starts: the author may
    have meant the lone delimiter.
    """
    if not text or text.count("```") % 2 == 0:
        return None
    return (
        "unbalanced ``` delimiters: the text has an odd number of them, so the engine cannot tell "
        "code from instructions below the unmatched one; regions and ${key} sites shown there as "
        "examples may be resolved, and text may be missing from what the agent reads"
    )


# --------------------------------------------------------------------------- stashing


def _stash_code(text: str, *, inline: bool) -> tuple[str, dict[str, str]]:
    """Replace fenced code blocks (and, with *inline*, inline code spans) with placeholder tokens."""
    originals: dict[str, str] = {}
    code_patterns = (_FENCE_BLOCK, _BACKTICK_SPAN) if inline else (_FENCE_BLOCK,)
    for pattern in code_patterns:
        pieces: list[str] = []
        copied_to = 0
        for code in pattern.finditer(text):
            placeholder = f"\x00CODE{len(originals)}\x00"
            originals[placeholder] = code[0]
            pieces += (text[copied_to : code.start()], placeholder)
            copied_to = code.end()
        text = "".join(pieces) + text[copied_to:]
    return text, originals


def _unstash(text: str, stash: Mapping[str, str]) -> str:
    """Put every stashed original back; a token can sit inside another, so passes repeat."""
    passes_left = len(stash) + 1
    while passes_left and any(token in text for token in stash):
        for token, original in stash.items():
            text = text.replace(token, original)
        passes_left -= 1
    return text


# --------------------------------------------------------------------------- parsing


def _split_operands(condition: str) -> list[str]:
    """Split on ``&&`` outside a double-quoted run, as upstream's condition grammar does.

    Splitting on ``"`` alternates between unquoted (even position) and quoted (odd position)
    chunks; only an unquoted chunk is cut at ``&&``, and the quotes themselves are kept.
    """
    operands = [""]
    for position, chunk in enumerate(condition.split('"')):
        if position > 0:
            operands[-1] += '"'
        if position % 2 == 1:
            operands[-1] += chunk
            continue
        first, *following = chunk.split("&&")
        operands[-1] += first
        operands.extend(following)
    return operands


def _parse_condition(condition: str, region: int, line: int) -> tuple[_Atom, ...]:
    atoms: list[_Atom] = []
    for operand in _split_operands(condition):
        match = _OPERAND.match(operand)
        if match is None:
            raise PromptRegionError(
                f"region {region} (line {line}): condition {condition!r} is not valid; "
                f"expected 'key', 'key == \"value\"' or 'key != \"value\"' operands joined by '&&'"
            )
        atoms.append(_Atom(match.group("setting"), match.group("operator"), match.group("literal")))
    return tuple(atoms)


def _line_number(text: str, offset: int) -> int:
    return 1 + text[:offset].count("\n")


def _parse(text: str) -> _Parsed:
    """Split *text* into literal segments and (nested) regions, or raise :class:`PromptRegionError`."""
    hidden, stash = _stash_code(text, inline=True)
    top_segments: list[str | _Region] = []
    open_regions: list[_OpenRegion] = []
    cursor = 0
    region_count = 0

    for match in _MARKER.finditer(hidden):
        marker = match.group(0)
        if marker == "<!-- fi -->":
            kind = "fi"
        elif match.group("cond") is not None:
            kind = _KIND_IF
        elif match.group("elif_condition") is not None:
            kind = _KIND_ELIF
        else:
            kind = _KIND_ELSE
        condition = match.group("cond") if kind == _KIND_IF else match.group("elif_condition")
        line = _line_number(hidden, match.start())
        enclosing = open_regions[-1].segments if open_regions else top_segments
        if kind == _KIND_IF:
            enclosing.append(hidden[cursor : match.start()])
            region_count += 1
            parent = (
                (open_regions[-1].number, open_regions[-1].pending_kind) if open_regions else None
            )
            open_regions.append(_OpenRegion(region_count, line, parent, kind, condition))
        elif not open_regions:
            raise PromptRegionError(f"line {line}: '{marker}' has no opening 'if' region")
        else:
            current = open_regions[-1]
            current.segments.append(hidden[cursor : match.start()])
            _close_arm(current)
            if kind == "fi":
                open_regions.pop()
                region = _Region(
                    current.number, current.line, current.parent, tuple(current.branches)
                )
                (open_regions[-1].segments if open_regions else top_segments).append(region)
            else:
                if any(branch.kind == _KIND_ELSE for branch in current.branches):
                    raise PromptRegionError(
                        f"region {current.number} (line {current.line}): "
                        f"'{kind}' at line {line} follows an 'else' arm; 'else' must be the last arm"
                    )
                current.pending_kind = kind
                current.pending_condition = condition
                current.segments = []
        cursor = match.end()
    if open_regions:
        innermost = open_regions[-1]
        raise PromptRegionError(
            f"region {innermost.number} opened at line {innermost.line} is not closed "
            f"by '<!-- fi -->'"
        )
    top_segments.append(hidden[cursor:])
    return _Parsed(tuple(top_segments), stash)


def _close_arm(current: _OpenRegion) -> None:
    """Finish the arm now open: parse its condition and append it to the region's arms."""
    condition = current.pending_condition.strip() if current.pending_condition else None
    atoms = (
        _parse_condition(condition or "", current.number, current.line)
        if current.pending_kind != _KIND_ELSE
        else None
    )
    current.branches.append(
        _Branch(current.pending_kind, condition, atoms, tuple(current.segments))
    )


# --------------------------------------------------------------------------- resolution


def _setting_for(key: str, values: Mapping[str, str]) -> str | None:
    """The setting id a ``${key}`` site names: the key itself, or the key after ``config.``."""
    if key in values:
        return key
    if key.startswith(_CONFIG_PREFIX) and key[len(_CONFIG_PREFIX) :] in values:
        return key[len(_CONFIG_PREFIX) :]
    return None


def _atom_holds(atom: _Atom, values: Mapping[str, str]) -> bool:
    value = values.get(atom.key, "")
    if atom.operator == "==":
        return value == atom.literal
    if atom.operator == "!=":
        return value != atom.literal
    return bool(value) and value not in _FALSY_TEXT


def _capped(value: str) -> tuple[str, bool]:
    if len(value) <= RECORDED_VALUE_LIMIT:
        return value, False
    return value[:RECORDED_VALUE_LIMIT], True


def resolve_text(
    text: str,
    values: Mapping[str, str],
    source: str,
    expand: Callable[[str], str] | None = None,
) -> ResolvedText:
    """Resolve the regions and config sites of *text* for one node start.

    *values* is the canonical text of each declared setting for the run. A text with no region
    and no site is returned as it came (``applied`` false). Otherwise the upstream procedure
    runs and each arm of each region and each substituted site is recorded.

    *expand*, when given, resolves the text's other ``${...}`` scopes once: it sees the text
    with every config value held back and every fenced block stashed, so a value or a fenced
    example is never expanded a second time.

    Raises :class:`PromptRegionError` on malformed markup; startup validation refuses it first.
    """
    if not has_markup(text):
        return ResolvedText(text)
    parsed = _parse(text)
    has_region = any(isinstance(segment, _Region) for segment in parsed.segments)
    if not has_region and not _sites(_stash_code(text, inline=False)[0], values):
        return ResolvedText(text)

    regions: list[dict] = []
    pieces = _emit(parsed.segments, values, source, regions, True)
    selected = _unstash("".join(pieces), parsed.stash)

    held_values: dict[str, str] = {}
    substitutions: list[dict] = []
    protected, fenced = _stash_code(_normalize(selected), inline=False)

    def _hold(match: "re.Match[str]") -> str:
        setting_id = _setting_for(match.group("name"), values)
        if setting_id is None:
            return match.group(0)
        token = f"\x00SITE{len(held_values)}\x00"
        held_values[token] = values[setting_id]
        recorded, truncated = _capped(values[setting_id])
        substitutions.append(
            {
                "source": source,
                "setting": setting_id,
                "reference": match.group(0),
                "value": recorded,
                "truncated": truncated,
            }
        )
        return token

    protected = _SITE.sub(_hold, protected)
    if expand is not None:
        protected = expand(protected)
    finished = _unstash(_unstash(protected, held_values), fenced)
    finished = re.sub(r"\n{3,}", "\n\n", finished).strip()
    warning = unbalanced_fence_warning(text)
    return ResolvedText(
        f"{finished}\n" if finished else "",
        True,
        tuple(regions),
        tuple(substitutions),
        (warning,) if warning else (),
        source,
    )


def _normalize(text: str) -> str:
    """Close the gaps dropped arms leave in the prose; code keeps its own spacing."""
    prose, code = _stash_code(text, inline=True)
    lines = [line if line.strip(" \t") else "" for line in prose.split("\n")]
    return _unstash(re.sub(r"\n{3,}", "\n\n", "\n".join(lines)), code)


def _sites(text: str, values: Mapping[str, str]) -> list["re.Match[str]"]:
    """The ``${key}`` sites of *text* naming a setting of the run."""
    return [match for match in _SITE.finditer(text) if _setting_for(match.group("name"), values)]


def _emit(
    segments: tuple["str | _Region", ...],
    values: Mapping[str, str],
    source: str,
    regions: list[dict],
    reached: bool,
) -> list[str]:
    """The kept text of *segments*; every arm of every region is recorded.

    An arm of a region inside a dropped arm is recorded as dropped and contributes no text.
    """
    pieces: list[str] = []
    for segment in segments:
        if isinstance(segment, str):
            if reached:
                pieces.append(segment)
            continue
        kept_chosen = False
        for branch in segment.branches:
            reads: dict[str, str] = {}
            holds = False
            if not reached:
                reason: str | None = REASON_ENCLOSING_ARM_DROPPED
            elif kept_chosen:
                reason = REASON_EARLIER_ARM_KEPT
            elif branch.atoms is None:
                holds, reason = True, None
            else:
                reads = {atom.key: _capped(values.get(atom.key, ""))[0] for atom in branch.atoms}
                holds = all(_atom_holds(atom, values) for atom in branch.atoms)
                reason = None if holds else REASON_CONDITION_FALSE
            regions.append(
                {
                    "source": source,
                    "region": segment.number,
                    "parent": (
                        None
                        if segment.parent is None
                        else {"region": segment.parent[0], "branch": segment.parent[1]}
                    ),
                    "branch": branch.kind,
                    "condition": branch.condition,
                    "kept": holds,
                    "reason": reason,
                    "reads": reads,
                }
            )
            kept_chosen = kept_chosen or holds
            pieces.extend(_emit(branch.body, values, source, regions, holds))
    return pieces


def combine_records(*results: "ResolvedText | None") -> dict | None:
    """The per-node-run record of one or more resolved texts, or ``None`` when there is nothing to record."""
    applied = [result for result in results if result is not None and result.applied]
    if not applied:
        return None
    return {
        "regions": [entry for result in applied for entry in result.regions],
        "substitutions": [entry for result in applied for entry in result.substitutions],
        "warnings": [
            f"{result.source or (result.regions[0]['source'] if result.regions else 'text')}: {warning}"
            for result in applied
            for warning in result.warnings
        ],
    }


# --------------------------------------------------------------------------- validation


def validate_text(
    text: str | None,
    *,
    node_id: str,
    source: str,
    declared: Mapping[str, ConfigSettingDeclaration],
    allowed_values: Callable[[str], tuple[str, ...] | None],
    check_sites: bool = True,
) -> list[str]:
    """Every startup problem of *text*, each naming the node, the region and the setting.

    Refused: a malformed, unclosed or stray region, a condition naming a setting the
    pipeline's ``<stem>.config.json`` does not declare, a comparison literal not among the
    setting's allowed values, and (with *check_sites*) a ``${config.<id>}`` naming an
    undeclared setting.
    """
    if not has_markup(text):
        return []
    label = f"node '{node_id}': {source}"
    try:
        parsed = _parse(text)
    except PromptRegionError as exc:
        return [f"{label} {exc}"]
    return _validate_segments(label, parsed.segments, declared, allowed_values, check_sites)


def _validate_segments(
    label: str,
    segments: tuple["str | _Region", ...],
    declared: Mapping[str, ConfigSettingDeclaration],
    allowed_values: Callable[[str], tuple[str, ...] | None],
    check_sites: bool,
) -> list[str]:
    problems: list[str] = []
    for segment in segments:
        if isinstance(segment, str):
            if check_sites:
                problems.extend(_site_problems(label, segment, declared))
            continue
        for branch in segment.branches:
            for atom in branch.atoms or ():
                problems.extend(
                    _atom_problems(label, segment, branch, atom, declared, allowed_values)
                )
            problems.extend(
                _validate_segments(label, branch.body, declared, allowed_values, check_sites)
            )
    return problems


def _site_problems(
    label: str, segment: str, declared: Mapping[str, ConfigSettingDeclaration]
) -> list[str]:
    hidden, _ = _stash_code(segment, inline=False)
    return [
        f"{label} references '{match.group(0)}' but '{match.group('name')[len(_CONFIG_PREFIX) :]}' "
        f"is not declared in the pipeline's configuration file"
        for match in _SITE.finditer(hidden)
        if match.group("name").startswith(_CONFIG_PREFIX)
        and match.group("name")[len(_CONFIG_PREFIX) :] not in declared
    ]


def _atom_problems(
    label: str,
    region: _Region,
    branch: _Branch,
    atom: _Atom,
    declared: Mapping[str, ConfigSettingDeclaration],
    allowed_values: Callable[[str], tuple[str, ...] | None],
) -> list[str]:
    where = f"{label} region {region.number} (line {region.line}), condition {branch.condition!r}"
    if atom.key not in declared:
        return [
            f"{where}: config setting '{atom.key}' is not declared in the pipeline's "
            f"configuration file"
        ]
    allowed = allowed_values(atom.key)
    if (
        atom.operator is not None
        and allowed is not None
        and scalar_text(atom.literal) not in allowed
    ):
        return [
            f"{where}: literal {atom.literal!r} is not among the allowed values "
            f"{list(allowed)} of config setting '{atom.key}'"
        ]
    return []
