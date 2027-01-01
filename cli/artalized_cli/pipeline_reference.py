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

"""The pipeline-reference grammar and the three-tier name resolver (REQ-CLI-020).

A pipeline is addressed by one of three layers, checked in this order:

1. **Project alias** — a short name declared in the project's ``.artalized/config.json``
   ``aliases`` section. Its target is resolved exactly once through the two layers
   below and never chains to another alias.
2. **User-owned pipeline** — a pipeline registered from ``.artalized/pipelines/``.
   A user-owned pipeline always wins a bare-name tie against any pack-supplied
   pipeline of the same name.
3. **Pack-supplied pipeline** — a pipeline registered from a pack, whichever of
   the workspace's authored or fetched directories holds it, or the platform
   pack source for a first-party pack. A bare name carried by more than one
   pack is *ambiguous* and fails fast rather than resolving by list order; the
   qualified form ``<pack>:<pipeline>`` always addresses exactly one.

The reference grammar reuses the single-colon ``<pack>:<name>`` form the framework
already ships for node references (``parse_node_reference`` in
``pipeline/artalized_pipeline/contract.py``), pack addresses
(``pack_address``/``split_pack_address`` in
``pipeline/artalized_pipeline/pack_resolution.py``) and agent bindings, so there
is one qualification convention across the framework rather than several. The
CLI package does not depend on the pipeline package, so the grammar is restated
here as its own named contract with its own error type; the two are kept
deliberately identical in shape.

The pack that owns a registered pipeline is derived from the ``pipeline_config``
address that ``list_pipelines`` already returns: a pack-supplied pipeline's
``pipeline_config`` is a ``<pack>:<relative/path>`` pack address, so resolution
needs no server change.
"""

import re
from dataclasses import dataclass
from enum import Enum

_EXPECTED_FORM = "'<pipeline>' or '<pack>:<pipeline>'"

# Mirrors the pack-name half of `_PACK_ADDRESS_RE` in
# `pipeline/artalized_pipeline/pack_resolution.py`.
_PACK_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


class PipelineReferenceError(ValueError):
    """Raised when a typed pipeline reference does not match the grammar.

    Carries a machine-readable ``code`` so the command layer can print the
    project-wide ``error[<code>]: <message>`` line and map it to an exit code.
    """

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


class ResolutionLayer(Enum):
    """The layer that resolved the typed token (AC-006 disclosure)."""

    PROJECT_ALIAS = "project alias"
    USER_OWNED = "user-owned"
    PACK = "pack"


@dataclass(frozen=True)
class PipelineOrigin:
    """Where a registered pipeline came from, derived from ``pipeline_config``.

    ``pack`` is the install/manifest name for a pack-supplied pipeline and
    ``None`` for a user-owned one. The distinction is the AC-004 precedence
    input: a user-owned pipeline shadows a same-named pack pipeline, and only
    pack-versus-pack ties are ambiguous.
    """

    pack: str | None

    @property
    def is_user_owned(self) -> bool:
        """True when no pack owns this pipeline, so the project does."""
        return self.pack is None


@dataclass(frozen=True)
class ResolvedPipeline:
    """The outcome of resolving a typed token against the registered pipelines."""

    pipeline_id: str
    name: str
    layer: ResolutionLayer
    pack: str | None

    @property
    def canonical_reference(self) -> str:
        """The unambiguous reference that always addresses this pipeline."""
        if self.pack is None:
            return self.name
        return f"{self.pack}:{self.name}"

    @property
    def layer_label(self) -> str:
        """Human-readable layer name for the invocation-time disclosure line."""
        if self.layer is ResolutionLayer.PACK:
            return f"pack {self.pack}"
        return self.layer.value


def parse_pipeline_reference(reference: str) -> tuple[str | None, str]:
    """Split a pipeline reference into ``(pack_name, pipeline_name)``.

    A bare reference ``<pipeline>`` returns ``(None, <pipeline>)`` and resolves
    implicitly against the caller's workspace. A qualified reference
    ``<pack>:<pipeline>`` returns ``(<pack>, <pipeline>)`` and addresses exactly
    the pipeline that pack registered.

    Args:
        reference: A bare or qualified pipeline reference string.

    Returns:
        ``(pack_name_or_None, pipeline_name)``.

    Raises:
        PipelineReferenceError: If the reference is empty or blank, has an empty
            pack or pipeline component, or contains more than one colon.
    """
    if not reference or not reference.strip():
        raise PipelineReferenceError(
            "invalid_pipeline_reference",
            f"pipeline reference is empty; expected {_EXPECTED_FORM}",
        )
    if ":" not in reference:
        return None, reference
    parts = reference.split(":")
    if len(parts) != 2:
        raise PipelineReferenceError(
            "invalid_pipeline_reference",
            f"pipeline reference {reference!r} is malformed; expected "
            f"{_EXPECTED_FORM} (single colon only)",
        )
    pack, name = parts
    if not pack:
        raise PipelineReferenceError(
            "invalid_pipeline_reference",
            f"pipeline reference {reference!r} is malformed; pack name is "
            f"empty; expected {_EXPECTED_FORM}",
        )
    if not name:
        raise PipelineReferenceError(
            "invalid_pipeline_reference",
            f"pipeline reference {reference!r} is malformed; pipeline name is "
            f"empty; expected {_EXPECTED_FORM}",
        )
    return pack, name


def pipeline_origin(pipeline_config: str) -> PipelineOrigin:
    """Classify a registered pipeline from its ``pipeline_config`` address.

    A pack-supplied pipeline's ``pipeline_config`` is a ``<pack>:<relative/path>``
    pack address; every other value — canonically the workspace-relative path
    ``.artalized/pipelines/<name>.yaml`` — is user-owned. Ownership is therefore
    binary, which is what makes AC-004's precedence rule single-directional: a
    pipeline no pack owns is the project's.

    The pack-name character class mirrors ``split_pack_address`` in
    ``pipeline/artalized_pipeline/pack_resolution.py``: letters, digits, dash,
    underscore and dot only, so a workspace-relative path — which always starts
    with a ``.`` segment or a plain directory name and never contains a bare
    colon at that position — is never misread as a pack address.
    """
    if not pipeline_config:
        return PipelineOrigin(pack=None)
    pack, sep, relative = pipeline_config.partition(":")
    if not sep or not relative or not _PACK_NAME_RE.match(pack):
        return PipelineOrigin(pack=None)
    return PipelineOrigin(pack=pack)


def _matches(pipeline: dict, name: str) -> bool:
    return pipeline.get("name") == name


def _qualified_listing(packs: list[str], name: str) -> str:
    return ", ".join(f"{pack}:{name}" for pack in sorted(packs))


def _resolve_qualified(pipelines: list[dict], pack: str, name: str) -> ResolvedPipeline | None:
    """Return the pipeline ``pack`` registered under ``name``, else ``None``.

    A qualified reference addresses exactly one pipeline: at most one
    registration can carry the pack address ``<pack>:pipelines/<name>.yaml``,
    so the first match is the only match.
    """
    for pipeline in pipelines:
        if not _matches(pipeline, name):
            continue
        origin = pipeline_origin(pipeline.get("pipeline_config", ""))
        if origin.pack == pack:
            return ResolvedPipeline(
                pipeline_id=pipeline.get("id", ""),
                name=name,
                layer=ResolutionLayer.PACK,
                pack=pack,
            )
    return None


def _resolve_bare(pipelines: list[dict], name: str) -> ResolvedPipeline | None:
    """Resolve a bare ``name`` with user-owned precedence over pack pipelines.

    Raises:
        PipelineReferenceError: When ``name`` is registered by more than one
            pack and no user-owned pipeline shadows them (AC-003).
    """
    user_owned: dict | None = None
    pack_matches: list[tuple[str, dict]] = []
    for pipeline in pipelines:
        if not _matches(pipeline, name):
            continue
        origin = pipeline_origin(pipeline.get("pipeline_config", ""))
        if origin.pack is None:
            user_owned = user_owned or pipeline
            continue
        pack_matches.append((origin.pack, pipeline))

    if user_owned is not None:
        return ResolvedPipeline(
            pipeline_id=user_owned.get("id", ""),
            name=name,
            layer=ResolutionLayer.USER_OWNED,
            pack=None,
        )
    if not pack_matches:
        return None
    if len(pack_matches) > 1:
        contributors = sorted(pack for pack, _ in pack_matches)
        raise PipelineReferenceError(
            "ambiguous_pipeline_name",
            f"pipeline {name!r} is registered by more than one installed pack "
            f"({', '.join(contributors)}); qualify the reference as one of: "
            f"{_qualified_listing(contributors, name)}",
        )
    pack, pipeline = pack_matches[0]
    return ResolvedPipeline(
        pipeline_id=pipeline.get("id", ""),
        name=name,
        layer=ResolutionLayer.PACK,
        pack=pack,
    )


def resolve_pipeline(
    typed_name: str,
    pipelines: list[dict],
    aliases: dict[str, str],
) -> ResolvedPipeline | None:
    """Resolve ``typed_name`` against the caller workspace's registered pipelines.

    ``pipelines`` are the ``list_pipelines`` records already filtered to the
    caller's owning workspace; ``aliases`` is the project config's alias map.

    A configured alias resolves first and its target is then resolved **exactly
    once** through the bare/qualified layers, so an alias pointing at another
    alias never chains. The reported layer stays ``PROJECT_ALIAS`` in that case,
    while the resolved pipeline's ``pack`` still records where the target lives.

    Returns ``None`` when nothing registered matches, so the caller emits the
    existing unresolved-name error (REQ-CLI-012 AC-004).

    Raises:
        PipelineReferenceError: On a malformed reference, or a bare name
            registered by more than one installed pack.
    """
    alias_target = aliases.get(typed_name)
    reference = alias_target if alias_target is not None else typed_name
    pack, name = parse_pipeline_reference(reference)
    if pack is None:
        resolved = _resolve_bare(pipelines, name)
    else:
        resolved = _resolve_qualified(pipelines, pack, name)
    if resolved is None:
        return None
    if alias_target is None:
        return resolved
    return ResolvedPipeline(
        pipeline_id=resolved.pipeline_id,
        name=resolved.name,
        layer=ResolutionLayer.PROJECT_ALIAS,
        pack=resolved.pack,
    )
