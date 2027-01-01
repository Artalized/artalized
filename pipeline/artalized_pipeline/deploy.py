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
import operator
import re
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Collection, Mapping, NamedTuple

from .agent_skill import describe_launch_metadata_findings, pack_launch_metadata_problems
from .config_root import config_root, default_config_root, is_external
from .pack_capabilities import CAPABILITIES_FILENAME, validate_pack_capabilities
from .pack_contract_diff import (
    ContractDiff,
    diff_pack_contracts,
    read_installed_contracts,
    read_source_contracts,
)
from .pack_generator import GeneratorDeclarationError, load_pack_generator
from .pack_line_of_work import LineOfWorkDeclarationError, validate_pack_line_of_work
from .pack_resolution import (
    BUILDS_DIRECTORY,
    PACK_SOURCE_DIRNAME,
    authored_pack_source,
    fetched_pack_root,
    fetched_pack_source,
    list_pack_source_names,
    refuse_stale_pack_namespace,
)
from .pack_vendoring import is_vendored_pack
from .platform_features import requires_refusal
from .platform_version import installed_platform_version


def _resolve_platform_version() -> str:
    """The Artalized platform version, read from installed distribution metadata rather
    than a hand-maintained literal: the `artalized` distribution of a release install, else
    the `artalized-pipeline` distribution of a development checkout.

    Every pack compatibility check and the deployed `.artalized/VERSION` file read
    `ARTALIZED_VERSION`, so this is the running platform version's single source of
    truth: it moves the moment the distribution is rebuilt/reinstalled at a new
    version, with no separate constant to remember to bump. Falls back to
    "0.0.0+unknown" for a source run with no distribution metadata -- the same fallback
    the CLI's own `--version` output uses.
    """
    return installed_platform_version("artalized-pipeline")


# Bound once at import time (not called lazily) so it keeps working as a plain default
# argument value everywhere below and in workspace.py -- the resolver function itself
# stays importable so its fallback branch is unit-testable independent of import order.
ARTALIZED_VERSION = _resolve_platform_version()

# Directories a pack ships its own binding-layer artifacts into, resolved
# through the pack's own namespace (REQ-PLATFORM-046) rather than a
# workspace-global one. The suffix set is what distinguishes a shipped
# artifact from an unrelated file that happens to sit in the same directory.
WORKSPACE_GLOBAL_DIRECTORIES: dict[str, tuple[str, ...]] = {
    "contracts": (".json",),
    "mock-workflows": (".yaml", ".yml"),
    "bindings": (".binding.yaml",),
}

# The install-time flag that lets a breaking pack update through. Named here so
# the refusal message and the CLI that parses it cannot drift apart.
BREAKING_UPDATE_OPT_IN_FLAG = "--allow-breaking-update"

_DEPENDENCIES_FILENAME = "dependencies.json"


def list_packs(artalized_root: Path) -> list[str]:
    """Return the pack names an Artalized root ships, sorted.

    The same scan `pack_resolution` applies to the running platform's own pack
    source, pointed at an arbitrary root -- so "what does this tree ship" has
    one answer whether the tree is the running installation or another checkout.

    Args:
        artalized_root: Root of an Artalized repository (contains packs/).

    Returns:
        Sorted pack directory names. Empty when the root ships no pack source.
    """
    return list_pack_source_names(artalized_root / PACK_SOURCE_DIRNAME)


class DeploymentError(Exception):
    """Raised when a pack deployment fails due to a configuration or structural error."""


def _missing_origin_message(workspace_root: Path, missing: list[str]) -> str:
    """Explain a pack with no declared origin, naming the dependencies.json that was read.

    With an external config root the repository's own `.artalized/dependencies.json`
    is never read, so an origin declared only there looks declared to the operator
    while the engine sees none; the message says so and names where the entry belongs.
    """
    bound_root = config_root(workspace_root)
    read_file = bound_root / _DEPENDENCIES_FILENAME
    message = (
        f"Requested packs declare no origin to install from: "
        f"{', '.join(sorted(missing))}. A pack that is not shipped by the "
        f"platform is installed from an 'origin' or 'git' entry in {read_file}."
    )
    repository_file = default_config_root(workspace_root) / _DEPENDENCIES_FILENAME
    if is_external(workspace_root, bound_root) and repository_file.is_file():
        message += (
            f" The repository's own {repository_file} was not read, because this "
            f"project's config root is {bound_root}; the entry belongs in {read_file}."
        )
    return message


class FirstPartyPackInstallError(DeploymentError):
    """Raised when an install names a pack the running platform already ships.

    A first-party pack resolves from the platform at run time, so installing it
    would re-create the drifting copy that resolution exists to remove -- and
    would reintroduce the one pack under `.artalized/packs-fetched/` that carries no
    version of its own.
    """

    def __init__(self, pack_names: list[str]) -> None:
        self.pack_names = sorted(pack_names)
        named = ", ".join(f"'{name}'" for name in self.pack_names)
        plural = "packs" if len(self.pack_names) > 1 else "pack"
        super().__init__(
            f"Cannot install {plural} {named}: first-party packs resolve from the "
            "running platform and need no install. Remove them from the selection "
            "-- their pipelines, nodes, contracts, mock workflows and bindings are "
            "already available to the workspace."
        )


class PackLineOfWorkError(DeploymentError):
    """Raised when a pack's manifest `line_of_work` declaration is malformed."""


class PackGeneratorError(DeploymentError):
    """Raised when a pack's manifest `generator` declaration is malformed."""


class PackLaunchMetadataError(DeploymentError):
    """Raised when a launchable pipeline a pack ships lacks a valid purpose or keywords."""


class VersionCompatibilityError(DeploymentError):
    """Raised when the running platform version falls outside a pack's supported range."""


class ManifestCompatibilityError(DeploymentError):
    """Raised when a manifest's supported_artalized_version cannot be parsed as a range."""


class PackVersionError(DeploymentError):
    """Raised when an installed pack's manifest declares no usable `version`.

    A pack that is installed rather than resolved from the platform comes from
    a source with its own release cadence, so the workspace has no other way to
    say which revision of it is held. The field is therefore mandatory on the
    install path and its absence is refused before anything is written.
    """


class PlatformFeatureError(DeploymentError):
    """Raised when a pack declares a platform feature this platform lacks."""


class PackIdentityConflictError(DeploymentError):
    """Raised when a pack deploy targets a namespace already owned by a different pack."""


class PackUpdateSafetyError(DeploymentError):
    """Raised when an update to an installed pack would break its node contracts.

    `supported_artalized_version` guards the platform boundary; nothing guarded
    the workspace's own pipelines, which resolve their inputs and outputs
    through the very contracts an update rewrites. A breaking update is refused
    before any byte is written, and proceeds only when the operator names the
    pack on the opt-in flag.

    The diff is carried on the exception rather than only formatted into the
    message, so a caller can report the affected nodes as structured data.
    """

    def __init__(self, diff: ContractDiff, opt_in_flag: str) -> None:
        self.diff = diff
        super().__init__(
            f"Cannot update pack '{diff.pack}' from {diff.installed_version} to "
            f"{diff.incoming_version}: the incoming pack changes node contracts "
            f"the workspace's pipelines resolve against.\n"
            f"{diff.summary()}\n"
            f"The workspace is unchanged. Update the pipelines that consume "
            f"these nodes first, or install anyway with {opt_in_flag}, which "
            f"applies only to the packs named in that invocation."
        )


@dataclass(frozen=True)
class ArtifactInstallReport:
    """Which pack one `deploy_pack_from_source` call installed.

    Prior to REQ-PLATFORM-046 this also carried the workspace-global artifact
    decisions an install made (files released, disowned or declined). Those no
    longer exist: a pack's contracts, mock workflows and binding profiles now
    land in its own namespace exactly like its nodes, pipelines and scripts --
    a reinstall simply overwrites them, with no ownership record and nothing to
    collide with another pack's copy. `pack` is kept as a single-field report
    so callers that iterate `DeploymentOutcome.artifact_reports` to name what
    was installed need no structural change.
    """

    pack: str


@dataclass(frozen=True)
class FirstPartyPruneReport:
    """Which stale first-party pack copies a prune removed from a workspace.

    A workspace installed before first-party packs resolved from the platform
    still holds their copies; they are removed on the next install. Removing a
    pack's whole namespace (`shutil.rmtree`) removes its contracts, mock
    workflows and binding profiles with it -- they live inside that namespace
    now (REQ-PLATFORM-046), so there is no separate artifact release to track.
    """

    pruned: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class DeploymentOutcome:
    """Result of deploying a selection of packs into one workspace."""

    deployed: list[str] = field(default_factory=list)
    artifact_reports: list[ArtifactInstallReport] = field(default_factory=list)
    prune_report: FirstPartyPruneReport = field(default_factory=FirstPartyPruneReport)
    # The `version` each deployed pack's manifest declared, so the caller can
    # record what it just installed without re-reading the manifests it has
    # already validated.
    versions: dict[str, str] = field(default_factory=dict)
    # The breaking updates the operator's opt-in let through. A refused one is
    # never here -- it raises instead -- so this list is exactly "what you chose
    # to accept", which is what the caller has to report back.
    breaking_updates: list[ContractDiff] = field(default_factory=list)


# Range comparators, longest prefix first so ">=" is matched before ">".
_COMPARATOR_TESTS: dict[str, Callable[[tuple[int, int, int], tuple[int, int, int]], bool]] = {
    ">=": operator.ge,
    "<=": operator.le,
    ">": operator.gt,
    "<": operator.lt,
}

# A version splits into an ordered numeric core and an optional pre-release or
# build suffix (`0.2.0-rc1`, `0.2.0+build.7`) that starts at the first `-` or `+`
# and takes no part in the ordering. The core's components are bare integers;
# anything else is malformed and fails closed.
_VERSION_CORE_AND_SUFFIX = re.compile(r"^(?P<core>[^-+]*)(?P<suffix>[-+].*)?$")
_VERSION_COMPONENT = re.compile(r"^\d+$")

# The form a release candidate of the platform reports (`0.1.0rc1`): its distribution carries a
# PEP 440 version, which has no `-` before the pre-release part.
_RELEASE_CANDIDATE_VERSION = re.compile(r"^(?P<release>\d+\.\d+\.\d+)rc\d+$")

# Largest number of dotted components a version may declare (MAJOR.MINOR.PATCH).
_MAX_VERSION_COMPONENTS = 3


class _VersionBound(NamedTuple):
    """One comparator term of a declared compatibility range.

    `version` is retained as the author wrote it so a refusal echoes the
    declaration back rather than a reformatted approximation of it.
    """

    comparator: str
    version: str
    ordinal: tuple[int, int, int]


def _parse_version(version: str) -> tuple[int, int, int]:
    """Parse a version string into a comparable (major, minor, patch) triple.

    Every declared component is honored, so a bound may name a patch and have it
    enforced. An omitted minor or patch reads as 0 — `0.1` and `0.1.0` compare
    equal — and a pre-release or build suffix is dropped from the ordering.

    Parsing fails closed: a core component that is not a bare integer (`0.2x.0`)
    and a fourth core component (`0.1.0.9`) are both errors rather than being
    silently reinterpreted, so a typo'd manifest is refused instead of installed
    under a rule its author never wrote.
    """
    malformed = ManifestCompatibilityError(
        f"'{version}' is not a valid version: expected MAJOR[.MINOR[.PATCH]]"
    )
    match = _VERSION_CORE_AND_SUFFIX.match(version.strip())
    if match is None:
        raise malformed
    parts = [part.strip() for part in match.group("core").split(".")]
    if len(parts) > _MAX_VERSION_COMPONENTS:
        raise malformed
    if not all(_VERSION_COMPONENT.match(part) for part in parts):
        raise malformed
    components = [int(part) for part in parts]
    components.extend([0] * (_MAX_VERSION_COMPONENTS - len(components)))
    return components[0], components[1], components[2]


def _parse_bound(term: str) -> _VersionBound:
    """Parse one range term (`>=0.1.0`, `<1.0`, or a bare `0.1.0`) into a bound."""
    for comparator in _COMPARATOR_TESTS:
        if term.startswith(comparator):
            version = term[len(comparator) :].strip()
            return _VersionBound(comparator, version, _parse_version(version))
    if not term[:1].isdigit():
        raise ManifestCompatibilityError(
            f"'{term}' is not a supported compatibility term: expected a bare version "
            f"or one of {', '.join(_COMPARATOR_TESTS)} followed by a version"
        )
    # A bare version is the range's lower bound — the field names the version a
    # pack is supported *from*, and leaving the upper end open is what keeps a
    # pack valid across platform minor releases.
    return _VersionBound(">=", term, _parse_version(term))


def _parse_compatibility_range(
    declaration: str, field_name: str = "supported_artalized_version"
) -> list[_VersionBound]:
    """Parse a comma-separated compatibility declaration into its bounds.

    `field_name` is only the manifest field a refusal names, so every field that
    shares this grammar reports itself rather than `supported_artalized_version`.
    """
    terms = [term.strip() for term in declaration.split(",") if term.strip()]
    if not terms:
        raise ManifestCompatibilityError(
            f"{field_name} is declared but names no version; "
            "omit the field entirely to support every version"
        )
    return [_parse_bound(term) for term in terms]


def format_compatibility_range(declaration: str) -> str:
    """Render a declared compatibility range in its normalized comparator form.

    A bare version renders as the lower bound it is read as, so a refusal message
    states the rule that was actually applied.

    Args:
        declaration: Raw `supported_artalized_version` value from a manifest.

    Returns:
        The normalized range, e.g. `>=0.1.0` or `>=0.1.0, <1.0.0`.

    Raises:
        ManifestCompatibilityError: If the declaration cannot be parsed.
    """
    bounds = _parse_compatibility_range(declaration)
    return ", ".join(f"{bound.comparator}{bound.version}" for bound in bounds)


def check_version_compatibility(manifest: dict, artalized_version: str) -> bool:
    """Return True if artalized_version falls inside the manifest's supported range.

    A pack declares the platform versions it supports as a range in
    `supported_artalized_version`: one or more comma-separated comparator terms
    (`>=`, `>`, `<=`, `<`) that all have to hold, for example `>=0.1.0, <1.0.0`.
    A bare version is read as an open-ended lower bound, so an existing `0.1.0`
    declaration means `>=0.1.0` and stays valid as the platform moves forward.
    A manifest that declares no compatibility at all accepts every version.

    Bounds compare as ordered `(major, minor, patch)` triples, so every component
    an author writes is enforced: `>=0.1.5` refuses a platform running 0.1.0, and
    `<=0.5.0` refuses one running 0.5.9. An omitted component reads as 0, so an
    author who means "all of 0.5" writes `<0.6.0` rather than `<=0.5.0`.

    Args:
        manifest: Parsed manifest.json dict from a pack.
        artalized_version: Running Artalized platform version string.

    Returns:
        True if compatible, False otherwise.

    Raises:
        ManifestCompatibilityError: If the declaration cannot be parsed.
    """
    declaration = manifest.get("supported_artalized_version")
    if not declaration:
        return True
    return version_satisfies_range(str(declaration), artalized_version)


def version_satisfies_range(
    declaration: str, version: str, field_name: str = "supported_artalized_version"
) -> bool:
    """Return True if `version` falls inside the comparator range `declaration`.

    One leading `v` is stripped (`v0.28.2` reads as `0.28.2`), and a `-<sha>` or
    `+<build>` suffix takes no part in the ordering, so only the release part of a
    build identity is compared: a commit sha has no order to compare. A release
    candidate `X.Y.ZrcN` likewise compares as X.Y.Z.

    Raises:
        ManifestCompatibilityError: If the range or the version cannot be parsed.
    """
    bounds = _parse_compatibility_range(declaration, field_name)
    release_version = _RELEASE_CANDIDATE_VERSION.sub(
        r"\g<release>", version.strip().removeprefix("v")
    )
    actual = _parse_version(release_version)
    return all(_COMPARATOR_TESTS[bound.comparator](actual, bound.ordinal) for bound in bounds)


@dataclass(frozen=True)
class SupportedBuildIdentity:
    """A pack's declared range of compatible builds of the tool that wrote its sources.

    `range` is a `supported_artalized_version`-style comparator range over the build
    identity a project's deployed manifest records. `remedy` is the pack author's
    own consumer-side text for a project outside that range; the platform names no
    tool, so the tool-specific wording lives in the pack.
    """

    range: str
    remedy: str | None


_SUPPORTED_BUILD_IDENTITY_FIELD = "supported_build_identity"


def parse_supported_build_identity(manifest: dict, pack_name: str) -> SupportedBuildIdentity | None:
    """Read and validate a manifest's optional `supported_build_identity` declaration.

    Returns None when the manifest declares none. Parsing fails closed, so a
    malformed declaration refuses the pack rather than being read as "no range".

    Raises:
        ManifestCompatibilityError: If the value is not an object, `range` is
            missing, empty or unparseable, or `remedy` is not a string.
    """
    if _SUPPORTED_BUILD_IDENTITY_FIELD not in manifest:
        return None
    declared = manifest[_SUPPORTED_BUILD_IDENTITY_FIELD]
    prefix = f"Pack '{pack_name}' {_SUPPORTED_BUILD_IDENTITY_FIELD}"
    if not isinstance(declared, dict):
        raise ManifestCompatibilityError(
            f"{prefix} must be an object with a 'range' and an optional 'remedy'"
        )
    range_text = declared.get("range")
    if not isinstance(range_text, str) or not range_text.strip():
        raise ManifestCompatibilityError(f"{prefix} must declare a non-empty string 'range'")
    remedy = declared.get("remedy")
    if remedy is not None and not isinstance(remedy, str):
        raise ManifestCompatibilityError(f"{prefix} 'remedy' must be a string when declared")
    try:
        _parse_compatibility_range(range_text, f"{_SUPPORTED_BUILD_IDENTITY_FIELD}.range")
    except ManifestCompatibilityError as exc:
        raise ManifestCompatibilityError(f"{prefix} 'range' is invalid: {exc}") from exc
    return SupportedBuildIdentity(range=range_text.strip(), remedy=remedy or None)


def parse_pack_version(version: str) -> tuple[int, int, int]:
    """Parse a pack's own `version` into a comparable ordinal triple.

    A pack version is a single version string, never a comparator range: it is
    a self-declaration of "which revision am I", and a range cannot answer
    that. It shares the platform's ordinal-triple parser so `1.2` and `1.2.0`
    order identically wherever a version is compared in this codebase.

    Args:
        version: Raw `version` value from a pack manifest.

    Returns:
        The (major, minor, patch) triple the version orders by.

    Raises:
        PackVersionError: If the string is not a plain MAJOR[.MINOR[.PATCH]]
            version.
    """
    try:
        return _parse_version(version)
    except ManifestCompatibilityError as exc:
        raise PackVersionError(f"'version' must be a plain version, not a range: {exc}") from exc


def read_pack_version(pack_dir: Path, pack_name: str) -> str:
    """Return the `version` a pack source declares, refusing anything unusable.

    Args:
        pack_dir: Directory holding the pack source (contains manifest.json).
        pack_name: Name the pack is being installed under, for the message.

    Returns:
        The declared version exactly as the author wrote it.

    Raises:
        DeploymentError: If the manifest is missing or unreadable.
        PackVersionError: If `version` is absent, is not a string, or is not a
            plain MAJOR[.MINOR[.PATCH]] version.
    """
    manifest_path = pack_dir / "manifest.json"
    if not manifest_path.exists():
        raise DeploymentError(f"Pack '{pack_name}' is missing manifest.json at {manifest_path}")
    try:
        with manifest_path.open() as f:
            manifest = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise DeploymentError(
            f"Pack '{pack_name}' has an unreadable manifest.json at {manifest_path}: {exc}"
        ) from exc

    declared = manifest.get("version")
    if declared is None:
        raise PackVersionError(
            f"Pack '{pack_name}' declares no 'version' in {manifest_path}. An "
            "installed pack ships on its own release cadence, so its manifest "
            "must name the revision it is -- add a 'version' such as \"1.0.0\"."
        )
    if not isinstance(declared, str) or not declared.strip():
        raise PackVersionError(
            f"Pack '{pack_name}' declares 'version' as {declared!r} in "
            f"{manifest_path}; it must be a non-empty version string."
        )

    version = declared.strip()
    parse_pack_version(version)
    return version


def _read_deployed_pack_identity(pack_root: Path) -> str | None:
    """Return the `name` field of an already-deployed pack's manifest, or None.

    Used to detect the AC-005 collision case: a pack deploy targets an existing
    pack namespace whose manifest declares a different pack identity. If the
    pack root does not exist, has no manifest.json, or the manifest cannot be
    parsed, this returns None (fresh install, no identity to enforce).

    Args:
        pack_root: Path to `.artalized/packs-fetched/<pack-name>/` in the target workspace.

    Returns:
        The deployed manifest's `name` field, or None if no usable identity exists.
    """
    manifest_path = pack_root / "manifest.json"
    if not manifest_path.exists():
        return None
    try:
        with manifest_path.open() as f:
            existing = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None
    name = existing.get("name")
    return name if isinstance(name, str) else None


def _read_deployed_pack_version(pack_root: Path) -> str | None:
    """Return the `version` an already-deployed pack's manifest declares, or None.

    This is the record the workspace keeps of which pack revision produced the
    assets it holds. It is not a new store: `deploy_pack_from_source` copies the
    source manifest into the pack namespace on every install, so the installed
    manifest already answers the question -- per pack, which is the only
    granularity that means anything given the namespace is purged and rewritten
    as one unit. `.artalized/pack-installs.json` records the same fact at
    workspace level for the declaration comparison.

    None means the question does not apply: no pack is installed under this
    name, or the one that is declares no usable version. Both read as "nothing
    to compare against", which makes the install a first install rather than an
    update.

    Args:
        pack_root: Path to `.artalized/packs-fetched/<pack-name>/` in the target workspace.

    Returns:
        The deployed manifest's `version`, or None when there is none to read.
    """
    manifest_path = pack_root / "manifest.json"
    if not manifest_path.exists():
        return None
    try:
        with manifest_path.open() as f:
            existing = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(existing, dict):
        return None
    version = existing.get("version")
    return version.strip() if isinstance(version, str) and version.strip() else None


def _classify_pack_update(
    pack_dir: Path, pack_root: Path, pack_name: str, declared_version: object
) -> ContractDiff | None:
    """Classify an install over an existing install of the same pack.

    Returns None whenever there is no update to classify: a first install, a
    pack whose installed or incoming manifest names no version, or a reinstall
    of the version already held. The author's version is the trigger -- an
    unchanged version is the author saying the revision did not move -- and the
    contract diff is what decides whether the move is safe, so a patch bump
    hiding a removed output field is caught just as a major bump is.

    Args:
        pack_dir: Directory holding the incoming pack source.
        pack_root: The pack's namespace in the target workspace.
        pack_name: Install name of the pack.
        declared_version: The raw `version` value the incoming manifest carries.

    Returns:
        The verdict on the update, or None when nothing is being updated.
    """
    installed_version = _read_deployed_pack_version(pack_root)
    incoming_version = (
        declared_version.strip()
        if isinstance(declared_version, str) and declared_version.strip()
        else None
    )
    if installed_version is None or incoming_version is None:
        return None
    if installed_version == incoming_version:
        return None
    return diff_pack_contracts(
        pack_name,
        installed_version,
        incoming_version,
        read_installed_contracts(pack_root),
        read_source_contracts(pack_dir),
    )


def deploy_pack(
    artalized_root: Path,
    pack_name: str,
    workspace_root: Path,
    artalized_version: str = ARTALIZED_VERSION,
) -> ArtifactInstallReport:
    """Deploy a named pack into the fetched-pack namespace of a target workspace.

    Reads the pack manifest, checks version compatibility, then copies
    everything into `.artalized/packs-fetched/<pack_name>/`:

      packs/<name>/manifest.json           →  .artalized/packs-fetched/<name>/manifest.json
      packs/<name>/capabilities.json       →  .artalized/packs-fetched/<name>/capabilities.json
      packs/<name>/contracts/<node>.json   →  .artalized/packs-fetched/<name>/nodes/<node>/contract.json
      packs/<name>/pipelines/<pl>.yaml     →  .artalized/packs-fetched/<name>/pipelines/<pl>.yaml
      packs/<name>/scripts/<file>          →  .artalized/packs-fetched/<name>/scripts/<file>

    The fetched-pack namespace isolates packs from each other by construction;
    the top-level `.artalized/nodes/` and `.artalized/pipelines/` directories,
    and the authored-pack namespace, are reserved for workspace-owned content
    and are never touched by the deploy mechanism.

    Source files in packs/ are never modified. Existing files in the pack
    namespace are overwritten.

    Args:
        artalized_root: Root of the Artalized repository (contains packs/).
        pack_name: Name of the pack directory under packs/.
        workspace_root: Root of the target workspace (receives .artalized/).
        artalized_version: Running Artalized version used for compatibility checks.

    Returns:
        Which pack was installed.

    Raises:
        DeploymentError: If the pack directory or manifest.json is missing.
        VersionCompatibilityError: If the running version falls outside the range the
            pack declares in supported_artalized_version.
        ManifestCompatibilityError: If that declared range cannot be parsed.
        CapabilityDeclarationError: If the pack's capabilities.json is malformed
            or names a handler the pack does not ship. Raised before any file is
            written, so a refused pack leaves the workspace untouched.
    """
    return deploy_pack_from_source(
        artalized_root / "packs" / pack_name,
        pack_name,
        workspace_root,
        artalized_version,
    )


def _resolve_pack_root_path(workspace_root: Path, pack_name: str) -> Path:
    """Return the pack's install directory, refusing a name that escapes the namespace.

    Args:
        workspace_root: Root of the target workspace.
        pack_name: Name the pack is installed under.

    Returns:
        The directory the pack is installed into.

    Raises:
        DeploymentError: If the name does not resolve to a directory directly
            inside `.artalized/packs-fetched/`.
    """
    packs_root = fetched_pack_source(workspace_root).resolve()
    pack_root = fetched_pack_root(workspace_root, pack_name)
    if pack_root.resolve().parent != packs_root:
        raise DeploymentError(
            f"Refusing to install pack '{pack_name}': the name must be a single "
            f"directory inside {packs_root}, but it resolves to {pack_root.resolve()}"
        )
    return pack_root


def deploy_pack_from_source(
    pack_dir: Path,
    pack_name: str,
    workspace_root: Path,
    artalized_version: str = ARTALIZED_VERSION,
    allow_breaking_update: bool = False,
    on_breaking_update: Callable[[ContractDiff], None] | None = None,
) -> ArtifactInstallReport:
    """Deploy a pack from an arbitrary source directory into a target workspace.

    The pack-source variant of `deploy_pack`: it takes the directory holding the
    pack rather than deriving it from the platform's own `packs/`. A pack fetched
    from a third-party origin is staged into a temporary directory and installed
    through this function, so it passes the same manifest, version-compatibility,
    pack-identity and capability-declaration gates a bundled pack receives instead
    of a parallel implementation of them.

    Args:
        pack_dir: Directory holding the pack source (contains manifest.json).
        pack_name: Name the pack is installed under in the workspace.
        workspace_root: Root of the target workspace (receives .artalized/).
        artalized_version: Running Artalized version used for compatibility checks.
        allow_breaking_update: Proceed with an update that breaks the installed
            node contracts. The operator's explicit opt-in, scoped to this one
            install.
        on_breaking_update: Called with the verdict when a breaking update is
            applied under that opt-in. It is called rather than returned for the
            reason the install report is returned at all: this module writes
            to nobody's stdout, and an operator who opted in still has to be
            told what the opt-in let through.

    Returns:
        Which pack was installed, for the caller to render. Returned rather
        than printed because this module runs below the CLI boundary and,
        under the server, inside a subprocess whose stdout nobody reads.

    Raises:
        DeploymentError: If the source directory or manifest.json is missing, or if
            `pack_name` does not resolve to a directory inside the workspace's pack
            namespace.
        VersionCompatibilityError: If the running version falls outside the range the
            pack declares in supported_artalized_version.
        ManifestCompatibilityError: If that declared range cannot be parsed.
        CapabilityDeclarationError: If the pack's capabilities.json is malformed
            or names a handler the pack does not ship.
        PackLineOfWorkError: If the manifest's `line_of_work` declaration is
            malformed (the message names the offending field path).
        PackUpdateSafetyError: If the pack is already installed at a different
            version and the incoming node contracts break the installed ones,
            unless `allow_breaking_update` is set. Raised before any file is
            written, so a refused update leaves the pack namespace byte-identical.
        StalePackNamespaceError: If the workspace still holds the retired
            `.artalized/prefabs/` namespace. Raised before any file is written, so
            the install never leaves a workspace split across both layouts.
    """
    refuse_stale_pack_namespace(workspace_root)

    # Defence in depth: this function removes the directory `pack_name` resolves
    # to before writing the fresh source, so a name that escapes the pack namespace
    # would destroy a directory the installer must never touch. The declaration
    # reader validates the name first; this check makes the escape unreachable for
    # any future caller that does not.
    pack_root = _resolve_pack_root_path(workspace_root, pack_name)

    if not pack_dir.exists():
        raise DeploymentError(f"Pack '{pack_name}' not found: expected directory at {pack_dir}")

    manifest_path = pack_dir / "manifest.json"
    if not manifest_path.exists():
        raise DeploymentError(f"Pack '{pack_name}' is missing manifest.json at {manifest_path}")

    with manifest_path.open() as f:
        manifest = json.load(f)

    if not check_version_compatibility(manifest, artalized_version):
        declared = format_compatibility_range(str(manifest.get("supported_artalized_version")))
        raise VersionCompatibilityError(
            f"Pack '{pack_name}' supports Artalized {declared}; running {artalized_version}"
        )
    # Fail fast: a malformed build range would otherwise only surface when a
    # pipeline of the pack first starts.
    parse_supported_build_identity(manifest, pack_name)
    # Fail fast before any write: a pack that needs a platform feature this
    # platform lacks would otherwise fail later with schema errors naming no cause.
    feature_refusal = requires_refusal(manifest, f"Pack '{pack_name}'")
    if feature_refusal is not None:
        raise PlatformFeatureError(feature_refusal)

    deployed_identity = _read_deployed_pack_identity(pack_root)
    source_identity = manifest.get("name")
    if (
        deployed_identity is not None
        and isinstance(source_identity, str)
        and deployed_identity != source_identity
    ):
        raise PackIdentityConflictError(
            f"Cannot install pack '{source_identity}' at '{pack_root}': "
            f"namespace already owned by pack '{deployed_identity}'. "
            "Re-installing the same pack is permitted; installing a different "
            "pack under an existing pack name is refused."
        )

    # AC-005 also forbids two separate target directories holding packs that
    # declare the same manifest name. The per-directory identity check above
    # only catches the same-directory variant; this second pass enumerates
    # every fetched and authored pack directory and refuses the install when
    # the incoming name matches a pack already deployed or authored under a
    # different directory. Authored packs are included because they are never
    # installed and so register no ownership the way a fetched pack does --
    # this scan is what catches a fetched pack quietly claiming an authored
    # pack's identity.
    if isinstance(source_identity, str):
        for label, directory in (
            (".artalized/packs-fetched", fetched_pack_source(workspace_root)),
            (".artalized/packs", authored_pack_source(workspace_root)),
        ):
            for installed_dir, installed_manifest in _iter_pack_manifests(directory):
                if directory == fetched_pack_source(workspace_root) and (
                    installed_dir == pack_name
                ):
                    continue
                if installed_manifest.get("name") == source_identity:
                    raise PackIdentityConflictError(
                        f"Cannot install pack '{source_identity}' at '{pack_root}': "
                        f"pack name '{source_identity}' is already installed under "
                        f"{label}/{installed_dir}/. Pack names must be unique "
                        "across the workspace."
                    )

    # Client-facing capability declarations are validated *before* anything is
    # written, so a pack whose declaration is malformed or names a handler it does
    # not ship is refused fail-fast rather than deployed into a state where a
    # client can address a capability that cannot be served. Dereferencing the
    # handler is part of the gate: parsing alone would accept a dangling name and
    # defer the failure to the first client invocation.
    validate_pack_capabilities(pack_dir, pack_name)

    # A launchable pipeline reaches the generated assistant skill through its purpose
    # and keywords (REQ-CLI-032), so a pack that ships one without them -- or with
    # text that is not a single capped line -- is refused before anything is written.
    launch_findings = pack_launch_metadata_problems(
        [*(pack_dir / "pipelines").glob("*.yaml"), *(pack_dir / "pipelines").glob("*.yml")]
    )
    if launch_findings:
        raise PackLaunchMetadataError(describe_launch_metadata_findings(pack_name, launch_findings))

    # The line-of-work declaration is data the server dereferences at query
    # time, so a malformed one is refused here, before anything is written.
    try:
        validate_pack_line_of_work(pack_dir, pack_name)
    except LineOfWorkDeclarationError as error:
        raise PackLineOfWorkError(str(error)) from error

    # The generator declaration drives a sandboxed command at run time, so a
    # malformed one is refused here, before anything is written.
    try:
        load_pack_generator(pack_dir, pack_name)
    except GeneratorDeclarationError as error:
        raise PackGeneratorError(str(error)) from error

    # An update that rewrites a node contract can break every pipeline resolving
    # against it while staying perfectly compatible with the platform, so the
    # contract diff is the last gate before the purge. Sitting here is what
    # gives the refusal its byte-identical guarantee for free -- nothing has
    # been written yet, and there is no snapshot to roll back.
    update = _classify_pack_update(pack_dir, pack_root, pack_name, manifest.get("version"))
    if update is not None and update.is_breaking():
        if not allow_breaking_update:
            raise PackUpdateSafetyError(update, BREAKING_UPDATE_OPT_IN_FLAG)
        if on_breaking_update is not None:
            on_breaking_update(update)

    # Reinstalls must not carry forward files that the source no longer ships
    # (AC-002). Purge the pack namespace first, then write the fresh source.
    if pack_root.exists():
        shutil.rmtree(pack_root)
    pack_root.mkdir(parents=True)
    shutil.copy2(manifest_path, pack_root / "manifest.json")

    capabilities_src = pack_dir / CAPABILITIES_FILENAME
    if capabilities_src.is_file():
        shutil.copy2(capabilities_src, pack_root / CAPABILITIES_FILENAME)

    contracts_src = pack_dir / "contracts"
    if contracts_src.exists():
        for src in sorted(contracts_src.iterdir()):
            if src.suffix == ".json":
                dest_dir = pack_root / "nodes" / src.stem
                dest_dir.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dest_dir / "contract.json")

    # REQ-PLATFORM-006: prefab node definitions ship
    # either as a flat `nodes/<name>.yaml` (deployed as `node.yaml` alongside
    # any co-located `contract.json`) or as a directory bundle
    # `nodes/<name>/` (deployed verbatim — the directory already contains
    # `node.yaml`, `contract.json`, `context.md`, and a `scripts/` subtree).
    nodes_src = pack_dir / "nodes"
    if nodes_src.exists():
        for src in sorted(nodes_src.iterdir()):
            if src.is_dir():
                dest_dir = pack_root / "nodes" / src.name
                if dest_dir.exists():
                    shutil.rmtree(dest_dir)
                shutil.copytree(src, dest_dir)
            elif src.suffix in (".yaml", ".yml"):
                dest_dir = pack_root / "nodes" / src.stem
                dest_dir.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dest_dir / "node.yaml")

    # Pipeline engine discovers context by convention: `<stem>.yaml` pairs
    # with `<stem>.context.md` co-located in the same directory. Both
    # sibling files must travel alongside the YAML during deployment or the
    # convention silently breaks in the deployed workspace. `<stem>.config.json`
    # is the same convention for a pipeline's own declared config settings
    # (REQ-PIPELINE-055 AC-001, REQ-EXTENSION-034): the engine resolves it
    # relative to the DEPLOYED pipeline path, so a pack whose pipeline
    # declares a `when:` gate or a config-driven input would otherwise fail
    # pipeline-startup validation in every deployed workspace despite the
    # pack's own source tree carrying the sibling correctly. `<stem>.exercises.json`
    # (REQ-PLATFORM-060) is the named-exercises sibling, validated at startup too.
    pipelines_src = pack_dir / "pipelines"
    if pipelines_src.exists():
        dest_pipelines = pack_root / "pipelines"
        dest_pipelines.mkdir(parents=True, exist_ok=True)
        for src in sorted(pipelines_src.iterdir()):
            if (
                src.suffix in (".yaml", ".yml")
                or src.name.endswith(".context.md")
                or src.name.endswith(".config.json")
                or src.name.endswith(".exercises.json")
            ):
                shutil.copy2(src, dest_pipelines / src.name)

    # A build overlay (REQ-EXTENSION-133) is the pack's own tree for the workspaces whose config
    # selects it: its pipelines, their siblings and their bindings travel verbatim, so the resolver
    # finds them beside the default build in the deployed pack. A session record is a generation
    # by-product no run reads, so it stays behind like it does for the default build.
    builds_src = pack_dir / BUILDS_DIRECTORY
    if builds_src.is_dir():
        shutil.copytree(
            builds_src,
            pack_root / BUILDS_DIRECTORY,
            ignore=shutil.ignore_patterns("*.sessions.json"),
        )

    scripts_src = pack_dir / "scripts"
    if scripts_src.exists():
        dest_scripts = pack_root / "scripts"
        dest_scripts.mkdir(parents=True, exist_ok=True)
        # Copied as a subtree rather than a flat listing: a node script may invoke
        # a helper the pack vendors beside it, and a pack whose scripts/ carried
        # only top-level files would land a wrapper whose target never arrived.
        for src in sorted(scripts_src.rglob("*")):
            if not src.is_file():
                continue
            destination = dest_scripts / src.relative_to(scripts_src)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, destination)

    # Deploy the binding-layer artifacts into the pack's own namespace
    # (REQ-PLATFORM-046): ``contracts/<name>.json``, ``mock-workflows/<name>.yaml``
    # and ``bindings/*.binding.yaml`` land under ``pack_root``, exactly like
    # ``nodes/``, ``pipelines/`` and ``scripts/`` above, rather than in a flat
    # workspace-global directory keyed by bare filename. The pack's own
    # namespace already isolates two packs shipping the same filename, so this
    # needs no collision gate and no ownership record -- a reinstall simply
    # overwrites the pack's own copy, and removing the pack (the purge above)
    # removes its artifacts with it. A flat ``.artalized/<directory>/`` file
    # remains available as a workspace-level override an install never writes
    # to or reads from (:func:`binding.resolve_workspace_artifact`).
    for directory, suffixes in WORKSPACE_GLOBAL_DIRECTORIES.items():
        source_dir = pack_dir / directory
        if not source_dir.exists():
            continue
        dest_dir = pack_root / directory
        dest_dir.mkdir(parents=True, exist_ok=True)
        for src in sorted(source_dir.iterdir()):
            if src.is_file() and src.name.endswith(suffixes):
                shutil.copy2(src, dest_dir / src.name)

    return ArtifactInstallReport(pack=pack_name)


# Pack-listing helpers. Kept structurally identical to `server/artalized_server/packs.py`
# because the server and pipeline engine are independent packages that integrate
# only through the CLI/subprocess contract (REQ-SERVER-016), not by importing each
# other's code. Any change here must be mirrored in the server copy.


def _iter_pack_manifests(packs_dir: Path):
    """Yield `(directory_name, manifest_dict)` for every readable manifest under packs_dir.

    Directories without a manifest, or whose manifest cannot be parsed, are
    skipped silently. The iterator walks entries in sorted order so downstream
    projections are deterministic.
    """
    if not packs_dir.exists():
        return
    for entry in sorted(packs_dir.iterdir()):
        if not entry.is_dir():
            continue
        manifest_path = entry / "manifest.json"
        if not manifest_path.exists():
            continue
        try:
            with manifest_path.open() as f:
                manifest = json.load(f)
        except (OSError, json.JSONDecodeError):
            continue
        yield entry.name, manifest


def _project_manifest(manifest: dict) -> dict | None:
    """Project a manifest to the public pack-listing shape, or None if unusable.

    The returned dict always contains `name` and contains `version` and
    `supported_artalized_version` only when the manifest declares them —
    clients detect absence via `in`, not a null sentinel.

    `version` is the pack's own revision and `supported_artalized_version` is
    the range of platforms it runs on. They answer different questions and are
    reported as separate fields, so a client never has to present one as the
    other.
    """
    name = manifest.get("name")
    if not isinstance(name, str):
        return None
    entry: dict = {"name": name}
    pack_version = manifest.get("version")
    if pack_version is not None:
        entry["version"] = pack_version
    supported = manifest.get("supported_artalized_version")
    if supported is not None:
        entry["supported_artalized_version"] = supported
    return entry


def list_installed_packs(workspace_root: Path) -> list[dict]:
    """Return the set of packs a workspace holds itself, enumerated from the filesystem.

    Walks both `.artalized/packs/*/manifest.json` (authored) and
    `.artalized/packs-fetched/*/manifest.json` (fetched) in the target
    workspace and returns one entry per readable manifest, authored packs
    first. Pack directories without a manifest (or with an unreadable one) are
    skipped silently — the filesystem is the record, and corrupt entries are
    simply not returned. A name held in both directories is refused at
    install time (AC-005), so it cannot occur here in practice; were it to,
    the authored entry wins, consistent with the per-file layering order.

    No separate installed-packs registry file is consulted; discovery is purely
    filesystem-based per AC-006.

    Each entry also carries `"vendored": true` (REQ-PLATFORM-037 AC-004) when
    the pack's directory name was vendored -- taken over from a fetched,
    origin-pinned copy into the workspace's authored namespace -- so a
    vendored pack is never indistinguishable from the pristine pack it was
    forked from wherever this listing is shown.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        List of `{"name": str, "version"?: str,
        "supported_artalized_version"?: str, "vendored"?: true}` dicts, sorted
        by `name`. Each optional field is present only when applicable. Empty
        list if no packs are held.
    """
    by_name: dict[str, dict] = {}
    for packs_dir in (
        authored_pack_source(workspace_root),
        fetched_pack_source(workspace_root),
    ):
        for directory_name, manifest in _iter_pack_manifests(packs_dir):
            entry = _project_manifest(manifest)
            if entry is None:
                continue
            if is_vendored_pack(workspace_root, directory_name):
                entry["vendored"] = True
            by_name.setdefault(entry["name"], entry)
    return [by_name[name] for name in sorted(by_name)]


def list_available_packs(artalized_root: Path) -> list[dict]:
    """Return the set of packs available for installation from an Artalized project.

    Source-side equivalent of `list_installed_packs`: reads
    `<artalized_root>/packs/*/manifest.json` and powers the server API for
    available-pack discovery per AC-008.

    Args:
        artalized_root: Root of the Artalized repository (contains `packs/`).

    Returns:
        List of `{"name": str, "supported_artalized_version"?: str}` dicts,
        sorted by `name`. `supported_artalized_version` is present only when
        the manifest declares it. Pack directories without a readable
        manifest are skipped.
    """
    packs_dir = artalized_root / "packs"
    available: list[dict] = []
    for _, manifest in _iter_pack_manifests(packs_dir):
        entry = _project_manifest(manifest)
        if entry is not None:
            available.append(entry)
    return available


def first_party_installs(
    workspace_root: Path,
    artalized_root: Path,
    declared_third_party: Collection[str] = (),
) -> list[str]:
    """Return the installed pack directories *artalized_root* also ships.

    These are the stale copies: the pack now resolves from the platform, so the
    workspace copy is a snapshot that can only drift. Sorted so the prune and
    its report are deterministic.

    A name the workspace declares with an origin is never one of them, however
    the platform happens to name its own packs. A directory name alone cannot
    tell a leftover platform copy from a third-party pack the declaration asked
    for, and deleting the latter destroys a pack the operator explicitly named.
    The shadow is refused at declaration-read time instead
    (`resolve_missing_packs`), which is a message rather than a deletion.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).
        artalized_root: Root whose `packs/` names the first-party packs.
        declared_third_party: Names the workspace declares with an origin.

    Returns:
        Sorted names of the stale first-party copies.
    """
    packs_dir = fetched_pack_source(workspace_root)
    if not packs_dir.is_dir():
        return []
    first_party = set(list_packs(artalized_root)) - set(declared_third_party)
    return sorted(
        entry.name for entry in packs_dir.iterdir() if entry.is_dir() and entry.name in first_party
    )


def prune_first_party_installs(
    workspace_root: Path,
    artalized_root: Path,
    declared_third_party: Collection[str] = (),
) -> FirstPartyPruneReport:
    """Remove stale first-party pack copies from a workspace.

    Deleting a pack's namespace (`shutil.rmtree`) removes its contracts, mock
    workflows and binding profiles with it -- they live inside that namespace
    now (REQ-PLATFORM-046), so no separate release pass or ownership record
    is needed to track what a pruned pack leaves behind.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).
        artalized_root: Root whose `packs/` names the first-party packs. It is
            passed rather than derived so one install command decides "which
            packs are the platform's" exactly once.
        declared_third_party: Names the workspace declares with an origin, which
            are never pruned however the platform names its own packs.

    Returns:
        The packs removed. Empty for a workspace that holds no first-party
        copy, which is the ordinary case and costs one directory listing.
    """
    pruned = first_party_installs(workspace_root, artalized_root, declared_third_party)
    if not pruned:
        return FirstPartyPruneReport()

    packs_dir = fetched_pack_source(workspace_root)
    for pack_name in pruned:
        shutil.rmtree(packs_dir / pack_name)

    return FirstPartyPruneReport(pruned=pruned)


def deploy_selected(
    artalized_root: Path,
    workspace_root: Path,
    include: list[str] | None = None,
    artalized_version: str = ARTALIZED_VERSION,
    sources: Mapping[str, Path] | None = None,
    declared_third_party: Collection[str] = (),
    on_prune: Callable[[FirstPartyPruneReport], None] | None = None,
    allow_breaking_update: bool = False,
) -> DeploymentOutcome:
    """Deploy one or more third-party packs to a target workspace.

    Only a pack that declares an origin is installed. A pack the running
    platform ships resolves from the platform at run time and is refused here
    rather than copied, so `.artalized/packs-fetched/` holds third-party packs
    only and every pack in it is independently versioned. A stale first-party copy a
    previous install left behind is pruned in the same pass, before anything is
    written, so the release it triggers is visible to each install's collision
    gate.

    `include` of None means "every staged origin", which is the whole installable
    set now that bundled packs are not installed.

    `sources` carries packs that were fetched from a third-party origin and
    already staged on disk. A name present there is installed from its staged
    directory, which is what lets a pack released in its own repository be
    installed at all.

    Args:
        artalized_root: Root of the Artalized repository (contains packs/).
        workspace_root: Root of the target workspace (receives .artalized/).
        include: Optional list of pack names to deploy. None deploys every
            staged origin.
        artalized_version: Running Artalized version used for compatibility checks.
        sources: Optional mapping of pack name to an already-staged source
            directory.
        declared_third_party: Names the workspace declares with an origin. They
            are never pruned, however the platform names its own packs.
        on_prune: Called with the prune report the moment the prune completes,
            before the first install runs. The prune deletes directories, so
            the operator has to learn about it even when a later install
            raises and the returned outcome never arrives.
        allow_breaking_update: Proceed with an update whose node contracts break
            the installed ones. It applies to the packs this call installs and
            to nothing else in the workspace, which is what keeps the opt-in
            per pack rather than workspace-wide.

    Returns:
        The pack names that were successfully deployed, which packs were
        installed, what the first-party prune removed, and any breaking
        update the opt-in let through -- aggregated so one caller can render
        every outcome on one channel.

    Raises:
        FirstPartyPackInstallError: If any named pack is shipped by the running
            platform. Raised before anything is written.
        DeploymentError: If any named pack is unavailable or misconfigured.
        VersionCompatibilityError: If any pack fails the version check.
        PackUpdateSafetyError: If any pack's update breaks its installed node
            contracts and `allow_breaking_update` is not set.
    """
    staged_sources = dict(sources or {})

    first_party = set(list_packs(artalized_root))
    to_deploy = list(staged_sources) if include is None else include

    # Checked against what will actually be installed, not against the caller's
    # selection: `include=None` means "every staged origin", and that set is as
    # capable of shadowing a platform pack as an explicit list is. It runs before
    # the missing-origin check because "this pack needs no install" is the more
    # specific and more actionable answer for a first-party name.
    refused = [name for name in to_deploy if name in first_party]
    if refused:
        raise FirstPartyPackInstallError(refused)

    if include is not None:
        missing = [name for name in include if name not in staged_sources]
        if missing:
            raise DeploymentError(_missing_origin_message(Path(workspace_root), missing))

    # Every pack reaching this function is installed from a declared origin, so
    # every one of them must name its own revision. It is read before the prune
    # rather than inside the install loop so a pack with no `version` costs the
    # workspace nothing: no directory is removed and no earlier pack in the
    # selection is half-installed before the refusal lands.
    versions = {name: read_pack_version(staged_sources[name], name) for name in to_deploy}

    prune_report = prune_first_party_installs(workspace_root, artalized_root, declared_third_party)
    if on_prune is not None:
        on_prune(prune_report)

    artifact_reports: list[ArtifactInstallReport] = []
    breaking_updates: list[ContractDiff] = []
    for name in to_deploy:
        artifact_reports.append(
            deploy_pack_from_source(
                staged_sources[name],
                name,
                workspace_root,
                artalized_version,
                allow_breaking_update=allow_breaking_update,
                on_breaking_update=breaking_updates.append,
            )
        )

    return DeploymentOutcome(
        deployed=list(to_deploy),
        artifact_reports=artifact_reports,
        prune_report=prune_report,
        versions=versions,
        breaking_updates=breaking_updates,
    )
