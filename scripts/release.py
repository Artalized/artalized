#!/usr/bin/env python3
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
#
# Coordinated (lockstep) release helper (see doc/release.md, requirements/platform/REQ-PLATFORM-029.md
# and REQ-PLATFORM-071).
#
# A release publishes one Python distribution, `artalized`, built by platform-dist/ from the
# server, pipeline engine and CLI packages plus the allowlisted packs. The component projects
# (server/, cli/, pipeline/, packs-dist/) stay for development and independent testing; none of
# them is a release artifact, and `--build` refuses a dist directory that holds one.
#
# One version number is applied to every pyproject.toml and every first-party pack manifest
# together -- an operator states the platform version they run without inspecting each
# package separately (AC-004).
#
# This script never publishes anything itself. `--build` produces the wheel/sdist locally
# (no network, no external side effect); the actual `gh release create` command that creates
# a real, permanent tag and release on the existing origin repository is printed by
# `--print-gh-command` for a maintainer to run deliberately, never executed here. Where this checkout holds the
# private overlap check, it is printed only when that check passes on HEAD and on every asset,
# which needs the check's inputs in the environment.
#
# The root `VERSION` file (plain X.Y.Z) is the single version source (REQ-PLATFORM-056):
# every pyproject.toml, every first-party pack manifest (version and the pre-1.0
# `supported_artalized_version` range derived from it) are derived from it by `--version`, and
# `--check` fails when any of them disagrees. The Flutter client carries its own version in its
# own repository (REQ-PLATFORM-080).
#
# Usage:
#   scripts/release.py --check                       # fail when any component disagrees with VERSION
#   scripts/release.py --version X.Y.Z --stamp-changelog  # bump, then rename '## Unreleased' (pre-tag step)
#   scripts/release.py --version X.Y.Z              # bump every versioned file
#   scripts/release.py --version X.Y.Z --build       # bump, then build wheel+sdist for each
#   scripts/release.py --version X.Y.Z --print-gh-command  # print (never run) the publish command

from __future__ import annotations

import argparse
import datetime
import functools
import hashlib
import importlib.util
import json
import re
import shlex
import subprocess
import sys
import types
from pathlib import Path


def _load_release_naming():
    """Load the distribution name and version grammar (scripts/release_naming.py) by path."""
    spec = importlib.util.spec_from_file_location(
        "release_naming", Path(__file__).resolve().parent / "release_naming.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_release_naming = _load_release_naming()

_REPO_ROOT = Path(__file__).resolve().parent.parent
_VERSION_SOURCE_FILENAME = "VERSION"
_CHANGELOG_FILENAME = "CHANGELOG.md"
# The one distribution a release publishes (REQ-PLATFORM-071).
RELEASE_DISTRIBUTION = _release_naming.RELEASE_DISTRIBUTION
# Every pyproject.toml whose version moves in lockstep with VERSION and whose licence is checked.
_COMPONENTS = ("server", "cli", "pipeline", "packs-dist", "platform-dist")
_DISTRIBUTION_NAMES = {
    "server": "artalized-server",
    "cli": "artalized-cli",
    "pipeline": "artalized-pipeline",
    "packs-dist": "artalized-packs",
    "platform-dist": RELEASE_DISTRIBUTION,
}

# The one project a release builds (REQ-PLATFORM-071).
_RELEASE_PROJECT = "platform-dist"

# The one-command installer in scripts/ (REQ-PLATFORM-071 AC-004), attached to every release so
# `releases/latest/download/install.sh` always serves the current one.
INSTALLER_NAME = "install.sh"

# A wheel or sdist of a development component, under either filename spelling: none of these
# is ever a release artifact.
_COMPONENT_ARTIFACT_RE = re.compile(r"^artalized[-_](server|pipeline|cli|packs)-\d.*\.(whl|tar\.gz)$")

# First-party pack manifests carry the platform's version too. Nothing enforces it at
# run time -- a first-party pack is never installed, so no version gate ever reads it --
# but the value is served over the public API and rendered in the UI's pack list, so a
# stale 0.1.0 next to a 0.4.0 platform is a user-visible lie. Underscore-prefixed
# directories are authoring scaffolds, not packs: the pack lister skips them, and their
# version is a starting value for someone else's pack rather than one of ours.
_PACK_SOURCE_DIRNAME = "packs"
_MANIFEST_VERSION_LINE_RE = re.compile(r'^(\s*)"version"\s*:\s*"([^"]+)"', re.MULTILINE)
_MANIFEST_RANGE_LINE_RE = re.compile(
    r'^(\s*)"supported_artalized_version"\s*:\s*"([^"]+)"', re.MULTILINE
)

# The version source is plain X.Y.Z: pre-release suffixes are not part of a public release
# version.
_SOURCE_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
# A release candidate (REQ-PLATFORM-079) is the plain source version plus `rcN`: it is a
# distribution version only, never written to the VERSION source or any other file.
_RELEASE_CANDIDATE_RE = re.compile(r"^(\d+\.\d+\.\d+)rc(\d+)$")
_UNRELEASED_HEADING_RE = re.compile(r"^## Unreleased[ \t]*$", re.MULTILINE)

# Rejects typos like "0.2.0-typo" before touching any file.
_VERSION_RE = re.compile(rf"^{_release_naming.VERSION_PATTERN}$")

_VERSION_LINE_RE = re.compile(r'^version\s*=\s*"([^"]+)"\s*$', re.MULTILINE)

# Same regex-over-raw-text approach as _VERSION_LINE_RE above, rather than a tomllib/tomli
# dependency (REQ-PLATFORM-042 AC-005): matches a PEP 639 SPDX-expression `license = "..."`
# line in a component's [project] table.
_LICENSE_LINE_RE = re.compile(r'^license\s*=\s*"([^"]+)"\s*$', re.MULTILINE)


class ReleaseError(Exception):
    """Raised for any validation failure -- no file is modified once this is raised."""


def validate_version(version: str) -> None:
    if not _VERSION_RE.match(version):
        raise ReleaseError(
            f"'{version}' is not a valid version -- expected a plain PEP 440-style "
            "release such as '0.1.0' or '0.1.0rc1'"
        )


def split_release_candidate(version: str) -> tuple[str, int | None]:
    """Split a distribution version into its plain X.Y.Z and its release-candidate number.

    `0.1.0` gives `("0.1.0", None)` and `0.1.0rc2` gives `("0.1.0", 2)`; anything else is
    refused, so a tag can only ever name a final release or a release candidate.
    """
    candidate = _RELEASE_CANDIDATE_RE.match(version)
    if candidate is not None:
        return candidate.group(1), int(candidate.group(2))
    if _SOURCE_VERSION_RE.match(version):
        return version, None
    raise ReleaseError(f"'{version}' is neither a plain 'X.Y.Z' release nor an 'X.Y.ZrcN' release candidate")


def apply_release_candidate_version(version: str, repo_root: Path = _REPO_ROOT) -> None:
    """Stamp a release candidate's `X.Y.ZrcN` onto the release distribution alone.

    The VERSION source, the component projects, the pack manifests and the client keep the plain
    X.Y.Z the tagged commit carries; only the one built distribution is a release candidate.
    """
    _base_version, candidate = split_release_candidate(version)
    if candidate is None:
        raise ReleaseError(f"'{version}' is not a release candidate -- expected 'X.Y.ZrcN'")
    write_version(_RELEASE_PROJECT, version, repo_root)


def component_pyproject(component: str, repo_root: Path = _REPO_ROOT) -> Path:
    return repo_root / component / "pyproject.toml"


def read_version(component: str, repo_root: Path = _REPO_ROOT) -> str:
    pyproject_path = component_pyproject(component, repo_root)
    content = pyproject_path.read_text(encoding="utf-8")
    match = _VERSION_LINE_RE.search(content)
    if match is None:
        raise ReleaseError(f"no version = \"...\" line found in {pyproject_path}")
    return match.group(1)


def read_license(component: str, repo_root: Path = _REPO_ROOT) -> str | None:
    """Return a component's declared `license = "..."` value, or None if absent.

    Absent (rather than raising) is deliberate: an undeclared licence is exactly the
    condition `validate_licenses` below needs to detect and report by component name,
    not an error in reading the file itself.
    """
    pyproject_path = component_pyproject(component, repo_root)
    content = pyproject_path.read_text(encoding="utf-8")
    match = _LICENSE_LINE_RE.search(content)
    return match.group(1) if match else None


def validate_licenses(repo_root: Path = _REPO_ROOT) -> None:
    """Raise if any published distribution declares no licence.

    Derives the component set from `_COMPONENTS` (REQ-PLATFORM-042 AC-005) rather than a
    hard-coded list, so a newly added distribution is covered automatically. Every
    component is checked before raising, so the error names every gap at once rather than
    stopping at the first one.
    """
    missing = [
        component
        for component in _COMPONENTS
        if not (read_license(component, repo_root) or "").strip()
    ]
    if missing:
        raise ReleaseError(
            "the following distributions declare no licence in their pyproject.toml "
            f"[project] table: {', '.join(missing)}"
        )


def check_versions_in_sync(repo_root: Path = _REPO_ROOT) -> str:
    """Return the current shared version, or raise if the components disagree.

    Drift across the files means a prior release bump was only partially applied --
    surfacing that immediately is cheaper than silently overwriting it.
    """
    versions = {component: read_version(component, repo_root) for component in _COMPONENTS}
    distinct = set(versions.values())
    if len(distinct) > 1:
        detail = ", ".join(f"{component}={version}" for component, version in versions.items())
        raise ReleaseError(f"pyproject.toml versions are out of sync ({detail}) -- fix by hand before releasing")
    return next(iter(distinct))


def write_version(component: str, version: str, repo_root: Path = _REPO_ROOT) -> None:
    pyproject_path = component_pyproject(component, repo_root)
    content = pyproject_path.read_text(encoding="utf-8")
    new_content, count = _VERSION_LINE_RE.subn(f'version = "{version}"', content, count=1)
    if count != 1:
        raise ReleaseError(f"no version = \"...\" line found in {pyproject_path}")
    pyproject_path.write_text(new_content, encoding="utf-8")


def first_party_pack_manifests(repo_root: Path = _REPO_ROOT) -> list[Path]:
    """Return every shipped pack's manifest, sorted, skipping authoring scaffolds."""
    pack_source = repo_root / _PACK_SOURCE_DIRNAME
    if not pack_source.is_dir():
        raise ReleaseError(f"no pack source directory at {pack_source}")
    return sorted(
        manifest
        for pack in pack_source.iterdir()
        if pack.is_dir() and not pack.name.startswith("_")
        for manifest in [pack / "manifest.json"]
        if manifest.is_file()
    )


def pack_range_manifests(repo_root: Path = _REPO_ROOT) -> list[Path]:
    """Return every manifest whose compatibility range follows the platform version.

    Besides the shipped packs that is the authoring template: a pack made from it must install on
    the platform it came with. Its own version stays the starting value for the new pack.
    """
    template = repo_root / _PACK_SOURCE_DIRNAME / "_templates" / "manifest.json"
    return first_party_pack_manifests(repo_root) + ([template] if template.is_file() else [])


def read_pack_version(manifest_path: Path) -> str:
    content = manifest_path.read_text(encoding="utf-8")
    match = _MANIFEST_VERSION_LINE_RE.search(content)
    if match is None:
        raise ReleaseError(f'no "version": "..." entry found in {manifest_path}')
    return match.group(2)


def write_pack_version(manifest_path: Path, version: str) -> None:
    """Rewrite a manifest's version line in place, preserving its exact formatting."""
    content = manifest_path.read_text(encoding="utf-8")
    new_content, count = _MANIFEST_VERSION_LINE_RE.subn(
        lambda match: f'{match.group(1)}"version": "{version}"', content, count=1
    )
    if count != 1:
        raise ReleaseError(f'no "version": "..." entry found in {manifest_path}')
    manifest_path.write_text(new_content, encoding="utf-8")


def check_pack_versions_in_sync(repo_root: Path = _REPO_ROOT) -> str:
    """Return the shared first-party pack version, or raise if the manifests disagree.

    Same rationale as the pyproject check: drift means a prior bump was only partially
    applied, and overwriting it silently would hide that.
    """
    manifests = first_party_pack_manifests(repo_root)
    if not manifests:
        raise ReleaseError(f"no first-party pack manifests found under {repo_root / _PACK_SOURCE_DIRNAME}")
    versions = {manifest: read_pack_version(manifest) for manifest in manifests}
    distinct = set(versions.values())
    if len(distinct) > 1:
        detail = ", ".join(
            f"{manifest.parent.name}={version}" for manifest, version in versions.items()
        )
        raise ReleaseError(
            f"first-party pack manifest versions are out of sync ({detail}) -- fix by hand before releasing"
        )
    return next(iter(distinct))


def read_pack_range(manifest_path: Path) -> str:
    content = manifest_path.read_text(encoding="utf-8")
    match = _MANIFEST_RANGE_LINE_RE.search(content)
    if match is None:
        raise ReleaseError(f'no "supported_artalized_version": "..." entry found in {manifest_path}')
    return match.group(2)


def write_pack_range(manifest_path: Path, version_range: str) -> None:
    """Rewrite a manifest's supported_artalized_version line, preserving its formatting."""
    content = manifest_path.read_text(encoding="utf-8")
    new_content, count = _MANIFEST_RANGE_LINE_RE.subn(
        lambda match: f'{match.group(1)}"supported_artalized_version": "{version_range}"',
        content,
        count=1,
    )
    if count != 1:
        raise ReleaseError(f'no "supported_artalized_version": "..." entry found in {manifest_path}')
    manifest_path.write_text(new_content, encoding="utf-8")


def pre_1_0_range(version: str) -> str:
    """Return the pack compatibility range a platform version implies.

    Pre-1.0 a minor bump may break (doc/versioning.md), so 0.Y.Z supports only 0.Y.x;
    from 1.0 on only a major bump may break, so X.Y.Z supports X.x.
    """
    major, minor, _patch = (int(part) for part in version.split(".")[:3])
    if major == 0:
        return f">=0.{minor}.0, <0.{minor + 1}.0"
    return f">={major}.0.0, <{major + 1}.0.0"


# The private repository checks a release for content that is not distributable, with these two
# scripts. A public checkout has neither: it only holds what passed them.
_PACK_DETECTOR_PATH = Path(__file__).resolve().parent / "pack_content_detector.py"
_OVERLAP_CHECK_PATH = Path(__file__).resolve().parent / "check_text_overlap.py"
_PRIVATE_DIRECTORY = Path(__file__).resolve().parent.parent / ".artalized" / "private"


def _holds_private_check(path: Path) -> bool:
    """Return whether *path* exists; raise when it is missing from the private repository."""
    if not path.is_file() and _PRIVATE_DIRECTORY.is_dir():
        raise ReleaseError(f"scripts/{path.name} is missing -- nothing is released from here without it")
    return path.is_file()


def _load_pack_detector():
    """Load the detector of private pack content, or return None where this checkout holds none.

    Loaded by path without registering it in sys.modules, so a caller or test that already
    loaded its own copy is never shadowed.
    """
    if not _holds_private_check(_PACK_DETECTOR_PATH):
        return None
    spec = importlib.util.spec_from_file_location("pack_content_detector_for_release", _PACK_DETECTOR_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@functools.cache
def _load_overlap_check():
    """Load the overlap check on first use, or return None where this checkout holds none.

    Registered in sys.modules because its dataclasses look their module up there.
    """
    if not _holds_private_check(_OVERLAP_CHECK_PATH):
        return None
    spec = importlib.util.spec_from_file_location("check_text_overlap_for_release", _OVERLAP_CHECK_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def has_overlap_check() -> bool:
    """Return True in a checkout that holds the private overlap check."""
    return _load_overlap_check() is not None


def version_source_path(repo_root: Path = _REPO_ROOT) -> Path:
    return repo_root / _VERSION_SOURCE_FILENAME


def read_version_source(repo_root: Path = _REPO_ROOT) -> str:
    """Return the plain X.Y.Z held in the root VERSION file, or raise if absent/malformed."""
    source_path = version_source_path(repo_root)
    if not source_path.is_file():
        raise ReleaseError(f"no {_VERSION_SOURCE_FILENAME} file at {source_path}")
    version = source_path.read_text(encoding="utf-8").strip()
    if not _SOURCE_VERSION_RE.match(version):
        raise ReleaseError(
            f"{source_path} holds '{version}' -- expected a plain 'X.Y.Z' such as '0.1.0'"
        )
    return version


def write_version_source(version: str, repo_root: Path = _REPO_ROOT) -> None:
    version_source_path(repo_root).write_text(f"{version}\n", encoding="utf-8")


def find_version_drift(repo_root: Path = _REPO_ROOT) -> list[str]:
    """Return one line per component whose declared version disagrees with VERSION.

    Every component is inspected before returning, so a single run names every
    disagreeing file with its declared value and the source value.
    """
    source = read_version_source(repo_root)
    expected_range = pre_1_0_range(source)
    drift: list[str] = []
    for component in _COMPONENTS:
        declared = read_version(component, repo_root)
        if declared != source:
            drift.append(
                f"{component_pyproject(component, repo_root)}: declares {declared}, "
                f"{_VERSION_SOURCE_FILENAME} is {source}"
            )
    for manifest in first_party_pack_manifests(repo_root):
        declared = read_pack_version(manifest)
        if declared != source:
            drift.append(f"{manifest}: declares version {declared}, {_VERSION_SOURCE_FILENAME} is {source}")
    for manifest in pack_range_manifests(repo_root):
        declared_range = read_pack_range(manifest)
        if declared_range != expected_range:
            drift.append(
                f"{manifest}: declares supported_artalized_version '{declared_range}', "
                f"expected '{expected_range}' for {_VERSION_SOURCE_FILENAME} {source}"
            )
    return drift


def check_all_in_sync(repo_root: Path = _REPO_ROOT) -> str:
    """Return the version source's value, or raise listing every disagreeing component."""
    drift = find_version_drift(repo_root)
    if drift:
        raise ReleaseError(
            f"components disagree with the {_VERSION_SOURCE_FILENAME} version source:\n  "
            + "\n  ".join(drift)
        )
    return read_version_source(repo_root)


def bump_all(version: str, repo_root: Path = _REPO_ROOT) -> None:
    """Validate, check for pre-existing drift, then rewrite every versioned file.

    Nothing is written until every precondition has passed, so a rejected version never
    leaves a partial rewrite behind. That is why both drift checks run before the first
    write rather than each guarding its own loop. The VERSION source is written first:
    every other file is derived from it.
    """
    validate_version(version)
    if not _SOURCE_VERSION_RE.match(version):
        raise ReleaseError(
            f"'{version}' cannot be a public release version -- expected a plain 'X.Y.Z' "
            "(the version source carries no pre-release suffix)"
        )
    check_versions_in_sync(repo_root)
    check_pack_versions_in_sync(repo_root)
    manifests = first_party_pack_manifests(repo_root)
    source_file = version_source_path(repo_root)
    already_current = (
        source_file.is_file()
        and read_version_source(repo_root) == version
        and not find_version_drift(repo_root)
    )
    if already_current:
        print(f"Every distribution and first-party pack is already at {version} -- nothing to do.")
        return
    write_version_source(version, repo_root)
    for component in _COMPONENTS:
        write_version(component, version, repo_root)
    version_range = pre_1_0_range(version)
    for manifest in manifests:
        write_pack_version(manifest, version)
    for manifest in pack_range_manifests(repo_root):
        write_pack_range(manifest, version_range)
    distributions = ", ".join(_DISTRIBUTION_NAMES[c] for c in _COMPONENTS)
    print(f"Bumped {distributions} and {len(manifests)} first-party pack manifests to {version}.")


def _changelog_unreleased_error(version: str, content: str, changelog_path: Path) -> str | None:
    """Return why the changelog cannot be stamped as `version`, or None when it can."""
    if not _UNRELEASED_HEADING_RE.search(content):
        return f"{changelog_path} has no '## Unreleased' section to stamp as {version}"
    if re.search(rf"^##\s*\[?{re.escape(version)}\]?\b", content, re.MULTILINE):
        return f"{changelog_path} already has a '## {version}' entry -- refusing to stamp it twice"
    return None


def stamp_changelog(
    version: str,
    repo_root: Path = _REPO_ROOT,
    today: datetime.date | None = None,
) -> None:
    """Rename the changelog's `## Unreleased` heading to `## X.Y.Z - YYYY-MM-DD`.

    A pre-tag step: the stamped entry lands in the tagged commit, so the tag workflow
    only verifies it. Refuses, leaving the file untouched, when there is no Unreleased
    section, the version is already stamped, or X.Y.Z disagrees with VERSION. No empty
    `## Unreleased` is re-created above the new entry -- the next release cycle starts it.
    """
    source = read_version_source(repo_root)
    if version != source:
        raise ReleaseError(
            f"cannot stamp the changelog as {version}: {_VERSION_SOURCE_FILENAME} is {source}"
        )
    changelog_path = repo_root / _CHANGELOG_FILENAME
    content = changelog_path.read_text(encoding="utf-8")
    problem = _changelog_unreleased_error(version, content, changelog_path)
    if problem:
        raise ReleaseError(problem)
    stamp_date = today if today is not None else datetime.datetime.now(datetime.timezone.utc).date()
    new_content = _UNRELEASED_HEADING_RE.sub(
        f"## {version} - {stamp_date.isoformat()}", content, count=1
    )
    changelog_path.write_text(new_content, encoding="utf-8")
    print(f"Stamped {changelog_path.name}: '## Unreleased' -> '## {version} - {stamp_date.isoformat()}'.")


# Every archive kind a release inspection accepts: Python wheels and sdists, and the other
# archive kinds (zip, tar.gz, tar, tgz, .aab/.apk zip files) so nothing slips past by suffix.
_INSPECTED_ARTIFACT_SUFFIXES = (".whl", ".tar.gz", ".tgz", ".tar", ".zip", ".aab", ".apk")

_PUBLIC_VISIBILITY_REFUSAL = (
    "the repository is public and its tree at {ref} holds private pack content, and the hosting "
    "service attaches a source archive of that tagged tree to every release -- remove it from the "
    "tree before releasing:\n  "
)


def inspect_artifact_files(artifacts: list[Path]) -> None:
    """Raise one ReleaseError naming every archive and member that carries private content.

    Files that are not a known archive kind are skipped; an archive that cannot be opened is an
    error rather than a pass, because it cannot be vouched for.
    """
    detector = _load_pack_detector()
    if detector is None:
        return
    problems: list[str] = []
    for artifact in artifacts:
        if not artifact.name.lower().endswith(_INSPECTED_ARTIFACT_SUFFIXES):
            continue
        try:
            problems += [
                f"{artifact.name}: {member} ({marker})" for member, marker in detector.scan_archive(artifact)
            ]
        except detector.UninspectableArchive as error:
            problems.append(f"{artifact.name}: {error}")
    if problems:
        raise ReleaseError(
            "refusing to release: private pack content or an uninspectable archive was found:\n  "
            + "\n  ".join(problems)
        )


def inspect_artifacts(dist_dir: Path) -> None:
    """Inspect every archive in the dist directory (wheels, sdists and client bundles)."""
    inspect_artifact_files(sorted(path for path in dist_dir.iterdir() if path.is_file()) if dist_dir.is_dir() else [])


def repository_visibility(owner: str, repo: str, runner=subprocess.run) -> str:
    """Return PUBLIC, PRIVATE or INTERNAL from `gh repo view`; PUBLIC when it cannot be determined.

    Failing closed is deliberate: a repository whose visibility is unknown is treated as public
    so the tagged-tree check refuses rather than guesses.
    """
    visibility = "PUBLIC"
    try:
        result = runner(
            ["gh", "repo", "view", f"{owner}/{repo}", "--json", "visibility"],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            reported = str(json.loads(result.stdout).get("visibility", "")).upper()
            visibility = reported if reported in ("PUBLIC", "PRIVATE", "INTERNAL") else "PUBLIC"
    except (OSError, ValueError, AttributeError):
        visibility = "PUBLIC"
    return visibility


def check_tagged_tree(
    ref: str,
    owner: str,
    repo: str,
    *,
    repo_root: Path | None = None,
    runner=subprocess.run,
) -> None:
    """Refuse a release whose tagged tree holds private pack content on a public repository.

    The hosting service attaches a source archive of the tagged tree to every release, so
    inspecting the built artifacts never sees it. The tree is scanned only when the repository is
    not known to be private.
    """
    if repository_visibility(owner, repo, runner=runner) != "PUBLIC":
        return
    detector = _load_pack_detector()
    if detector is None:
        return
    try:
        hits = detector.scan_git_tree(repo_root if repo_root is not None else _REPO_ROOT, ref)
    except detector.UninspectableArchive as error:
        raise ReleaseError(f"cannot inspect the tree at {ref}: {error}") from error
    if hits:
        raise ReleaseError(
            _PUBLIC_VISIBILITY_REFUSAL.format(ref=ref)
            + "\n  ".join(f"{member} ({marker})" for member, marker in hits)
        )


def resolve_origin_repository(repo_root: Path | None = None) -> tuple[str, str] | None:
    """Return (owner, repo) parsed from the origin remote URL, or None when it cannot be read."""
    result = subprocess.run(
        ["git", "-C", str(repo_root if repo_root is not None else _REPO_ROOT), "remote", "get-url", "origin"],
        capture_output=True,
        text=True,
        check=False,
    )
    match = re.search(r"[:/]([^/:]+)/([^/]+?)(?:\.git)?/?$", result.stdout.strip()) if result.returncode == 0 else None
    return (match.group(1), match.group(2)) if match else None


def release_artifact_names(version: str) -> tuple[str, str]:
    """The wheel and sdist filenames the release distribution builds at `version`."""
    return (f"{RELEASE_DISTRIBUTION}-{version}-py3-none-any.whl", f"{RELEASE_DISTRIBUTION}-{version}.tar.gz")


def check_single_distribution(dist_dir: Path, version: str) -> None:
    """Raise unless `dist_dir` holds the artalized wheel and sdist and no component distribution.

    A component wheel left over from an older build would otherwise ride along to the publish
    step as a second Python distribution (REQ-PLATFORM-071 AC-001). Other assets (the install
    script, checksums) are not Python distributions and are left alone.
    """
    present = {path.name for path in dist_dir.iterdir() if path.is_file()} if dist_dir.is_dir() else set()
    problems = [f"missing {name}" for name in release_artifact_names(version) if name not in present]
    problems += [
        f"{name} is a component distribution, not a release artifact"
        for name in sorted(present)
        if _COMPONENT_ARTIFACT_RE.match(name)
    ]
    if problems:
        raise ReleaseError(
            f"{dist_dir} must hold exactly the {RELEASE_DISTRIBUTION} distribution:\n  " + "\n  ".join(problems)
        )


def build_all(version: str, dist_dir: Path) -> None:
    """Build the one release distribution's wheel + sdist into dist_dir. Local only -- no network."""
    # Passed explicitly (not left to validate_licenses' own default) so this reads
    # _REPO_ROOT at call time -- consistent with every other _REPO_ROOT use in this
    # function -- rather than the value bound when validate_licenses was defined.
    validate_licenses(_REPO_ROOT)
    # `uv build` runs inside the project directory, so a relative path would land there.
    dist_dir = dist_dir.resolve()
    dist_dir.mkdir(parents=True, exist_ok=True)
    print(f"Building {RELEASE_DISTRIBUTION} (server, pipeline engine, CLI and the allowlisted packs)...")
    result = subprocess.run(
        ["uv", "build", "--out-dir", str(dist_dir)],
        cwd=str(_REPO_ROOT / _RELEASE_PROJECT),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise ReleaseError(f"'uv build' failed for {_RELEASE_PROJECT}:\n{result.stderr}")
    check_single_distribution(dist_dir, version)
    inspect_artifacts(dist_dir)
    wheels = sorted(dist_dir.glob("*.whl"))
    print(f"Built {len(wheels)} wheel(s) into {dist_dir}:")
    for wheel in wheels:
        print(f"  {wheel.name}")


def python_distributions(dist_dir: Path) -> list[Path]:
    """The wheels and sdists in `dist_dir`, in the order a release publishes them."""
    return sorted(dist_dir.glob("*.whl")) + sorted(dist_dir.glob("*.tar.gz"))


def release_assets(python_assets: list[Path]) -> list[Path]:
    """Everything a release publishes: the artalized distribution and install.sh."""
    return [*python_assets, _REPO_ROOT / "scripts" / INSTALLER_NAME]


def resolve_overlap_inputs(*, required: bool) -> object | None:
    """The inputs of the overlap check, removed from the environment of every later process.

    A missing input gives None, or a ReleaseError when `required`. An input that is present but
    unusable is always an error. A checkout without the check gives None.
    """
    checker = _load_overlap_check()
    if checker is None:
        return None
    try:
        inputs = checker.resolve_gate_inputs(_REPO_ROOT)
    except checker.SetupError as error:
        raise ReleaseError(f"{checker.NOT_RUN_STATEMENT}: {error}") from None
    if not isinstance(inputs, checker.MissingInputs):
        return inputs
    statement = f"{checker.NOT_RUN_STATEMENT}: missing input: {', '.join(inputs.names)}"
    if required:
        raise ReleaseError(f"{statement} -- nothing is published without this check (see doc/release.md)")
    print(statement)
    return None


def run_overlap_check(inputs: object, ref: str, assets: list[Path]) -> object:
    """Check the published tree of `ref` and every asset for text copied from a private source.

    Returns the gate's result, with the `commit` it checked and the SHA-256 of each asset as
    checked (`digests`); raises unless the check passed. The check prints its own report. A
    checkout without the check only records the commit and the digests.
    """
    checker = _load_overlap_check()
    if checker is None:
        commit = subprocess.run(
            ["git", "-C", str(_REPO_ROOT), "rev-parse", f"{ref}^{{commit}}"], capture_output=True, text=True, check=True
        ).stdout.strip()
        digests = {asset: hashlib.sha256(asset.read_bytes()).hexdigest() for asset in assets}
        return types.SimpleNamespace(commit=commit, digests=digests)
    result = checker.run_gate(_REPO_ROOT, inputs, ref, assets)
    if result.exit_code == 1:
        raise ReleaseError("the overlap check failed -- see its report above; nothing was published")
    if result.exit_code != 0:
        raise ReleaseError(f"{checker.NOT_RUN_STATEMENT} -- see its error above; nothing was published")
    return result


def verify_checked_assets(assets: list[Path], digests: dict[Path, str]) -> None:
    """Raise unless every asset still has the digest recorded for it."""
    problems = []
    for asset in assets:
        if asset not in digests:
            problems.append(f"{asset.name}: not checked")
        elif hashlib.sha256(asset.read_bytes()).hexdigest() != digests[asset]:
            problems.append(f"{asset.name}: changed after it was checked")
    if problems:
        raise ReleaseError(
            "refusing to publish an asset the overlap check did not pass:\n  " + "\n  ".join(problems)
        )


def print_gh_command(
    version: str,
    dist_dir: Path,
    *,
    overlap_inputs: object,
    owner: str | None = None,
    repo: str | None = None,
    ref: str = "HEAD",
) -> None:
    """Print the exact publish command -- never executed by this script.

    Creating the tag and release is a deliberate maintainer action against the existing,
    already-permitted origin repository (see requirements/platform/REQ-PLATFORM-029.md
    OQ-001 and .claude/rules/external-resources.md); this script only builds locally.

    Nothing is printed unless every built artifact is free of private pack content and, for
    a public repository, so is the tree the release will tag. A repository that cannot be
    identified is treated as public. The overlap check must pass on that tree and on every asset
    too, and because a person runs the command later, it first verifies the checked digests.
    """
    dist_dir = dist_dir.resolve()
    inspect_artifacts(dist_dir)
    if owner is None or repo is None:
        origin = resolve_origin_repository()
        owner, repo = origin if origin else ("", "")
    check_tagged_tree(ref, owner, repo)
    assets = release_assets(python_distributions(dist_dir))
    checked = run_overlap_check(overlap_inputs, ref, assets)
    checksum_lines = " ".join(shlex.quote(f"{checked.digests[asset]}  {asset}") for asset in assets)
    asset_paths = " ".join(shlex.quote(str(asset)) for asset in assets)
    print(f"# The overlap check passed on commit {checked.commit} and on the assets below.")
    print("# Only the version bump and the changelog stamp may be committed on top of it before the release is created.")
    print("# Run this yourself once you have reviewed the built artifacts -- not run automatically:")
    print(
        f"printf '%s\\n' {checksum_lines} | sha256sum --check - && "
        f'gh release create "v{version}" {asset_paths} '
        f'--title "v{version}" --notes "See CHANGELOG.md"'
    )


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--version", default=None, help="Coordinated version to apply, e.g. 0.1.0 (required unless --check)"
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help=f"Fail when any component's declared version disagrees with the {_VERSION_SOURCE_FILENAME} file",
    )
    parser.add_argument(
        "--stamp-changelog",
        action="store_true",
        help="After bumping, rename CHANGELOG.md's '## Unreleased' heading to '## X.Y.Z - YYYY-MM-DD'",
    )
    parser.add_argument("--build", action="store_true", help=f"Build the {RELEASE_DISTRIBUTION} wheel + sdist")
    parser.add_argument(
        "--print-gh-command",
        action="store_true",
        help="Print (never run) the gh release create command for the built artifacts",
    )
    parser.add_argument(
        "--owner", default=None, help="Repository owner for the tagged-tree visibility check (default: from origin)"
    )
    parser.add_argument(
        "--repo", default=None, help="Repository name for the tagged-tree visibility check (default: from origin)"
    )
    parser.add_argument(
        "--dist-dir",
        default=None,
        help="Output directory for --build (defaults to dist/<version>/)",
    )
    args = parser.parse_args(argv)
    if args.version is None and not args.check:
        parser.error("--version is required unless --check is given")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    try:
        if args.check:
            print(f"OK: all components at {check_all_in_sync(_REPO_ROOT)}")
            return 0
        dist_dir = Path(args.dist_dir) if args.dist_dir else _REPO_ROOT / "dist" / args.version
        if args.stamp_changelog:
            # Refuse before the bump so a stamp that cannot happen leaves nothing modified.
            changelog_path = _REPO_ROOT / _CHANGELOG_FILENAME
            problem = _changelog_unreleased_error(
                args.version, changelog_path.read_text(encoding="utf-8"), changelog_path
            )
            if problem:
                raise ReleaseError(problem)
        # Before any build process starts, so none inherits the credential. Only the publish
        # command needs the check; every other option runs without its inputs.
        overlap_inputs = None
        if args.print_gh_command:
            overlap_inputs = resolve_overlap_inputs(required=True)
        else:
            overlap_check = _load_overlap_check()
            if overlap_check is not None:
                overlap_check.take_gate_environment()
        bump_all(args.version)
        if args.stamp_changelog:
            stamp_changelog(args.version)
        if args.build:
            build_all(args.version, dist_dir)
        if args.print_gh_command:
            print_gh_command(
                args.version, dist_dir, overlap_inputs=overlap_inputs, owner=args.owner, repo=args.repo
            )
    except ReleaseError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
