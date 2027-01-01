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
# Composes scripts/release.py and scripts/verify-published-install.py into one rehearsable
# operation (REQ-PLATFORM-041):
# a version number goes in, verified installable artifacts for every distribution the
# platform ships come out, with exactly one explicit-approval-gated point where a real,
# irreversible external side effect (a GitHub Release, and for a tag run a package-index
# publish) occurs.
#
# Sequence:
#   1. Preflight checks (fail loudly, nothing built or published yet): the Python
#      pyproject.toml files agree, the working tree is clean, the full local test matrix is
#      green, CHANGELOG.md carries an entry for the version.
#   2. Build: bump every versioned file and build the one `artalized` Python distribution
#      (REQ-PLATFORM-071). Local only -- repeatable, no external effect. In the
#      private repository the overlap check then judges the released tree and every asset; its
#      inputs are read before step 1, and a real release without them stops there.
#   3. Approval gate: print what is about to be published and to where, then require an
#      explicit human confirmation before calling the publish sink
#      (scripts/publish_sinks.py) -- the one place with a real external side effect.
#   4. Post-publish verification: install the artalized distribution from the published
#      source (no repository checkout involved), via scripts/verify-published-install.py.
#
# The Flutter client is not part of this release: it lives in its own repository, carries its
# own version and publishes its artifacts on artalized.com (REQ-PLATFORM-080).
#
# --dry-run swaps in publish_sinks.LocalHttpSink (a loopback HTTP substitute) for step 3, so
# the entire sequence -- including step 4's install verification -- runs and passes with zero
# external side effect. See .claude/rules/external-resources.md. The substitute serves a PEP 503
# package index, and step 4 then rehearses the one-command install against it
# (REQ-PLATFORM-071): `uv tool install artalized`, `pipx install artalized`, the release's
# install.sh run twice, and -- after a rehearsal build at the next patch version is added to the
# same index -- `uv tool upgrade artalized`. Nothing is published to PyPI or TestPyPI.
#
# --tag vX.Y.Z is the tag-triggered mode (REQ-PLATFORM-056, .github/workflows/release.yml):
# the tag is checked against the root VERSION source before anything else runs, the tagged
# commit must already carry the bump and the stamped changelog entry (it is verified, never
# written), and nothing is committed or pushed -- only built and attached to the Release.
# `--verify-only` runs just the tag, drift, changelog and release-notes checks and stops, so the
# workflow can fail fast before any runner spends time building.
# Without --tag, --dry-run additionally shows the changelog stamp (reverted afterwards).
#
# The tag run also publishes the artalized distribution to a package index through trusted
# publishing (REQ-PLATFORM-079): a plain `vX.Y.Z` tag goes to PyPI, a release candidate tag
# `vX.Y.ZrcN` (on a commit whose VERSION is X.Y.Z; the distribution is built as X.Y.ZrcN) goes to
# TestPyPI only. The tag run publishes only in the public repository's own GitHub Actions run (its
# name must match and the GitHub API must report it as public), behind the workflow's `release`
# environment approval; the GitHub Release stays alongside it, and post-publish verification
# installs the published version from that index and then runs the clean-machine check
# (scripts/check-clean-machine-quickstart.py, needs docker) against it.
#
# Usage:
#   scripts/release-platform.py --version X.Y.Z --dry-run
#   scripts/release-platform.py --tag vX.Y.Z --dry-run     # rehearse what the tag workflow does
#   scripts/release-platform.py --version X.Y.Z            # real publish

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
_SCRIPTS_DIR = _REPO_ROOT / "scripts"
_CHANGELOG_PATH = _REPO_ROOT / "CHANGELOG.md"

# Every Python component with its own test suite -- run via `uv run pytest`, which syncs
# each component's own venv on demand (no repo-wide uv workspace; see requirements/trd/build.md).
_PYTHON_TEST_COMPONENTS = ("server", "cli", "pipeline", "mock", "catalog")

# tests/scripts/ has no pyproject.toml or venv of its own (its tests import sibling scripts/
# files via importlib.util and depend on nothing but pytest + the stdlib) -- server's venv
# already carries pytest, so it is run from there rather than duplicating a venv for it.
_TESTS_SCRIPTS_RUNNER_COMPONENT = "server"

_TAG_RE = re.compile(r"^v(\d+\.\d+\.\d+(?:rc\d+)?)$")

# The GitHub environment whose required reviewer is the release operation's single human
# approval point. .github/workflows/release.yml names it on the publish job and exports it as
# ARTALIZED_APPROVAL_ENVIRONMENT; tests/scripts/test_release_workflow.py pins that the two agree.
APPROVAL_ENVIRONMENT = "release"

# Template/placeholder syntax that must never reach a published release's notes. Literal
# `${...}` is deliberately absent: the changelog legitimately documents pipeline
# `${nodes.<id>.output}` expressions.
_PLACEHOLDER_MARKERS = ("<!--", "{{", "<TAG>", "[TBD]", ":placeholder")

# GitHub refuses a longer release body. The GitHub Release is created after the package-index
# publish, which cannot be undone, so the length is checked before anything is published.
_MAX_RELEASE_NOTES_LENGTH = 125_000


def _load_sibling_module(module_name: str, filename: str):
    """Dynamically load a sibling scripts/ file as a module, the same technique
    tests/scripts/test_*.py already uses for these hyphenated, non-package filenames. This
    is how release-platform.py *composes* release.py's functions directly
    instead of re-implementing or shelling out to them.
    """
    spec = importlib.util.spec_from_file_location(module_name, _SCRIPTS_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


release = _load_sibling_module("release", "release.py")
publish_sinks = _load_sibling_module("publish_sinks", "publish_sinks.py")


class ReleasePlatformError(Exception):
    """Raised for any precondition or step failure -- no later step runs once this is raised."""


def check_clean_working_tree(repo_root: Path = _REPO_ROOT) -> None:
    result = subprocess.run(
        ["git", "status", "--porcelain"], cwd=str(repo_root), capture_output=True, text=True, check=False
    )
    if result.returncode != 0:
        raise ReleasePlatformError(f"'git status --porcelain' failed:\n{result.stderr}")
    if result.stdout.strip():
        raise ReleasePlatformError(f"working tree is not clean -- commit or stash first:\n{result.stdout}")


def check_tag_matches_version_source(tag: str, repo_root: Path = _REPO_ROOT) -> str:
    """Return the tag's distribution version (X.Y.Z, or X.Y.ZrcN for a release candidate), or
    raise when the tag is malformed or its X.Y.Z disagrees with VERSION.

    Runs before preflight, build and sink creation: a tag that names a different version
    than the tree holds must never reach a build or a publish. A release candidate tag is
    accepted on a commit whose VERSION is the plain X.Y.Z.
    """
    match = _TAG_RE.match(tag)
    if match is None:
        raise ReleasePlatformError(f"tag '{tag}' is not of the form vX.Y.Z or vX.Y.ZrcN (e.g. v0.1.0, v0.1.0rc1)")
    tag_version = match.group(1)
    tag_base_version, _candidate = release.split_release_candidate(tag_version)
    source_version = release.read_version_source(repo_root)
    if tag_base_version != source_version:
        raise ReleasePlatformError(
            f"tag {tag} ({tag_base_version}) disagrees with VERSION ({source_version}) -- "
            "refusing to build or publish; tag the commit that carries the matching version"
        )
    return tag_version


def package_index_target(version: str):
    """The package index a distribution version publishes to: a release candidate goes to
    TestPyPI only, a final release to PyPI."""
    _base_version, candidate = release.split_release_candidate(version)
    return publish_sinks.TESTPYPI if candidate is not None else publish_sinks.PYPI


def check_changelog_has_entry(version: str, changelog_path: Path = _CHANGELOG_PATH) -> None:
    """Require the stamped `## X.Y.Z - YYYY-MM-DD` entry and no `## Unreleased` above it."""
    content = changelog_path.read_text(encoding="utf-8")
    stamped_pattern = re.compile(rf"^##\s+{re.escape(version)}\s+-\s+\d{{4}}-\d{{2}}-\d{{2}}\s*$", re.MULTILINE)
    stamped = stamped_pattern.search(content)
    if stamped is None:
        raise ReleasePlatformError(
            f"{changelog_path} has no stamped '## {version} - YYYY-MM-DD' heading -- "
            f"run 'scripts/release.py --version {version} --stamp-changelog' and commit the result before tagging"
        )
    if release._UNRELEASED_HEADING_RE.search(content[: stamped.start()]):  # noqa: SLF001 -- shared heading definition
        raise ReleasePlatformError(
            f"{changelog_path} still has a '## Unreleased' heading above the '## {version}' entry -- "
            "stamp it with scripts/release.py --stamp-changelog"
        )


def extract_release_notes(version: str, changelog_path: Path = _CHANGELOG_PATH) -> str:
    """Return the body of the stamped changelog section for `version` as the release notes.

    Fails on an empty body, on one GitHub would refuse for its length, and on unexpanded template
    syntax, so a Release never goes out with placeholder text for its notes.
    """
    content = changelog_path.read_text(encoding="utf-8")
    heading = re.search(rf"^##\s+{re.escape(version)}\s+-\s+\d{{4}}-\d{{2}}-\d{{2}}\s*$", content, re.MULTILINE)
    if heading is None:
        raise ReleasePlatformError(f"{changelog_path} has no stamped '## {version} - YYYY-MM-DD' heading")
    following = re.search(r"^## ", content[heading.end():], re.MULTILINE)
    end = heading.end() + following.start() if following else len(content)
    notes = content[heading.end():end].strip()
    if not notes:
        raise ReleasePlatformError(f"the '## {version}' changelog section is empty -- no release notes to publish")
    if len(notes) > _MAX_RELEASE_NOTES_LENGTH:
        raise ReleasePlatformError(
            f"the '## {version}' changelog section has {len(notes)} characters, more than the "
            f"{_MAX_RELEASE_NOTES_LENGTH} a GitHub Release accepts -- shorten it"
        )
    leftovers = [marker for marker in _PLACEHOLDER_MARKERS if marker in notes]
    if leftovers:
        raise ReleasePlatformError(
            f"the '## {version}' changelog section contains unexpanded placeholder syntax: {', '.join(leftovers)}"
        )
    return notes


def run_python_test_matrix(repo_root: Path = _REPO_ROOT) -> None:
    failures: list[tuple[str, str]] = []
    for component in _PYTHON_TEST_COMPONENTS:
        result = subprocess.run(
            ["uv", "run", "pytest"], cwd=str(repo_root / component), capture_output=True, text=True, check=False
        )
        if result.returncode != 0:
            failures.append((component, result.stdout + result.stderr))

    tests_scripts_dir = repo_root / "tests" / "scripts"
    result = subprocess.run(
        ["uv", "run", "pytest", str(tests_scripts_dir)],
        cwd=str(repo_root / _TESTS_SCRIPTS_RUNNER_COMPONENT),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        failures.append(("tests/scripts", result.stdout + result.stderr))

    if failures:
        names = ", ".join(name for name, _output in failures)
        detail = "\n\n".join(f"--- {name} ---\n{output}" for name, output in failures)
        raise ReleasePlatformError(f"test matrix failed for: {names}\n\n{detail}")


def bumped_version_files(repo_root: Path = _REPO_ROOT) -> list[str]:
    """Every repo-relative path a version bump rewrites.

    Derived rather than hand-listed in each caller: the commit path and the dry-run
    revert path must name exactly the same set, and a file added to one list but not
    the other either commits a partial bump or leaves residue behind a --dry-run.
    """
    paths = ["VERSION"]
    paths.extend(f"{component}/pyproject.toml" for component in release._COMPONENTS)
    paths.extend(
        str(manifest.relative_to(repo_root))
        for manifest in release.first_party_pack_manifests(repo_root)
    )
    return paths


def run_preflight_checks(
    version: str,
    *,
    skip_tests: bool,
    repo_root: Path = _REPO_ROOT,
    tag_mode: bool = False,
    defer_changelog_check: bool = False,
) -> None:
    """Every check that must hold before publishing (AC-002) -- each raises
    ReleasePlatformError with an actionable message on failure, and none of them write
    anything. Called before a single byte is built or the approval point is ever reached.
    """
    print("[preflight] checking the Python pyproject.toml versions are in sync...")
    current_version = release.check_versions_in_sync(repo_root)

    print("[preflight] checking the first-party pack manifest versions are in sync...")
    release.check_pack_versions_in_sync(repo_root)

    if tag_mode:
        print("[preflight] tag mode: checking every component agrees with VERSION...")
        release.check_all_in_sync(repo_root)
    else:
        print("[preflight] checking the target version has actually moved...")
    if not tag_mode and current_version == version:
        raise ReleasePlatformError(
            f"the platform is already at version {version} -- refusing to publish an "
            "unmoved version; pass a version that differs from the currently released one"
        )

    print("[preflight] checking the working tree is clean...")
    check_clean_working_tree(repo_root)

    if defer_changelog_check:
        print("[preflight] --dry-run: the changelog stamp is shown after this step, not required before it.")
    else:
        print("[preflight] checking CHANGELOG.md carries a stamped entry for the version...")
        check_changelog_has_entry(version, repo_root / "CHANGELOG.md")

    if skip_tests:
        print(
            "[preflight] --skip-tests passed -- SKIPPING the full local test matrix. "
            "Never do this for a real publish; this exists for fast dev iteration only."
        )
        return

    print("[preflight] running the full local Python test matrix (server, cli, pipeline, mock, catalog, tests/scripts)...")
    run_python_test_matrix(repo_root)

    print("[preflight] all checks passed.")


def build_python_distributions(version: str, dist_dir: Path) -> list[Path]:
    """Bump to the plain X.Y.Z and build the distribution; a release candidate version is
    stamped on the built distribution alone."""
    base_version, candidate = release.split_release_candidate(version)
    print(f"[build] bumping every component and pack manifest to {base_version} and building the {release.RELEASE_DISTRIBUTION} {version} wheel+sdist...")
    release.bump_all(base_version)
    if candidate is not None:
        release.apply_release_candidate_version(version)
    release.build_all(version, dist_dir)
    return release.python_distributions(dist_dir)


def confirm_publish(
    version: str,
    sink,
    assets: list[Path],
    *,
    input_func=input,
    approved_by_environment: bool = False,
    index_sink=None,
) -> bool:
    """The single approval gate (AC-003): prints exactly what is about to happen, then
    requires explicit confirmation before the caller may invoke `sink.publish(...)`. A
    LocalHttpSink has no external side effect at all, so it auto-proceeds -- there is
    nothing here for a human to approve or prevent.

    A real publish is approved in exactly one of two ways. By default the operator types the
    version. In the tag workflow the required reviewer of the `release` environment already
    approved the job (`approved_by_environment`, see `environment_approves` and
    `check_approval_environment`), and nobody is at a terminal. No command-line flag skips the
    prompt: REQ-PLATFORM-041 AC-003 requires that this point is "never auto-confirmed".
    """
    print()
    print("=" * 72)
    print(f"About to publish to: {sink.describe()}")
    if index_sink is not None:
        print(f"                and: {index_sink.describe()}")
    print(f"Assets ({len(assets)}):")
    for asset in assets:
        print(f"  {asset.name}")
    print("=" * 72)

    if isinstance(sink, publish_sinks.LocalHttpSink):
        print("(local loopback substitute -- no external side effect; proceeding without a prompt)")
        return True

    if approved_by_environment:
        print(f"(approved through the '{APPROVAL_ENVIRONMENT}' environment's required reviewer -- see environment_approves)")
        return True

    response = input_func(f"Type the version '{version}' to confirm this REAL, PERMANENT publish (anything else cancels): ")
    return response.strip() == version


def commit_and_push_version_bump(version: str, repo_root: Path = _REPO_ROOT) -> None:
    """Commit and push the version-bump files (AC-001: one operation, no manual step left
    over) so the tag `sink.publish()` creates below points at a commit that actually
    contains the bumped versions -- never the pre-bump HEAD.

    A `git push` to the existing origin is itself an external, effectively-irreversible
    side effect (visible to collaborators/CI the moment it lands). AC-003 requires
    "everything before [the approval gate] is repeatable with no external effect", so this
    must run only AFTER `confirm_publish()` has returned true -- never before it, and never
    on a declined confirmation. The caller (`run()`) enforces that ordering.
    """
    bumped_files = bumped_version_files(repo_root)
    print(f"[commit] committing the version bump ({version})...")
    add_result = subprocess.run(["git", "add", *bumped_files], cwd=str(repo_root), capture_output=True, text=True, check=False)
    if add_result.returncode != 0:
        raise ReleasePlatformError(f"'git add' failed:\n{add_result.stderr}")
    commit_result = subprocess.run(
        ["git", "commit", "-m", f"chore(release): bump to v{version}"],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if commit_result.returncode != 0:
        raise ReleasePlatformError(f"'git commit' failed:\n{commit_result.stderr}")
    print("[commit] pushing to the existing origin...")
    push_result = subprocess.run(["git", "push"], cwd=str(repo_root), capture_output=True, text=True, check=False)
    if push_result.returncode != 0:
        raise ReleasePlatformError(f"'git push' failed:\n{push_result.stderr}")


def revert_version_bump(repo_root: Path = _REPO_ROOT) -> None:
    """Undo the local, uncommitted version-bump edits a `--dry-run` made (AC-005: provable
    with zero external side effect and no residue) -- restores the working tree to the
    state the clean-tree preflight check found it in, whether the dry run passed or failed.
    """
    bumped_files = bumped_version_files(repo_root)
    subprocess.run(["git", "checkout", "--", *bumped_files], cwd=str(repo_root), capture_output=True, text=True, check=False)


def next_patch_version(version: str) -> str:
    """The version one patch above `version` -- what the upgrade rehearsal builds."""
    base_version, _candidate = release.split_release_candidate(version)
    major, minor, patch = (int(part) for part in base_version.split("."))
    return f"{major}.{minor}.{patch + 1}"


def build_upgrade_rehearsal(version: str, out_dir: Path, repo_root: Path = _REPO_ROOT) -> tuple[str, list[Path]]:
    """Build the artalized distribution once more at the next patch version, into `out_dir`.

    Only the dry run calls this: an upgrade can only be rehearsed with a newer version on the
    index. Just platform-dist/pyproject.toml carries the rehearsal version -- the commands read
    their version from that distribution's metadata -- and it is restored before returning.
    """
    newer = next_patch_version(version)
    pyproject = release.component_pyproject(release._RELEASE_PROJECT, repo_root)  # noqa: SLF001 -- shared project name
    original = pyproject.read_text(encoding="utf-8")
    print(f"[rehearsal] building {release.RELEASE_DISTRIBUTION} {newer} to rehearse the upgrade (never published)...")
    try:
        release.write_version(release._RELEASE_PROJECT, newer, repo_root)  # noqa: SLF001
        result = subprocess.run(
            ["uv", "build", "--out-dir", str(out_dir)],
            cwd=str(pyproject.parent),
            capture_output=True,
            text=True,
            check=False,
        )
    finally:
        pyproject.write_text(original, encoding="utf-8")
    if result.returncode != 0:
        raise ReleasePlatformError(f"the upgrade rehearsal build failed:\n{result.stderr}")
    release.check_single_distribution(out_dir, newer)
    assets = [out_dir / name for name in release.release_artifact_names(newer)]
    release.inspect_artifact_files(assets)
    return newer, assets


def run_verify_phase(arguments: list[str]) -> None:
    """Run one scripts/verify-published-install.py phase; raise when it fails."""
    result = subprocess.run(
        [sys.executable, str(_SCRIPTS_DIR / "verify-published-install.py"), *arguments],
        capture_output=True,
        text=True,
        check=False,
    )
    print(result.stdout)
    if result.returncode != 0:
        raise ReleasePlatformError(
            f"post-publish install verification failed ({' '.join(arguments[:2])}):\n{result.stdout}\n{result.stderr}"
        )


def rehearse_index_install(version: str, location, sink) -> None:
    """REQ-PLATFORM-071 AC-002 to AC-005: prove the one-command install against the loopback
    package index the dry run's LocalHttpSink serves, with no repository path on any install."""
    index_url = location.index_url
    scratch = Path(tempfile.mkdtemp(prefix="artalized-index-rehearsal-"))
    state_dir = scratch / "uv-install"
    index = ["--index-url", index_url]
    try:
        print(f"[verify] uv tool install {release.RELEASE_DISTRIBUTION} from the loopback index {index_url}...")
        run_verify_phase(["--phase", "install", *index, "--version", version, "--state-dir", str(state_dir)])
        print(f"[verify] pipx install {release.RELEASE_DISTRIBUTION} from the same index...")
        run_verify_phase(["--phase", "install", *index, "--version", version, "--tool-manager", "pipx"])
        print("[verify] running the published install.sh twice with no uv on PATH...")
        run_verify_phase(["--phase", "installer", *index, "--version", version, "--installer-url", location.asset_base_url + release.INSTALLER_NAME])
        newer, rehearsal_assets = build_upgrade_rehearsal(version, scratch / "rehearsal-dist")
        sink.add_assets(rehearsal_assets)
        print(f"[verify] uv tool upgrade {release.RELEASE_DISTRIBUTION} after {newer} was added to the same index...")
        run_verify_phase(["--phase", "upgrade", *index, "--version", newer, "--state-dir", str(state_dir)])
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def check_clean_machine_prerequisite() -> None:
    """Refuse a package-index publish on a host that could not run the clean-machine check after it."""
    if shutil.which("docker") is None:
        raise ReleasePlatformError(
            "docker is not on PATH -- the clean-machine check after the package-index publish needs it, "
            "and a publish that cannot be verified must not start"
        )


def run_clean_machine_check(arguments: list[str]) -> None:
    """Run the README Quick start in a fresh container (REQ-PLATFORM-076); raise when it fails.

    Its output is not captured: the check streams every step and names the one that failed.
    """
    print("[verify] running the README Quick start in a fresh container...", flush=True)
    result = subprocess.run(
        [sys.executable, str(_SCRIPTS_DIR / "check-clean-machine-quickstart.py"), *arguments], check=False
    )
    if result.returncode != 0:
        raise ReleasePlatformError(
            f"clean-machine check failed (rc={result.returncode}, {' '.join(arguments)}) -- see its output above"
        )


def rehearse_clean_machine_check(dist_dir: Path) -> bool:
    """Run the clean-machine check on the files a dry run built; False on a host without docker."""
    has_docker = shutil.which("docker") is not None
    if has_docker:
        run_clean_machine_check(["--dist-dir", str(dist_dir)])
    return has_docker


def verify_package_index_install(version: str, index_url: str, *, installs_directly: bool) -> None:
    """Install the version a real publish just uploaded from the package index it went to, on
    this runner with no repository checkout on any path, read the version from every command,
    then run the clean-machine check.

    With `installs_directly` (PyPI) the installer uses the index itself, as an end user would. The
    README block names no version, so its clean-machine check covers the version the index resolves
    by default: the published one, unless the release patches an older line. From any other index
    (TestPyPI) the published files are downloaded and served alone from a loopback index, so
    every dependency comes from PyPI.
    """
    names = release.release_artifact_names(version)
    print(f"[verify] waiting for {index_url} to list {release.RELEASE_DISTRIBUTION} {version}...")
    publish_sinks.wait_for_index(index_url, names)
    if installs_directly:
        print(f"[verify] uv tool install {release.RELEASE_DISTRIBUTION} {version} from {index_url}...")
        run_verify_phase(["--phase", "install", "--index-url", index_url, "--version", version])
        run_clean_machine_check(["--index-url", index_url])
        return

    distributions_dir = Path(tempfile.mkdtemp(prefix="artalized-index-files-"))
    try:
        distributions = publish_sinks.download_index_files(index_url, names, distributions_dir)
        print(f"[verify] uv tool install {release.RELEASE_DISTRIBUTION} {version}, as downloaded from {index_url}...")
        with publish_sinks.LocalHttpSink() as mirror:
            location = mirror.publish(tag=f"v{version}", title="", notes="", assets=distributions)
            run_verify_phase(["--phase", "install", "--index-url", location.index_url, "--version", version])
        run_clean_machine_check(["--dist-dir", str(distributions_dir)])
    finally:
        shutil.rmtree(distributions_dir, ignore_errors=True)


def run_post_publish_verification(
    version: str, location, sink=None, *, index_location=None, installs_directly: bool = False
) -> None:
    """AC-004: install the artalized distribution from the published source with no repository
    checkout involved, and confirm every command reports the version it advertises. Composes
    the existing verify-*.py scripts unchanged (subprocess).

    The dry run's loopback sink is a package index, so the one-command install, install.sh and
    upgrade are rehearsed against it. A real tag run published to a package index
    (`index_location`, what the index sink returned), so the install and the clean-machine check
    are verified from there. A GitHub Release alone is no index: the published wheel is installed
    by its release-asset URL instead.
    """
    if isinstance(sink, publish_sinks.LocalHttpSink):
        rehearse_index_install(version, location, sink)
    elif index_location is not None:
        verify_package_index_install(version, index_location.index_url, installs_directly=installs_directly)
    else:
        print("[verify] installing the published artalized wheel from the release (no checkout)...")
        run_verify_phase(["--phase", "wheel-url", "--source-base-url", location.asset_base_url, "--version", version])


def environment_approves(tag: str, environ=None) -> bool:
    """True only inside the GitHub Actions run for `tag` whose publish job is gated by the
    `release` environment.

    The typed-version confirmation exists so a real publish is never auto-confirmed. A
    tag-triggered release's approval is the required reviewer of that environment: GitHub does
    not start the job until a reviewer approves, and nobody is at a terminal to type anything.
    This function only recognizes that run; `check_approval_environment` has already confirmed
    that the environment requires a reviewer.
    The tag push only triggers the run. The check is bound to the run's own ref and to the
    environment the workflow exports, so a local `--tag` invocation, a run for any other ref, or
    a job outside the gated environment still gets the interactive prompt.
    """
    env = os.environ if environ is None else environ
    return (
        env.get("GITHUB_ACTIONS") == "true"
        and env.get("GITHUB_REF") == f"refs/tags/{tag}"
        and env.get("ARTALIZED_APPROVAL_ENVIRONMENT") == APPROVAL_ENVIRONMENT
    )


def check_approval_environment(owner: str, repo: str) -> None:
    """Refuse unless the repository's `release` environment has a required reviewer.

    GitHub creates an environment a job names but nobody configured, without protection rules,
    and then starts the job at once. The name alone therefore proves no approval, so a missing
    environment, a missing reviewer and an unreadable answer all stop the release.
    """
    result = subprocess.run(
        ["gh", "api", f"repos/{owner}/{repo}/environments/{APPROVAL_ENVIRONMENT}"],
        capture_output=True,
        text=True,
        check=False,
    )
    try:
        rules = json.loads(result.stdout).get("protection_rules", []) if result.returncode == 0 else []
    except json.JSONDecodeError:
        rules = []
    if not any(rule.get("type") == "required_reviewers" and rule.get("reviewers") for rule in rules):
        raise ReleasePlatformError(
            f"could not confirm that the '{APPROVAL_ENVIRONMENT}' environment of {owner}/{repo} has a required reviewer, "
            f"the one approval before a permanent publish -- see doc/release.md {result.stderr.strip()}"
        )


def check_index_publish_allowed(owner: str, repo: str, environ=None) -> None:
    """Refuse a package-index publish unless it targets, and runs in, the repository named as the
    public one. `check_repository_is_public` confirms that this repository really is public.

    Runs before anything is built or approved, so a fork or a local run costs nothing. The sink
    repeats the run-environment half of this check at the moment of upload.
    """
    if f"{owner}/{repo}" != publish_sinks.PUBLIC_REPOSITORY:
        raise ReleasePlatformError(
            f"refusing to publish to a package index for {owner}/{repo}: "
            f"only the public repository {publish_sinks.PUBLIC_REPOSITORY} publishes"
        )
    publish_sinks.check_run_repository_name(environ)


def check_repository_is_public(owner: str, repo: str) -> None:
    """Refuse unless the GitHub API reports the repository as public.

    The name proves nothing about visibility: a private repository can carry the public one's name.
    An unreadable answer stops the release too. `release.repository_visibility` is not used here,
    because it reports an unknown visibility as public, which is the safe side only for its tree scan.
    """
    result = subprocess.run(["gh", "api", f"repos/{owner}/{repo}"], capture_output=True, text=True, check=False)
    try:
        visibility = json.loads(result.stdout).get("visibility") if result.returncode == 0 else None
    except json.JSONDecodeError:
        visibility = None
    if visibility != "public":
        found = f"its visibility is {visibility!r}" if visibility else f"its visibility is unreadable {result.stderr.strip()}"
        raise ReleasePlatformError(
            f"refusing to publish from {owner}/{repo}: only a public repository publishes, and {found}".rstrip()
        )


def stamp_changelog_for_dry_run(version: str, repo_root: Path = _REPO_ROOT) -> bool:
    """Show the changelog stamp in a dry run; return True only when this call made it.

    A changelog that is already stamped is left alone (and so is never reverted later);
    one with neither an Unreleased section nor a stamp falls through to the entry check.
    """
    changelog_path = repo_root / "CHANGELOG.md"
    try:
        check_changelog_has_entry(version, changelog_path)
    except ReleasePlatformError:
        release.stamp_changelog(version, repo_root)
        return True
    return False


def revert_changelog_stamp(repo_root: Path = _REPO_ROOT) -> None:
    subprocess.run(["git", "checkout", "--", "CHANGELOG.md"], cwd=str(repo_root), capture_output=True, text=True, check=False)


def run(args: argparse.Namespace, *, input_func=input) -> None:
    tag_mode = args.tag is not None
    if tag_mode:
        # First, before preflight/build/sink: a mismatched tag must cost nothing.
        tag_version = check_tag_matches_version_source(args.tag)
        if args.version is not None and args.version != tag_version:
            raise ReleasePlatformError(f"--version {args.version} disagrees with tag {args.tag} ({tag_version})")
        args.version = tag_version
    base_version, candidate = release.split_release_candidate(args.version)
    if candidate is not None and not tag_mode:
        raise ReleasePlatformError(
            f"{args.version} is a release candidate -- a release candidate is published only by its vX.Y.ZrcN tag"
        )

    if args.verify_only:
        if not tag_mode:
            raise ReleasePlatformError("--verify-only requires --tag")
        release.check_all_in_sync(_REPO_ROOT)
        check_changelog_has_entry(base_version)
        build_release_notes(base_version)
        print(f"VERIFIED: tag {args.tag} matches VERSION, every component, and a stamped changelog entry.")
        return

    # Only the public repository's own tag run publishes to a package index, through trusted
    # publishing; refused before preflight, so a fork or a local run costs nothing.
    publishes_to_index = tag_mode and not args.dry_run
    if publishes_to_index:
        check_index_publish_allowed(args.owner, args.repo)
        check_repository_is_public(args.owner, args.repo)
        check_approval_environment(args.owner, args.repo)
        check_clean_machine_prerequisite()

    # Before the test matrix and the build start any process, so none inherits the credential.
    # Only a dry run, which publishes nothing, may continue without the check.
    overlap_inputs = release.resolve_overlap_inputs(required=not args.dry_run)

    run_preflight_checks(
        base_version,
        skip_tests=args.skip_tests,
        tag_mode=tag_mode,
        defer_changelog_check=args.dry_run,
    )

    python_dist_dir = _REPO_ROOT / "dist" / args.version

    sink = publish_sinks.LocalHttpSink() if args.dry_run else publish_sinks.GitHubReleaseSink(
        owner=args.owner, repo=args.repo, prerelease=candidate is not None, update_existing=tag_mode
    )
    index_target = package_index_target(args.version) if publishes_to_index else None
    index_sink = publish_sinks.PackageIndexSink(index_target) if index_target is not None else None
    stamped_by_dry_run = False
    released_ref = args.tag if tag_mode else "HEAD"
    try:
        if not args.dry_run:
            # The hosting service attaches a source archive of the tagged tree to every release,
            # so a private pack in that tree is refused before anything is built or approved.
            release.check_tagged_tree(released_ref, args.owner, args.repo)
        python_assets = build_python_distributions(args.version, python_dist_dir)
        if args.dry_run:
            # After the bump: the stamp refuses a version that VERSION does not yet hold.
            stamped_by_dry_run = stamp_changelog_for_dry_run(base_version)
            check_changelog_has_entry(base_version)
        all_assets = release.release_assets(python_assets)
        # Before the approval gate: nothing carrying a private member reaches a confirmation.
        release.inspect_artifact_files(all_assets)
        checked_digests: dict[Path, str] = {}
        if overlap_inputs is not None or not args.dry_run:
            # Without --tag the released commit adds only the version bump to HEAD.
            checked_digests = release.run_overlap_check(overlap_inputs, released_ref, all_assets).digests
        notes = build_release_notes(base_version)

        approved = confirm_publish(
            args.version,
            sink,
            all_assets,
            input_func=input_func,
            approved_by_environment=tag_mode and environment_approves(args.tag),
            index_sink=index_sink,
        )
        if not approved:
            raise ReleasePlatformError("publish was not confirmed -- aborting before the one irreversible step; nothing was published")

        # Only after explicit approval: commit + push the version bump, so the tag created
        # below points at a commit that actually contains it (AC-001) -- not the pre-bump
        # HEAD. This push is itself an external side effect, so it must not happen before
        # (or on a declined) confirmation -- see commit_and_push_version_bump's docstring
        # and AC-003. Dry run never reaches here: the bump touched real tracked files only
        # to prove the build works, and is undone below (`finally`) rather than left as a
        # residue for AC-005's "zero external side effect" run to also mean "zero
        # working-tree residue". Tag mode never commits: the tagged commit already holds
        # the bump and the stamp, and the workflow never pushes to a branch (OQ-003).
        if not args.dry_run and not tag_mode:
            commit_and_push_version_bump(args.version)

        tag = args.tag if tag_mode else f"v{args.version}"
        title = f"Platform v{args.version}"
        if overlap_inputs is not None or not args.dry_run:
            release.verify_checked_assets(all_assets, checked_digests)
        # The index first: it is the one step nothing can undo. Both publishes are repeatable for
        # a tag, so a re-run after a later failure reaches the verification again.
        index_location = None
        if index_sink is not None:
            index_location = index_sink.publish(tag=tag, title=title, notes=notes, assets=all_assets)
            print(f"[publish] published to {index_sink.describe()}")
        location = sink.publish(tag=tag, title=title, notes=notes, assets=all_assets)
        print(f"[publish] published to {location.asset_base_url}")

        run_post_publish_verification(
            args.version,
            location,
            sink,
            index_location=index_location,
            installs_directly=index_target is not None and index_target.installs_directly,
        )
        # A real release repeats this check after its upload, which nothing can undo.
        quick_start_rehearsed = args.dry_run and rehearse_clean_machine_check(python_dist_dir)

        if args.dry_run:
            print("DRY RUN PASSED -- no tag, release, or upload was created on any external service.")
            if overlap_inputs is None and release.has_overlap_check():
                print("The overlap check did not run in this dry run; a real release refuses to publish without it.")
            if not quick_start_rehearsed:
                print("The clean-machine check did not run in this dry run, because docker is not on PATH; a real release needs it.")
        else:
            print(f"PASS: platform v{args.version} published and verified at {location.asset_base_url}")
    finally:
        if isinstance(sink, publish_sinks.LocalHttpSink):
            sink.close()
        if args.dry_run:
            revert_version_bump()
            if stamped_by_dry_run:
                revert_changelog_stamp()


def build_release_notes(version: str) -> str:
    print(f"[notes] extracting the release notes from the '## {version}' changelog section...")
    return extract_release_notes(version)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--version", default=None, help="Coordinated platform version, e.g. 0.2.0 (default: the --tag version)"
    )
    parser.add_argument(
        "--tag",
        default=None,
        help="Release tag vX.Y.Z or vX.Y.ZrcN (tag-triggered mode): rejected before any build when X.Y.Z disagrees "
        "with VERSION; verifies the stamped changelog entry instead of committing a bump. A plain tag publishes "
        "to PyPI, a release candidate tag to TestPyPI only",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="With --tag: run only the tag, drift, changelog and release-notes checks, then stop (nothing built)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Publish to a local loopback HTTP substitute instead of GitHub Releases -- zero external side effect",
    )
    parser.add_argument(
        "--skip-tests",
        action="store_true",
        help="Skip the full local test matrix -- fast dev iteration only, never for a real publish",
    )
    parser.add_argument("--owner", default="Artalized", help="GitHub repository owner (default: Artalized)")
    parser.add_argument("--repo", default="artalized", help="GitHub repository name (default: artalized)")
    args = parser.parse_args(argv)
    if args.version is None and args.tag is None:
        parser.error("one of --version or --tag is required")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    try:
        run(args)
    except (
        ReleasePlatformError,
        publish_sinks.PublishError,
        release.ReleaseError,
    ) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
