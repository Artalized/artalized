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

"""Choose the next version from the commits since the last release, and make its release commit and tag.

    python3 scripts/start-release.py --mode preview
    python3 scripts/start-release.py --mode test-release|release [--bump patch|minor|major] [--push]

The commit subjects decide the version, as Conventional Commits:

- a breaking change (`feat!:` or a `BREAKING CHANGE:` footer) raises the major version, or the
  minor version before 1.0
- `feat:` raises the minor version
- `fix:` and `perf:` raise the patch version, and so does an `## Unreleased` changelog section
  when no commit asks for more

--bump overrules that choice. The release notes are the `## Unreleased` section of the changelog.
When there is none, one is written from the `feat:`, `fix:` and `perf:` subjects.

A preview changes nothing. The other modes commit the new version and the stamped changelog and tag
that commit. A release moves `master` to it. A test release (`vX.Y.ZrcN`, TestPyPI) pushes only its
tag, so `master` stays as it is. Nothing leaves this machine without --push. The pushed tag starts
.github/workflows/release.yml, which asks for the approval and publishes.

Exit status: 0 done, 1 refused.
"""

import argparse
import importlib.util
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType

_REPO_ROOT = Path(__file__).resolve().parent.parent
_BUMPS = ("patch", "minor", "major")
_RELEASE_BRANCH = "master"
_COMMITTER_NAME = "github-actions[bot]"
_COMMITTER_EMAIL = "41898282+github-actions[bot]@users.noreply.github.com"
_SUBJECT = re.compile(r"^(?P<type>[a-z]+)(?:\([^)]*\))?(?P<breaking>!)?:\s*(?P<description>.+)$")
_BREAKING_FOOTER = re.compile(r"^BREAKING[ -]CHANGE:", re.MULTILINE)
_BREAKING_HEADING = re.compile(r"^### Breaking Changes\s*$", re.MULTILINE)
_PULL_REQUEST_SUFFIX = re.compile(r"\s*\(#\d+\)$")
_CHANGELOG_HEADINGS = {"feat": "Features", "fix": "Fixes", "perf": "Fixes"}


def _load_release() -> ModuleType:
    """Load the sibling release.py by path; the scripts directory is not a package."""
    path = Path(__file__).resolve().parent / "release.py"
    spec = importlib.util.spec_from_file_location("release_for_start", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release = _load_release()


class StartError(Exception):
    """The release is refused; nothing was pushed."""


@dataclass(frozen=True)
class Commit:
    """What a commit message says about the next version."""

    subject: str
    type: str
    description: str
    breaking: bool


@dataclass(frozen=True)
class Plan:
    """The release that the commits lead to."""

    previous: str
    version: str
    tag: str
    commits: list[Commit]
    notes: str


def _git(repository: Path, *arguments: str) -> str:
    result = subprocess.run(
        ["git", *arguments], cwd=repository, capture_output=True, text=True, check=False
    )
    if result.returncode != 0:
        raise StartError(f"'git {' '.join(arguments)}' failed:\n{result.stderr.strip()}")
    return result.stdout.strip()


def parse_commit(message: str) -> Commit:
    """Read one commit message; a subject of another form gets an empty type."""
    subject = message.strip().partition("\n")[0]
    match = _SUBJECT.match(subject)
    description = _PULL_REQUEST_SUFFIX.sub("", match["description"] if match else subject)
    breaking = bool(match and match["breaking"]) or bool(_BREAKING_FOOTER.search(message))
    return Commit(subject, match["type"] if match else "", description, breaking)


def read_commits(repository: Path, previous: str) -> list[Commit]:
    """Return the commits since the tag of *previous*, newest first."""
    tag = f"v{previous}"
    if not _git(repository, "tag", "--list", tag):
        raise StartError(f"there is no tag {tag} for the version in VERSION; fetch the tags first")
    messages = _git(repository, "log", "--no-merges", "--format=%B%x00", f"{tag}..HEAD")
    return [parse_commit(message) for message in messages.split("\0") if message.strip()]


def choose_bump(commits: list[Commit], has_unreleased: bool, requested: str) -> str:
    """Return the version part to raise, or refuse when nothing asks for a release."""
    breaking = any(commit.breaking for commit in commits)
    types = {commit.type for commit in commits}
    if requested == "patch" and breaking:
        raise StartError("a patch version may not hold a breaking change; choose minor or major")
    if requested != "auto":
        return requested
    bump = "major" if breaking else "minor" if "feat" in types else ""
    if not bump and (types & {"fix", "perf"} or has_unreleased):
        bump = "patch"
    if not bump:
        raise StartError(
            "no feat, fix or perf commit and no '## Unreleased' changelog section since the last "
            "release; choose the bump by hand to release anyway"
        )
    return bump


def raise_version(version: str, bump: str, requested: str) -> str:
    """Return *version* raised by *bump*; before 1.0 only a requested major leaves 0.x."""
    major, minor, patch = (int(part) for part in version.split("."))
    if bump == "major" and major == 0 and requested != "major":
        bump = "minor"
    raised = {
        "major": (major + 1, 0, 0),
        "minor": (major, minor + 1, 0),
        "patch": (major, minor, patch + 1),
    }
    return ".".join(str(part) for part in raised[bump])


def write_notes(commits: list[Commit]) -> str:
    """Return the body of a changelog section made from the commit subjects, oldest first."""
    entries: dict[str, list[str]] = {}
    for commit in reversed(commits):
        heading = _CHANGELOG_HEADINGS.get(commit.type)
        if heading:
            text = commit.description[0].upper() + commit.description[1:].rstrip(".")
            entries.setdefault(heading, []).append(f"- {text}.")
    return "\n\n".join(
        f"### {heading}\n\n" + "\n".join(entries[heading])
        for heading in ("Features", "Fixes")
        if heading in entries
    )


def read_unreleased(repository: Path) -> str | None:
    """Return the body of the `## Unreleased` changelog section, or None without that section."""
    content = (repository / "CHANGELOG.md").read_text(encoding="utf-8")
    section = re.search(r"^## Unreleased[ \t]*$(.*?)(?=^## |\Z)", content, re.MULTILINE | re.DOTALL)
    return section[1].strip() if section else None


def next_tag(repository: Path, version: str, mode: str) -> str:
    """Return the tag of the release, with the next free number for a test release."""
    if _git(repository, "tag", "--list", f"v{version}"):
        raise StartError(f"the tag v{version} exists already")
    if mode != "test-release":
        return f"v{version}"
    tags = _git(repository, "tag", "--list", f"v{version}rc*").splitlines()
    numbers = [int(tag.rpartition("rc")[2]) for tag in tags if tag.rpartition("rc")[2].isdigit()]
    return f"v{version}rc{max(numbers, default=0) + 1}"


def make_plan(repository: Path, mode: str, requested: str) -> Plan:
    """Work out the next release without changing anything."""
    previous = release.check_all_in_sync(repository)
    commits = read_commits(repository, previous)
    if not commits:
        raise StartError(f"nothing was merged since v{previous}")
    unreleased = read_unreleased(repository)
    bump = choose_bump(commits, bool(unreleased), requested)
    version = raise_version(previous, bump, requested)
    notes = unreleased or write_notes(commits)
    if not notes:
        raise StartError("there are no release notes; add an '## Unreleased' changelog section")
    if any(commit.breaking for commit in commits) and not _BREAKING_HEADING.search(notes):
        raise StartError(
            "a commit holds a breaking change; describe it in CHANGELOG.md, in the '## Unreleased' "
            "section under '### Breaking Changes' (doc/versioning.md)"
        )
    return Plan(previous, version, next_tag(repository, version, mode), commits, notes)


def describe(plan: Plan) -> str:
    """Return the plan as Markdown, for the terminal and for the summary of the workflow run."""
    lines = [f"## {plan.tag}", "", f"The last release is v{plan.previous}.", ""]
    old_range, new_range = (release.pre_1_0_range(v) for v in (plan.previous, plan.version))
    if old_range != new_range:
        lines += [
            f"**Packs:** a pack that supports only `{old_range}` cannot be installed on "
            f"{plan.version}. Widen the range of the published packs first.",
            "",
        ]
    lines += ["### Commits", "", *(f"- `{commit.subject}`" for commit in plan.commits), ""]
    return "\n".join([*lines, "### Release notes", "", plan.notes.replace("### ", "#### "), ""])


def commit_release(repository: Path, plan: Plan) -> None:
    """Write the version and the changelog, commit them and tag the commit, all on this machine."""
    if _git(repository, "status", "--porcelain"):
        raise StartError("the working tree is not clean; commit or stash first")
    changelog = repository / "CHANGELOG.md"
    if not read_unreleased(repository):
        content = re.sub(
            r"^## Unreleased[ \t]*\n+", "", changelog.read_text(encoding="utf-8"), flags=re.MULTILINE
        )
        changelog.write_text(f"## Unreleased\n\n{plan.notes}\n\n{content}", encoding="utf-8")
    release.bump_all(plan.version, repository)
    release.stamp_changelog(plan.version, repository)
    identity = ["-c", f"user.name={_COMMITTER_NAME}", "-c", f"user.email={_COMMITTER_EMAIL}"]
    message = f"chore(release): {plan.tag}"
    _git(repository, *identity, "commit", "--no-gpg-sign", "--all", "--message", message)
    _git(repository, "tag", "--no-sign", plan.tag)


def push_release(repository: Path, plan: Plan, mode: str) -> None:
    """Push the tag, and for a release `master` with it: both arrive or neither does."""
    references = [f"refs/tags/{plan.tag}"]
    if mode == "release":
        references.append(f"HEAD:refs/heads/{_RELEASE_BRANCH}")
    _git(repository, "push", "--atomic", "origin", *references)


def start(repository: Path, mode: str, requested: str, push: bool) -> None:
    plan = make_plan(repository, mode, requested)
    print(describe(plan))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(describe(plan))
    if mode == "preview":
        return
    commit_release(repository, plan)
    if push:
        push_release(repository, plan, mode)
    print(f"{'Pushed' if push else 'Committed and tagged, not pushed:'} {plan.tag}")


def main(argv: list[str] | None = None, repository: Path = _REPO_ROOT) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=("preview", "test-release", "release"), default="preview")
    parser.add_argument("--bump", choices=("auto", *_BUMPS), default="auto")
    parser.add_argument("--push", action="store_true", help="push the tag, and master for a release")
    arguments = parser.parse_args(argv)
    status = 0
    try:
        start(repository, arguments.mode, arguments.bump, arguments.push)
    except (StartError, release.ReleaseError) as error:
        print(f"REFUSED: {error}", file=sys.stderr)
        status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
