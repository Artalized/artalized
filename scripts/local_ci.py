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

"""Run the pull request checks of .github/workflows/ci.yml on this machine, side by side.

Usage: python3 scripts/local_ci.py [--full] [--only NAME ...] [--list]

Lint, types and the repository checks run as a whole, which takes seconds. Of the tests only the
related ones run: those the branch touched, those named after a module it changed, and those that
landed on the base since the branch left it, because two changes that each passed can break each
other's tests. A break that no name connects to the change is missed; `--full` runs every suite.

The exit code is 0 only when every check ran and reported nothing but the failures listed in
scripts/local-ci-known-failures.txt. That list holds what already failed on master when the
script was introduced; a new failure is fixed, not listed. An entry that no longer fails is
named at the end, so that it can be removed. A test that fails is tried once more alone, because
some tests measure time and fail on a busy machine; one that passes then is reported as unstable.

Two parts of ci.yml are not run here: the coverage floor (`python3 scripts/coverage_gate.py`)
and the overlap check, which needs its private inputs.

LAND_BASE names the commit the change is compared with; without it that is the merge base with
origin/master. The landing script sets it. A landing does not check the sign-off of the commits: a
pipeline cannot certify the origin of a change in a person's name, and the squash merge replaces its
commits. The check stays in every other run.
"""

import argparse
import os
import re
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ElementTree
from collections import Counter
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOWN_FAILURES_FILE = REPO_ROOT / "scripts" / "local-ci-known-failures.txt"
PACKAGES = {
    "pipeline": "artalized_pipeline",
    "server": "artalized_server",
    "cli": "artalized_cli",
    "mock": "artalized_mock",
}
# The share of the processors each suite gets. Together they leave about a fifth of the machine
# free, because a server and other work usually run beside this script.
WORKER_SHARES = {"pipeline": 0.4, "server": 0.3, "cli": 0.1}
SUITE_ARGUMENTS = {"server": ["--ignore=tests/integration/test_mcp_e2e.py"]}
PYTEST = ["uv", "run", "pytest", "-q", "-p", "no:cacheprovider", "-o", "junit_family=xunit1"]
# A test that fails beside everything else gets one second try alone. More new failures than this
# are no matter of load, and trying them all one by one would take too long.
MAX_SECOND_TRIES = 10
NICENESS = 10
TEST_FILE = re.compile(r"(?:^|/)test_[^/]*\.py$")
# A module name this short or general says nothing about the tests that carry it in their name.
MIN_MODULE_NAME = 4
GENERAL_MODULE_NAMES = {"init", "main"}
OUTPUT_TAIL_LINES = 40
LINE_NUMBERS = re.compile(r"^([^\s:]+):\d+(?::\d+)?:")


@dataclass(frozen=True)
class Check:
    """One command; `failures` reads what failed from its output and its JUnit report."""

    name: str
    directory: str
    command: list[str]
    failures: Callable[[str, Path], set[str]]


@dataclass(frozen=True)
class Outcome:
    check: Check
    failures: set[str]
    output: str
    seconds: float
    unstable: frozenset[str] = frozenset()


def failed_tests(_output: str, report: Path) -> set[str]:
    """The pytest ids of the failed tests of a JUnit report, which is in the xunit1 form that names the file."""
    if not report.is_file():
        return set()
    failed = set()
    for case in ElementTree.parse(report).iter("testcase"):
        if case.find("failure") is None and case.find("error") is None:
            continue
        file, class_name = case.get("file") or "", case.get("classname") or ""
        module = file.removesuffix(".py").replace("/", ".")
        classes = class_name.removeprefix(module).strip(".").split(".")
        failed.add("::".join(part for part in (file, *classes, case.get("name")) if part))
    return failed


def numbered(findings: Iterable[str]) -> set[str]:
    """The findings as a set in which a repeated one stays visible: the second is `<finding> #2`."""
    seen: Counter[str] = Counter()
    result = set()
    for finding in findings:
        seen[finding] += 1
        result.add(finding if seen[finding] == 1 else f"{finding} #{seen[finding]}")
    return result


def reported_lines(output: str, _report: Path) -> set[str]:
    """The findings a tool prints as `path:line: text`, without the line, which moves with any edit."""
    return numbered(
        LINE_NUMBERS.sub(r"\1:", line)
        for line in output.splitlines()
        if LINE_NUMBERS.match(line) and ": note:" not in line
    )


def reported_files(output: str, _report: Path) -> set[str]:
    """The files of such findings. The text of a publication finding is a name no published file may hold."""
    matches = (LINE_NUMBERS.match(line) for line in output.splitlines())
    return numbered(match.group(1) for match in matches if match)


def no_details(_output: str, _report: Path) -> set[str]:
    return set()


def suite(name: str, directory: str, processors: int, tests: list[str] | None) -> Check:
    """The tests of a component; `tests` limits it to these files, None runs them all."""
    command = [*PYTEST, "--junitxml={report}"]
    workers = int(processors * WORKER_SHARES.get(name, 0))
    if tests is not None:
        workers = min(workers, len(tests))
    if workers > 1:
        command += ["-n", str(workers), "--dist", "loadfile"]
    command += SUITE_ARGUMENTS.get(name, []) + (tests or [])
    return Check(f"tests-{name}", directory, command, failed_tests)


def git_lines(*arguments: str) -> list[str]:
    result = subprocess.run(["git", *arguments], cwd=REPO_ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"local_ci: git {' '.join(arguments)}: {result.stderr.strip()}")
    return result.stdout.splitlines()


def merge_base() -> str:
    return git_lines("merge-base", os.environ.get("LAND_BASE") or "origin/master", "HEAD")[0]


def fork_point(base: str) -> str:
    """The commit the branch left the base at, also after the base was merged into it."""
    own = git_lines("rev-list", "--first-parent", "HEAD", f"^{base}")
    return git_lines("rev-parse", f"{own[-1]}^")[0] if own else base


def related_tests(changed: list[str], landed: list[str], tests: list[str]) -> set[str]:
    """The test files `changed` touches or names, and those `landed` touches."""
    names = set()
    for path in changed:
        if path.endswith((".py", ".sh")) and not TEST_FILE.search(path):
            name = Path(path).stem.replace("-", "_").strip("_")
            if len(name) >= MIN_MODULE_NAME and name not in GENERAL_MODULE_NAMES:
                names.add(name)
    touched = {*changed, *landed}
    named = (
        re.compile(rf"_(?:{'|'.join(map(re.escape, sorted(names)))})(?:_|\.py$)") if names else None
    )
    return {
        test for test in tests if test in touched or (named and named.search(test.split("/")[-1]))
    }


def selected_tests() -> set[str]:
    base = merge_base()
    changed = git_lines("diff", "--name-only", base, "HEAD")
    landed = git_lines("diff", "--name-only", fork_point(base), base)
    return related_tests(changed, landed, [f for f in git_lines("ls-files") if TEST_FILE.search(f)])


def all_checks(processors: int, related: set[str] | None) -> list[Check]:
    """Every check; `related` limits the suites to these test files and leaves out a suite without one."""
    checks = []
    for name, directory in [*((name, name) for name in PACKAGES), ("scripts", "tests/scripts")]:
        prefix = f"{directory}/"
        tests = None
        if related is not None:
            tests = sorted(t.removeprefix(prefix) for t in related if t.startswith(prefix))
        if tests is None or tests:
            checks.append(suite(name, directory, processors, tests))
    for name, package in PACKAGES.items():
        checks += [
            Check(f"ruff-{name}", name, ["uv", "run", "ruff", "check", "."], no_details),
            Check(
                f"format-{name}",
                name,
                ["uv", "run", "ruff", "format", "--check", "."],
                no_details,
            ),
            Check(f"mypy-{name}", name, ["uv", "run", "mypy", package], reported_lines),
        ]
    # The public repository does not carry this check: it guards what leaves the private one.
    publication_script = "scripts/check_publication_tree.py"
    if (REPO_ROOT / publication_script).is_file():
        command = [sys.executable, publication_script, "framework"]
        checks.append(Check("publication-tree", ".", command, reported_files))
    checks += [
        Check(
            "conflict-markers",
            ".",
            [sys.executable, "scripts/check-conflict-markers.py"],
            no_details,
        ),
        Check(
            "markdown-links", ".", [sys.executable, "scripts/check-markdown-links.py"], no_details
        ),
        Check(
            "sign-off",
            ".",
            [sys.executable, "scripts/check-dco.py", f"{merge_base()}..HEAD"],
            no_details,
        ),
    ]
    return checks


def run_check(check: Check, report_directory: Path) -> Outcome:
    """Run one check. A command that fails without a failure it can name fails as a whole."""
    report = report_directory / f"{check.name}.xml"
    command = [part.replace("{report}", str(report)) for part in check.command]
    environment = {key: value for key, value in os.environ.items() if key != "VIRTUAL_ENV"}
    started = time.monotonic()
    result = subprocess.run(
        ["nice", "-n", str(NICENESS), *command],
        cwd=REPO_ROOT / check.directory,
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
    )
    failures: set[str] = set()
    if result.returncode != 0:
        named = check.failures(result.stdout, report)
        # pytest exits 1 for failed tests; any other code means that the run itself broke.
        complete = result.returncode == 1 and named
        failures = {f"{check.name}: {failure}" for failure in named}
        if not complete:
            failures.add(f"{check.name}: exit code {result.returncode}")
    return Outcome(check, failures, result.stdout, time.monotonic() - started)


def second_try(outcome: Outcome, known: set[str], report_directory: Path) -> Outcome:
    """Run the new failed tests of a suite again, without the load of the other checks beside them.

    Some tests measure time, and they fail on a busy machine. Those that pass now are reported as
    unstable and do not count as failed.
    """
    check = outcome.check
    prefix = f"{check.name}: "
    tests = sorted(failure.removeprefix(prefix) for failure in outcome.failures - known)
    if check.failures is not failed_tests or not 0 < len(tests) <= MAX_SECOND_TRIES:
        return outcome
    if any("::" not in test for test in tests):
        return outcome
    command = [*PYTEST, "--junitxml={report}", *tests]
    again = run_check(Check(check.name, check.directory, command, failed_tests), report_directory)
    passed = frozenset(prefix + test for test in tests) - again.failures
    return replace(
        outcome,
        failures=(outcome.failures - passed) | again.failures,
        output=again.output,
        seconds=outcome.seconds + again.seconds,
        unstable=passed,
    )


def known_failures(path: Path) -> set[str]:
    lines = path.read_text(encoding="utf-8").splitlines() if path.is_file() else []
    return {line.strip() for line in lines if line.strip() and not line.startswith("#")}


def report(outcomes: list[Outcome], known: set[str], every_test: bool = True) -> int:
    """Print the result, new failures last, and return the exit code."""
    new_failures: list[str] = []
    for outcome in outcomes:
        new = sorted(outcome.failures - known)
        new_failures += new
        verdict = "FAIL" if new else "pass"
        listed = len(outcome.failures) - len(new)
        note = f" ({listed} known)" if listed else ""
        print(f"{verdict}  {outcome.check.name}  {outcome.seconds:.0f}s{note}")
    # A related run may not have run a listed test, which says nothing about it.
    complete = [o.check for o in outcomes if every_test or o.check.failures is not failed_tests]
    prefixes = tuple(f"{check.name}: " for check in complete)
    failed = set().union(*(outcome.failures for outcome in outcomes))
    fixed = sorted(entry for entry in known - failed if entry.startswith(prefixes))
    if fixed:
        print(f"\nNo longer failing, remove from {KNOWN_FAILURES_FILE.relative_to(REPO_ROOT)}:")
        print("\n".join(fixed))
    unstable = sorted(set().union(*(outcome.unstable for outcome in outcomes)))
    if unstable:
        print("\nFailed at first and passed on a second try alone:")
        print("\n".join(unstable))
    for outcome in outcomes:
        if outcome.failures - known:
            print(f"\n--- {outcome.check.name}: end of its output ---")
            print("\n".join(outcome.output.splitlines()[-OUTPUT_TAIL_LINES:]))
    if new_failures:
        print(f"\n{len(new_failures)} new failure(s):")
        print("\n".join(new_failures))
        return 1
    print("\nNo new failure.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--only", nargs="+", metavar="NAME", help="run only these checks")
    parser.add_argument("--full", action="store_true", help="run every test, not the related ones")
    parser.add_argument("--list", action="store_true", help="print the names of the checks")
    arguments = parser.parse_args(argv)
    everything = arguments.full or arguments.list
    checks = all_checks(os.cpu_count() or 1, None if everything else selected_tests())
    names = [check.name for check in checks]
    if arguments.list:
        print("\n".join(names))
        return 0
    if os.environ.get("LAND_BASE") and not arguments.only:
        print("Not checked at a landing: the sign-off of the commits.")
        checks = [check for check in checks if check.name != "sign-off"]
    unknown = sorted(set(arguments.only or []) - {check.name for check in checks})
    if unknown:
        parser.error(f"unknown check(s), or no related test in them: {', '.join(unknown)}")
    selected = [check for check in checks if not arguments.only or check.name in arguments.only]
    with tempfile.TemporaryDirectory(prefix="local-ci-") as directory:
        with ThreadPoolExecutor(len(selected)) as pool:
            outcomes = list(pool.map(lambda check: run_check(check, Path(directory)), selected))
        known = known_failures(KNOWN_FAILURES_FILE)
        outcomes = [second_try(outcome, known, Path(directory)) for outcome in outcomes]
    return report(outcomes, known, arguments.full)


if __name__ == "__main__":
    sys.exit(main())
