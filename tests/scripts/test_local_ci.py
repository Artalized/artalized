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

"""scripts/local_ci.py passes a change only when nothing but the listed failures failed."""

import importlib.util
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("local_ci", REPO_ROOT / "scripts" / "local_ci.py")
local_ci = importlib.util.module_from_spec(SPEC)
sys.modules["local_ci"] = local_ci
SPEC.loader.exec_module(local_ci)

TYPE_ERROR = "app/main.py:12: error: Incompatible types  [assignment]"
KNOWN = "types: app/main.py: error: Incompatible types  [assignment]"


def _exit_code(tmp_path: Path, script: str, known: set[str], reader=local_ci.reported_lines) -> int:
    check = local_ci.Check("types", ".", ["bash", "-c", script], reader)
    return local_ci.report([local_ci.run_check(check, tmp_path)], known)


@pytest.mark.parametrize(
    ("script", "expected"),
    [
        ("true", 0),
        (f"echo {shlex.quote(TYPE_ERROR)}; exit 1", 0),
        (f"echo {shlex.quote(TYPE_ERROR.replace('12', '99'))}; exit 1", 0),
        (f"echo {shlex.quote(TYPE_ERROR)}; echo 'app/new.py:1: error: Other'; exit 1", 1),
        (f"echo {shlex.quote(TYPE_ERROR)}; echo {shlex.quote(TYPE_ERROR)}; exit 1", 1),
        ("echo 'could not start'; exit 1", 1),
        (f"echo {shlex.quote(TYPE_ERROR)}; exit 2", 1),
    ],
    ids=["clean", "known", "known-moved", "new", "known-twice", "unnamed", "crashed"],
)
def test_only_listed_failures_pass(tmp_path, script, expected):
    assert _exit_code(tmp_path, script, {KNOWN}) == expected


def test_a_listed_failure_that_is_fixed_is_named(tmp_path, capsys):
    assert _exit_code(tmp_path, "true", {KNOWN, "other-check: not run"}) == 0

    output = capsys.readouterr().out
    assert KNOWN in output
    assert "other-check" not in output


def test_related_tests_are_the_touched_the_named_and_the_landed_ones():
    tests = [
        "cli/tests/test_subcommand_doctor.py",
        "cli/tests/test_runs.py",
        "server/tests/test_api.py",
        "server/tests/test_landed.py",
        "server/tests/test_touched.py",
    ]
    changed = [
        "cli/artalized_cli/commands/doctor.py",
        "server/tests/test_touched.py",
        "doc/runs.md",
    ]
    changed.append("server/artalized_server/api.py")

    related = local_ci.related_tests(changed, ["server/tests/test_landed.py"], tests)

    assert related == {tests[0], tests[3], tests[4]}


def test_the_fork_point_is_found_after_the_base_was_merged_in(tmp_path, monkeypatch):
    def git(*arguments: str) -> str:
        identity = ["-c", "user.name=T", "-c", "user.email=t@example.invalid"]
        command = ["git", *identity, *arguments]
        result = subprocess.run(command, cwd=tmp_path, check=True, capture_output=True, text=True)
        return result.stdout.strip()

    git("init", "-q", "-b", "master")
    git("commit", "-q", "--allow-empty", "-m", "fork")
    fork = git("rev-parse", "HEAD")
    git("switch", "-q", "-c", "feature")
    git("commit", "-q", "--allow-empty", "-m", "feature")
    git("switch", "-q", "master")
    git("commit", "-q", "--allow-empty", "-m", "landed")
    base = git("rev-parse", "HEAD")
    git("switch", "-q", "feature")
    git("merge", "-q", "--no-edit", "master")
    monkeypatch.setattr(local_ci, "REPO_ROOT", tmp_path)

    assert local_ci.fork_point(base) == fork


def _suite_outcome(tmp_path: Path, body: str):
    (tmp_path / "test_sample.py").write_text(body)
    command = [*local_ci.PYTEST, "--junitxml={report}", "test_sample.py"]
    check = local_ci.Check("tests-sample", str(tmp_path), command, local_ci.failed_tests)
    first = local_ci.run_check(check, tmp_path)
    return first, local_ci.second_try(first, set(), tmp_path)


def test_a_test_that_fails_twice_is_reported_by_its_pytest_id(tmp_path):
    body = "class TestIt:\n    def test_good(self): pass\n    def test_bad(self): assert False\n"

    first, second = _suite_outcome(tmp_path, body)

    expected = {"tests-sample: test_sample.py::TestIt::test_bad"}
    assert (first.failures, second.failures, second.unstable) == (expected, expected, frozenset())


def test_a_test_that_passes_alone_is_unstable_and_not_failed(tmp_path, capsys):
    body = """from pathlib import Path
def test_slow():
    marker = Path(__file__).with_name("tried")
    tried = marker.exists()
    marker.touch()
    assert tried
"""

    first, second = _suite_outcome(tmp_path, body)

    assert first.failures and not second.failures
    assert local_ci.report([second], set()) == 0
    assert (
        "passed on a second try alone:\ntests-sample: test_sample.py::test_slow"
        in capsys.readouterr().out
    )


@pytest.mark.parametrize(("land_base", "checked"), [("", True), ("HEAD", False)])
def test_only_a_landing_leaves_out_the_sign_off(monkeypatch, land_base, checked):
    ran = []
    monkeypatch.setenv("LAND_BASE", land_base)
    monkeypatch.setattr(local_ci, "merge_base", lambda: "HEAD")
    monkeypatch.setattr(local_ci, "selected_tests", set)
    monkeypatch.setattr(
        local_ci,
        "run_check",
        lambda check, _directory: ran.append(check.name) or local_ci.Outcome(check, set(), "", 0),
    )

    assert local_ci.main([]) == 0
    assert ("sign-off" in ran) is checked
    publication_script = local_ci.REPO_ROOT / "scripts" / "check_publication_tree.py"
    assert ("publication-tree" in ran) is publication_script.is_file()
