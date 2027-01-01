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

"""The review-changes pipeline: the first run of a new user, in their own repository.

The scripts run for real against scratch git repositories. One engine run under the mock binding
profile covers the AI step and the way its findings travel to the person's choice.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType

import pytest

from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.drained_process import DrainedProcess
from artalized_pipeline.run_launcher import build_worker_command, create_test_run, finish_test_run

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PACK = _REPO_ROOT / "packs" / "artalized"
_SCRIPTS = _PACK / "nodes" / "review-changes" / "scripts"
_PIPELINE_YAML = (
    Path(".artalized") / "packs-fetched" / "artalized" / "pipelines" / "review-changes.yaml"
)
_RUN_TIMEOUT_SECONDS = 90
_POLL_SECONDS = 0.05
# The server owns this table; an engine run without a server needs it for the gate.
_HITL_ITEMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS hitl_items (
    id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', response TEXT,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, run_id TEXT, node_run_id TEXT,
    node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT,
    reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT
);
"""
_FINDING = {
    "title": "Off by one",
    "file": "code.py",
    "problem": "The last item is skipped.",
    "old": "range(n - 1)",
    "new": "range(n)",
}


def _load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, _SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _git(repository: Path, *arguments: str) -> None:
    identity = ["-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
    subprocess.run(["git", *identity, *arguments], cwd=repository, check=True, capture_output=True)


def _commit(repository: Path, message: str) -> None:
    _git(repository, "add", "-A")
    _git(repository, "commit", "-q", "--allow-empty", "-m", message)


def _run_script(name: str, repository: Path, inputs: dict | None = None) -> dict:
    input_file = repository.parent / "input.json"
    output_file = repository.parent / "output.json"
    input_file.write_text(json.dumps(inputs or {}), encoding="utf-8")
    environment = dict(
        os.environ, ARTALIZED_INPUT_FILE=str(input_file), ARTALIZED_OUTPUT_FILE=str(output_file)
    )
    subprocess.run(
        [sys.executable, str(_SCRIPTS / f"{name}.py")],
        cwd=repository,
        env=environment,
        check=True,
        capture_output=True,
    )
    return json.loads(output_file.read_text(encoding="utf-8"))


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    path = tmp_path / "repository"
    path.mkdir()
    _git(path, "init", "-q")
    return path


class TestCollectChanges:
    def test_an_empty_repository_has_nothing_to_review(self, repository: Path) -> None:
        assert _run_script("collect_changes", repository)["state"] == "nothing"

    def test_an_empty_commit_has_nothing_to_review(self, repository: Path) -> None:
        _commit(repository, "initial commit")

        assert _run_script("collect_changes", repository)["state"] == "nothing"

    def test_files_are_collected_before_the_first_commit(self, repository: Path) -> None:
        (repository / "new.py").write_text("print(1)\n", encoding="utf-8")

        collected = _run_script("collect_changes", repository)

        assert collected["files"] == ["new.py"]
        assert "+print(1)" in collected["diff"]

    def test_uncommitted_changes_and_new_files_come_before_the_latest_commit(
        self, repository: Path
    ) -> None:
        (repository / "code.py").write_text("a = 1\n", encoding="utf-8")
        (repository / "committed.py").write_text("c = 1\n", encoding="utf-8")
        _commit(repository, "add code")
        (repository / "code.py").write_text("a = 2\n", encoding="utf-8")
        (repository / "ünï code.py").write_text("b = 1\n", encoding="utf-8")

        collected = _run_script("collect_changes", repository)

        assert sorted(collected["files"]) == ["code.py", "ünï code.py"]
        assert "+a = 2" in collected["diff"]
        assert "+b = 1" in collected["diff"]
        assert collected["scope"] == "your uncommitted changes, 2 files"

    def test_a_clean_tree_collects_the_latest_commit(self, repository: Path) -> None:
        (repository / "first.py").write_text("a = 1\n", encoding="utf-8")
        _commit(repository, "first")
        assert _run_script("collect_changes", repository)["files"] == ["first.py"]
        (repository / "second.py").write_text("b = 1\n", encoding="utf-8")
        _commit(repository, "second")

        collected = _run_script("collect_changes", repository)

        assert collected["files"] == ["second.py"]
        assert "second)" in collected["scope"]

    def test_secret_generated_binary_deleted_and_ignored_files_are_left_out(
        self, repository: Path
    ) -> None:
        (repository / "gone.py").write_text("a = 1\n", encoding="utf-8")
        (repository / ".gitignore").write_text("ignored.txt\n", encoding="utf-8")
        _commit(repository, "first")
        (repository / "gone.py").unlink()
        (repository / ".env.local").write_text("TOKEN=hunter2\n", encoding="utf-8")
        (repository / "ignored.txt").write_text("hunter2\n", encoding="utf-8")
        (repository / "uv.lock").write_text("hunter2\n", encoding="utf-8")
        (repository / "image.bin").write_bytes(b"\x00\x01hunter2")
        (repository / "kept.py").write_text("b = 1\n", encoding="utf-8")

        collected = _run_script("collect_changes", repository)

        assert collected["files"] == ["kept.py"]
        assert "hunter2" not in collected["diff"]
        assert "4 left out" in collected["scope"]

    def test_a_file_over_the_limit_is_left_out_whole(self, repository: Path) -> None:
        (repository / "large.py").write_text("x = 1\n" * 30_000, encoding="utf-8")
        (repository / "small.py").write_text("y = 1\n", encoding="utf-8")

        collected = _run_script("collect_changes", repository)

        assert collected["files"] == ["small.py"]
        assert "1 left out" in collected["scope"]


class TestCheckFindings:
    @pytest.fixture(autouse=True)
    def _code(self, repository: Path) -> None:
        (repository / "code.py").write_text(
            "same\nsame\nfor i in range(n - 1):\n    pass\n", encoding="utf-8"
        )
        (repository / "secret.py").write_text("range(n - 1)\n", encoding="utf-8")

    def _check(self, repository: Path, **changes: object) -> dict:
        inputs = {"files": ["code.py"], "findings": [{**_FINDING, **changes}]}
        return _run_script("check_findings", repository, inputs)

    def test_an_exact_finding_is_kept_and_shown_with_its_line_and_fix(
        self, repository: Path
    ) -> None:
        checked = self._check(repository)

        assert checked["count"] == 1
        assert checked["findings"] == [_FINDING]
        assert "1. Off by one  (code.py:3)" in checked["menu"]
        assert "- range(n - 1)" in checked["menu"]
        assert "+ range(n)" in checked["menu"]

    @pytest.mark.parametrize(
        "changes",
        [
            {"file": "secret.py"},
            {"file": "../outside.py"},
            {"old": "same"},
            {"old": "not there"},
            {"old": ""},
            {"new": "range(n - 1)"},
            {"new": None},
        ],
    )
    def test_a_finding_that_cannot_be_applied_exactly_is_dropped(
        self, repository: Path, changes: dict
    ) -> None:
        assert self._check(repository, **changes)["count"] == 0

    def test_control_characters_do_not_reach_the_terminal(self, repository: Path) -> None:
        assert "\x1b" not in self._check(repository, title="\x1b[2Jcleared")["menu"]


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ("all", [1, 2, 3]),
        (" None ", []),
        ("2", [2]),
        ("3, 1", [1, 3]),
        ("1 2", [1, 2]),
        ("4", None),
        ("0", None),
        ("", None),
        ("yes", None),
        ("1-3", None),
    ],
)
def test_only_a_clear_answer_is_accepted(answer: str, expected: list[int] | None) -> None:
    assert _load("choose_findings").parse_answer(answer, 3) == expected


@pytest.mark.parametrize(
    ("answers", "expected"),
    [(["", "", ""], []), (["", "", "what", "", "2"], [2]), (["all"], [1, 2, 3])],
)
def test_a_closed_input_ends_the_question(
    monkeypatch: pytest.MonkeyPatch, answers: list[str], expected: list[int]
) -> None:
    script = _load("choose_findings")
    remaining = iter(answers)
    monkeypatch.setattr(script, "ask", lambda _prompt: next(remaining))

    assert script.choose("menu", "Which?", 3) == expected
    assert next(remaining, None) is None


class TestApplyFixes:
    def test_only_the_picked_fix_is_applied(self, repository: Path) -> None:
        code = repository / "code.py"
        code.write_bytes(b"first = range(n - 1)\r\nsecond = 1\r\n")
        other = {**_FINDING, "title": "Other", "old": "second = 1", "new": "second = 2"}

        applied = _run_script(
            "apply_fixes", repository, {"findings": [_FINDING, other], "selected": [1]}
        )

        assert code.read_bytes() == b"first = range(n)\r\nsecond = 1\r\n"
        assert "fixed 1 of 2" in applied["message"]
        assert "[left] Other" in applied["message"]

    def test_a_fix_whose_text_is_gone_is_reported_and_not_applied(self, repository: Path) -> None:
        (repository / "code.py").write_text("changed\n", encoding="utf-8")

        applied = _run_script("apply_fixes", repository, {"findings": [_FINDING], "selected": [1]})

        assert (repository / "code.py").read_text(encoding="utf-8") == "changed\n"
        assert "[not fixed, the file changed] Off by one" in applied["message"]
        assert "Your files were not changed." in applied["message"]


def test_the_contract_copies_agree() -> None:
    bundle = _PACK / "nodes" / "review-changes" / "contract.json"
    contract = _PACK / "contracts" / "review-changes.json"

    assert bundle.read_text(encoding="utf-8") == contract.read_text(encoding="utf-8")


_PRICING = """# review-demo
def average(prices):
    return sum(prices) / len(prices)


def discounted(price, percent):
    return price * (1 + percent / 100)
"""


def _answer_pending_turn(connection: sqlite3.Connection, answers: list[str]) -> list[str]:
    """Answer the open turn, if there is one, and return its prompt in a list."""
    row = connection.execute(
        "SELECT id, content FROM hitl_items WHERE status = 'pending'"
    ).fetchone()
    if row is None:
        return []
    connection.execute(
        "UPDATE hitl_items SET status = 'resolved', response = ? WHERE id = ?",
        (answers.pop(0), row[0]),
    )
    connection.commit()
    return [row[1]]


def test_a_mock_run_asks_again_after_an_unclear_answer_and_applies_the_picked_fix(
    repository: Path, tmp_path: Path
) -> None:
    deploy_pack(_REPO_ROOT, "artalized", repository)
    # The pipeline pins `model: sonnet`; startup requires the workspace mapping to define it.
    (repository / ".artalized" / "llm_model_mapping.json").write_text(
        json.dumps({"sonnet": "mock-sonnet"}), encoding="utf-8"
    )
    _commit(repository, "set up")
    (repository / "pricing.py").write_text(_PRICING, encoding="utf-8")
    db_path = tmp_path / "state.db"
    connection = sqlite3.connect(str(db_path))
    connection.executescript(_HITL_ITEMS_SCHEMA)
    pipeline_path = repository / _PIPELINE_YAML
    run_id = create_test_run(pipeline_path, repository, db_path, inputs={}, binding_profile="mock")
    command = build_worker_command(
        run_id, pipeline_path, repository, db_path, ["--binding-profile", "mock"]
    )
    environment = dict(os.environ, ARTALIZED_SANDBOX="disabled")
    process = DrainedProcess(command, cwd=repository, env=environment, merge_stderr=False)
    prompts: list[str] = []
    answers = ["maybe", "2"]
    deadline = time.monotonic() + _RUN_TIMEOUT_SECONDS
    try:
        while process.poll() is None:
            assert time.monotonic() < deadline, "the run did not finish in time"
            if answers:
                prompts += _answer_pending_turn(connection, answers)
            time.sleep(_POLL_SECONDS)
        process.wait()
        finish_test_run(db_path, run_id, None)
        assert process.returncode == 0, process.stderr_text
        end_message = connection.execute(
            "SELECT end_message FROM runs WHERE id = ?", (run_id,)
        ).fetchone()[0]
    finally:
        process.stop()
        connection.close()

    # The third scripted finding names a file outside the change, so the menu offers two.
    assert "2. Discount is added instead of subtracted" in prompts[0]
    assert "outside the change" not in prompts[0]
    assert "That is not one of 1 to 2" in prompts[1]
    expected = _PRICING.replace("(1 + percent / 100)", "(1 - percent / 100)")
    assert (repository / "pricing.py").read_text(encoding="utf-8") == expected
    assert "fixed 1 of 2" in end_message
