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

"""Tests for the REQ-PLATFORM-060 exercise runner and its CLI."""

import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline import exercise_run
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.exercise_run import build_engine_command, run_exercise
from artalized_pipeline.exercises import Exercise, ExerciseError, UnscriptedPromptError
from artalized_pipeline.pack_generator import GeneratorDeclaration, GeneratorOwner
from artalized_pipeline.runner import DIALOG_INVALID_ANSWER_MARKER

_RECIPE = {"commits": [{"message": "init", "files": {"a.txt": "one"}}]}


def _exercise(branch=None, checks=None):
    body = {
        "trigger_inputs": {},
        "workspace_snapshot": {"recipe": _RECIPE},
        "checks": checks or [{"type": "run_status", "equals": "completed"}],
    }
    if branch:
        body["branch"] = branch
    return body


def _write_pipeline(tmp_path: Path, exercises: dict) -> Path:
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "check": {
                    "type": "script",
                    "script": "exit 0",
                    "input": {"upstream_output": "${nodes.begin.output}"},
                    "outputs": {"mode": "return_code", "map": {"0": "success", "1": "failure"}},
                },
                "on_success": {
                    "type": "script",
                    "script": "echo ok",
                    "input": {"upstream_output": "${nodes.check.success}"},
                },
                "on_failure": {
                    "type": "script",
                    "script": "echo bad",
                    "input": {"upstream_output": "${nodes.check.failure}"},
                },
            }
        ),
    )
    (tmp_path / "pipeline.exercises.json").write_text(
        json.dumps({"schema_version": 1, "exercises": exercises})
    )
    return pipeline_path


@pytest.fixture
def pipeline(tmp_path):
    return _write_pipeline(
        tmp_path,
        {
            "happy": _exercise(branch="check=success"),
            "wrong-branch": _exercise(branch="check=failure"),
            "bad-check": _exercise(checks=[{"type": "file_exists", "path": "missing.txt"}]),
        },
    )


class TestRunExercise:
    def test_passing_exercise_reports_ran_and_skipped(self, tmp_path, pipeline):
        report = run_exercise(tmp_path, pipeline, "happy")
        assert report.passed, report.to_dict()
        assert "on_success" in report.nodes_ran
        assert "on_failure" in report.nodes_skipped

    def test_other_branch_fails_with_mismatch_message(self, tmp_path, pipeline):
        report = run_exercise(tmp_path, pipeline, "wrong-branch")
        assert not report.passed
        assert "declared 'check=failure'" in report.branch_detail
        assert "actual 'check=success'" in report.branch_detail

    def test_failing_check_without_branch_names_the_check(self, tmp_path, pipeline):
        report = run_exercise(tmp_path, pipeline, "bad-check")
        assert not report.passed
        assert report.branch_ok
        assert any("missing.txt" in result.detail for result in report.checks if not result.passed)

    def test_declared_branch_is_reported_as_taken(self, tmp_path, pipeline):
        report = run_exercise(tmp_path, pipeline, "happy")
        assert report.branch_taken == "check=success"
        assert "on_success" in report.terminals

    def test_undeclared_branch_still_reports_the_path_taken(self, tmp_path, pipeline):
        report = run_exercise(tmp_path, pipeline, "bad-check")
        assert report.branch_taken == "check=success"

    def test_mismatching_run_reports_the_actual_path(self, tmp_path, pipeline):
        report = run_exercise(tmp_path, pipeline, "wrong-branch")
        assert report.branch_taken == "check=success"

    def test_no_assert_leaves_branch_fields_empty(self, tmp_path, pipeline):
        report = run_exercise(tmp_path, pipeline, "happy", assert_outcomes=False)
        assert report.branch_taken is None
        assert report.terminals == []

    def test_to_dict_carries_branch_taken_and_terminals(self, tmp_path, pipeline):
        payload = run_exercise(tmp_path, pipeline, "happy").to_dict()
        assert payload["branch_taken"] == "check=success"
        assert payload["terminals"]
        assert "branch_detail" in payload

    def test_a_run_past_its_timeout_is_stopped_and_reported(self, tmp_path):
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "slow": {
                        "type": "script",
                        "script": "sleep 30",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                }
            ),
        )
        (tmp_path / "pipeline.exercises.json").write_text(
            json.dumps({"schema_version": 1, "exercises": {"slow": _exercise()}})
        )
        with pytest.raises(ExerciseError, match="exceeded 1s"):
            run_exercise(tmp_path, pipeline_path, "slow", timeout_seconds=1)

    def test_unknown_exercise_lists_declared_names(self, tmp_path, pipeline):
        with pytest.raises(ExerciseError, match="happy"):
            run_exercise(tmp_path, pipeline, "nope")


def _write_config_gated_pipeline(tmp_path: Path, exercises: dict) -> Path:
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "gated": {
                    "type": "script",
                    "script": "echo gated",
                    "input": {"upstream_output": "${nodes.begin.output}"},
                    "when": 'config.flag == "on"',
                    "when_false": "continue",
                },
            }
        ),
    )
    (tmp_path / "pipeline.config.json").write_text(json.dumps({"flag": "off"}))
    (tmp_path / "pipeline.exercises.json").write_text(
        json.dumps({"schema_version": 1, "exercises": exercises})
    )
    return pipeline_path


class TestDeclaredRunSettings:
    def test_declared_config_reaches_the_run(self, tmp_path):
        pipeline_path = _write_config_gated_pipeline(
            tmp_path,
            {"on": {**_exercise(), "config": {"flag": "on"}}, "off": _exercise()},
        )
        assert "gated" in run_exercise(tmp_path, pipeline_path, "on").nodes_ran
        assert "gated" not in run_exercise(tmp_path, pipeline_path, "off").nodes_ran

    def test_the_exercise_profile_applies_when_the_caller_names_none(self, tmp_path, monkeypatch):
        h.write_binding(tmp_path, "test-pipeline", "default", {})
        h.write_binding(tmp_path, "test-pipeline", "real", {})
        pipeline_path = _write_config_gated_pipeline(
            tmp_path, {"real": {**_exercise(), "binding_profile": "real"}}
        )
        commands: list[list[str]] = []

        def _record(command, *_args, **_kwargs):
            commands.append(command)
            return ""

        monkeypatch.setattr(exercise_run, "_execute_run", _record)
        run_exercise(tmp_path, pipeline_path, "real")
        run_exercise(tmp_path, pipeline_path, "real", binding_profile="default")
        assert [c[c.index("--binding-profile") + 1] for c in commands] == ["real", "default"]

    def test_the_effective_profile_validates_the_created_run(self, tmp_path, monkeypatch):
        h.write_binding(tmp_path, "test-pipeline", "real", {})
        pipeline_path = _write_config_gated_pipeline(
            tmp_path, {"real": {**_exercise(), "binding_profile": "real"}}
        )
        profiles: list[str | None] = []
        real_create = exercise_run.create_test_run

        def _record(*args, **kwargs):
            profiles.append(kwargs.get("binding_profile"))
            return real_create(*args, **kwargs)

        monkeypatch.setattr(exercise_run, "create_test_run", _record)
        monkeypatch.setattr(exercise_run, "_execute_run", lambda *_args, **_kwargs: "")

        run_exercise(tmp_path, pipeline_path, "real", assert_outcomes=False)

        assert profiles == ["real"]

    def test_prepare_runs_on_the_materialized_workspace_before_the_run(self, tmp_path):
        pipeline_path = _write_config_gated_pipeline(
            tmp_path,
            {"prepared": _exercise(checks=[{"type": "file_exists", "path": "prepared.txt"}])},
        )
        seen: list[Path] = []

        def _prepare(repo: Path) -> None:
            seen.append(repo)
            (repo / "prepared.txt").write_text("ready\n")
            subprocess.run(["git", "add", "prepared.txt"], cwd=repo, check=True)

        report = run_exercise(tmp_path, pipeline_path, "prepared", prepare=_prepare)
        assert report.passed, report.to_dict()
        assert seen and seen[0].name == "repo"


class TestExecCwd:
    def test_the_run_executes_in_the_declared_worktree(self, tmp_path):
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "mark": {
                        "type": "script",
                        "script": "git branch --show-current > here.txt",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                }
            ),
        )
        recipe = {
            **_RECIPE,
            "branches": {"feature": {"from": "master", "commits": [{"message": "f"}]}},
            "worktrees": {".worktrees/feature": "feature"},
        }
        exercise = {
            "trigger_inputs": {},
            "workspace_snapshot": {"recipe": recipe},
            "exec_cwd": ".worktrees/feature",
            "checks": [
                {"type": "file_contains", "path": ".worktrees/feature/here.txt", "text": "feature"}
            ],
        }
        (tmp_path / "pipeline.exercises.json").write_text(
            json.dumps({"schema_version": 1, "exercises": {"in-worktree": exercise}})
        )
        report = run_exercise(tmp_path, pipeline_path, "in-worktree")
        assert report.passed, report.to_dict()


class TestEngineCommand:
    def test_exec_cwd_is_passed_through(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml",
            tmp_path,
            tmp_path / "s.db",
            "run-1",
            None,
            {},
            None,
            tmp_path / "wt",
        )
        assert command[command.index("--exec-cwd") + 1] == str(tmp_path / "wt")

    def test_config_overrides_are_passed_through(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml", tmp_path, tmp_path / "s.db", "run-1", None, {}, {"flag": "on"}
        )
        assert command[command.index("--config") + 1] == "flag=on"

    def test_default_profile_is_passed_through_without_running(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml", tmp_path, tmp_path / "s.db", "run-1", "default", {"topic": "t"}
        )
        assert command[command.index("--binding-profile") + 1] == "default"
        assert "topic=t" in command

    def test_command_runs_the_run_id_worker(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml", tmp_path, tmp_path / "s.db", "run-1", None, {}
        )
        assert command[command.index("--run-id") + 1] == "run-1"

    def test_no_profile_omits_the_override(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml", tmp_path, tmp_path / "s.db", "run-1", None, {}
        )
        assert "--binding-profile" not in command


def test_scratch_repo_copies_the_callers_external_config_root(tmp_path):
    """REQ-CLI-026: the caller's configuration is read from its config root, not `<workspace>/.artalized/`."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "cfg"
    (root / "pipelines").mkdir(parents=True)
    pipeline = root / "pipelines" / "p.yaml"
    pipeline.write_text("pipeline: {}\n", encoding="utf-8")
    repo = tmp_path / "scratch"
    repo.mkdir()
    bind_config_root(workspace, root)
    try:
        exercise_run._install_workspace_content(workspace, repo)
        installed = exercise_run._installed_pipeline_copy(workspace, pipeline, repo)
    finally:
        unbind_config_root(workspace)

    assert installed == repo / ".artalized" / "pipelines" / "p.yaml"
    assert installed.read_text(encoding="utf-8") == "pipeline: {}\n"


def test_scratch_repo_carries_the_content_a_declared_generator_reads_at_run_time(
    tmp_path, monkeypatch
):
    """The extension's declared runtime paths are copied into the scratch repo and kept out of `git status`."""
    workspace = tmp_path / "ws"
    (workspace / "tool" / "scripts").mkdir(parents=True)
    (workspace / "tool" / "scripts" / "helper.py").write_text("print('hi')\n", encoding="utf-8")
    (workspace / "tool" / "scripts" / "notes.txt").write_text("not declared\n", encoding="utf-8")
    declaration = GeneratorDeclaration(
        pack="synthetic",
        command=("python", "generate.py"),
        input_paths=(),
        input_settings=(),
        runtime_paths=("tool/scripts/*.py",),
        executables=(),
    )
    owner = GeneratorOwner("extension", declaration, tmp_path / "extension")
    monkeypatch.setattr(
        exercise_run, "generating_extensions", lambda _workspace: {"synthetic": owner}
    )
    repo = tmp_path / "scratch"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)

    exercise_run._install_workspace_content(workspace, repo)

    assert (repo / "tool" / "scripts" / "helper.py").is_file()
    assert not (repo / "tool" / "scripts" / "notes.txt").exists()
    assert "/tool/scripts/*.py" in (repo / ".git" / "info" / "exclude").read_text(encoding="utf-8")


def test_linked_worktrees_of_a_scratch_repo_carry_the_runtime_content(tmp_path, monkeypatch):
    """A node of a generated pack may work in a worktree of the recipe, whose checkout lacks the untracked content."""
    workspace = tmp_path / "ws"
    (workspace / "tool").mkdir(parents=True)
    (workspace / "tool" / "helper.py").write_text("deployed\n", encoding="utf-8")
    (workspace / "tool" / "tracked.py").write_text("deployed\n", encoding="utf-8")
    monkeypatch.setattr(exercise_run, "_generator_runtime_paths", lambda _workspace: ("tool/*.py",))
    repo = tmp_path / "scratch"
    worktree = repo / ".worktrees" / "feature"

    def git(*arguments):
        identity = ("-c", "user.name=t", "-c", "user.email=t@example.com")
        unsigned = ("-c", "commit.gpgsign=false")
        subprocess.run(["git", *identity, *unsigned, *arguments], cwd=repo, check=True)

    (repo / "tool").mkdir(parents=True)
    (repo / "tool" / "tracked.py").write_text("of the branch\n", encoding="utf-8")
    git("init", "-q")
    git("add", ".")
    git("commit", "-q", "-m", "seed")
    git("worktree", "add", "-q", "-b", "feature", str(worktree))

    exercise_run._install_runtime_content_in_linked_worktrees(workspace, repo)

    assert (worktree / "tool" / "helper.py").read_text(encoding="utf-8") == "deployed\n"
    assert (worktree / "tool" / "tracked.py").read_text(encoding="utf-8") == "of the branch\n"


def test_an_isolated_run_leaves_the_other_worktrees_of_its_repository_alone(tmp_path, monkeypatch):
    """A replay can run in the user's own repository: only an exercise's scratch repository is written to."""
    called = []
    monkeypatch.setattr(
        exercise_run,
        "_install_runtime_content_in_linked_worktrees",
        lambda *arguments: called.append(arguments),
    )
    workspace = tmp_path / "ws"
    workspace.mkdir()
    repo = tmp_path / "repo"
    subprocess.run(["git", "init", "-q", str(repo)], check=True)

    exercise_run._install_workspace_content(workspace, repo)

    assert called == []


class TestAgentNodesRanFromTheLedger:
    """agent_nodes_ran reads the agent nodes that ran in a run and its child runs."""

    @staticmethod
    def _ledger(rows, runs):
        import sqlite3

        connection = sqlite3.connect(":memory:")
        connection.execute("CREATE TABLE runs (id TEXT, pipeline_id TEXT, parent_run_id TEXT)")
        connection.execute(
            "CREATE TABLE node_runs (run_id TEXT, node_id TEXT, short_id TEXT, status TEXT)"
        )
        connection.executemany("INSERT INTO runs VALUES (?, ?, ?)", runs)
        connection.executemany("INSERT INTO node_runs VALUES (?, ?, ?, ?)", rows)
        return connection

    @staticmethod
    def _pipelines(tmp_path):
        import yaml

        for pipeline_id, nodes in {
            "parent": {"refine_call": "pipeline", "check": "script", "classify": "agent"},
            "child": {"refine": "agent", "test_plans": "script"},
        }.items():
            document = {
                "pipeline": {"id": pipeline_id, "nodes": {k: {"type": v} for k, v in nodes.items()}}
            }
            (tmp_path / f"{pipeline_id}.yaml").write_text(yaml.safe_dump(document))
        return tmp_path

    def test_child_run_agents_are_included_and_scripts_are_not(self, tmp_path):
        from artalized_pipeline.exercise_run import agent_nodes_ran

        ledger = self._ledger(
            [
                ("r1", "n1", "refine_call", "completed"),
                ("r1", "n2", "check", "completed"),
                ("r2", "n3", "refine", "completed"),
                ("r2", "n4", "test_plans", "completed"),
            ],
            [("r1", "parent", None), ("r2", "child", "r1")],
        )
        assert agent_nodes_ran(ledger, "r1", self._pipelines(tmp_path)) == ["refine"]

    def test_a_nested_pipelines_agent_is_found_by_its_node_type_under_the_callers_run_id(
        self, tmp_path
    ):
        import sqlite3

        from artalized_pipeline.exercise_run import agent_nodes_ran

        connection = sqlite3.connect(":memory:")
        connection.execute("CREATE TABLE runs (id TEXT, pipeline_id TEXT, parent_run_id TEXT)")
        connection.execute(
            "CREATE TABLE node_runs (run_id TEXT, node_id TEXT, short_id TEXT, status TEXT, node_type TEXT)"
        )
        connection.execute("INSERT INTO runs VALUES ('r1', 'parent', NULL)")
        connection.executemany(
            "INSERT INTO node_runs VALUES (?, ?, ?, ?, ?)",
            [
                ("r1", "n1", "refine", "completed", "pipeline"),
                ("r1", "n2", "refine", "completed", "agent"),
                ("r1", "n3", "design", "skipped", "agent"),
                ("r1", "n4", "test_plans", "completed", "script"),
            ],
        )
        assert agent_nodes_ran(connection, "r1", self._pipelines(tmp_path)) == ["refine"]

    def test_a_skipped_agent_node_did_not_run(self, tmp_path):
        from artalized_pipeline.exercise_run import agent_nodes_ran

        ledger = self._ledger([("r1", "n1", "classify", "skipped")], [("r1", "parent", None)])
        assert agent_nodes_ran(ledger, "r1", self._pipelines(tmp_path)) == []

    def test_a_missing_pipeline_file_is_undecidable(self, tmp_path):
        from artalized_pipeline.exercise_run import agent_nodes_ran
        from artalized_pipeline.exercises import ExerciseError

        ledger = self._ledger([], [("r1", "absent", None)])
        with pytest.raises(ExerciseError):
            agent_nodes_ran(ledger, "r1", tmp_path)


def _scripted_exercise(strict: bool) -> Exercise:
    return Exercise(
        name="scripted",
        trigger_inputs={},
        checks=[],
        answers=[{"match": "Did you mean", "response": "create"}],
        strict_answers=strict,
    )


def _pending_item(db_path: Path, content: str) -> None:
    exercise_run._ensure_hitl_schema(db_path)
    connection = sqlite3.connect(str(db_path))
    try:
        connection.execute(
            "INSERT INTO hitl_items (id, pipeline_id, content, status, created_at, updated_at) "
            "VALUES ('item-1', 'p', ?, 'pending', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            (content,),
        )
        connection.commit()
    finally:
        connection.close()


class TestStrictScriptedAnswers:
    """A strict run fails at the first prompt it cannot answer, never answering "yes" until the timeout."""

    def test_a_prompt_without_a_scripted_answer_is_answered_yes_by_default(self):
        assert (
            exercise_run._answer_for({"content": "Which colour?"}, _scripted_exercise(strict=False))
            == "yes"
        )

    def test_a_matched_prompt_gets_its_scripted_answer_in_strict_mode(self):
        item = {"content": "Did you mean: list / create?"}
        assert exercise_run._answer_for(item, _scripted_exercise(strict=True)) == "create"

    def test_a_scripted_answer_matches_whatever_the_capitalization_of_the_prompt(self):
        item = {"content": "DID YOU MEAN: list / create?"}
        assert exercise_run._answer_for(item, _scripted_exercise(strict=True)) == "create"

    def test_a_prompt_without_a_scripted_answer_fails_a_strict_run(self):
        with pytest.raises(
            UnscriptedPromptError, match="no scripted answer matches the prompt: Which\\s+colour"
        ) as raised:
            exercise_run._answer_for({"content": "Which\ncolour?"}, _scripted_exercise(strict=True))
        assert raised.value.reason == "unmatched"
        assert raised.value.prompt == "Which\ncolour?"
        assert "\n" not in str(raised.value)

    def test_a_prompt_re_asked_after_a_refused_answer_fails_a_strict_run_even_when_it_matches(self):
        content = f"Did you mean: list / create?\n\n{DIALOG_INVALID_ANSWER_MARKER} list, create, decline.)"
        with pytest.raises(UnscriptedPromptError, match="asked again") as raised:
            exercise_run._answer_for({"content": content}, _scripted_exercise(strict=True))
        assert raised.value.reason == "re-asked"
        assert "Did you mean" in str(raised.value)

    def test_a_re_asked_prompt_keeps_its_scripted_answer_when_the_run_is_not_strict(self):
        content = f"Did you mean: list?\n\n{DIALOG_INVALID_ANSWER_MARKER} list.)"
        assert (
            exercise_run._answer_for({"content": content}, _scripted_exercise(strict=False))
            == "create"
        )

    def test_the_engine_re_prompt_text_carries_the_marker_the_responder_looks_for(self):
        import inspect

        from artalized_pipeline import runner

        assert "DIALOG_INVALID_ANSWER_MARKER" in inspect.getsource(runner._run_dialog_pause_cycle)

    def test_draining_a_pending_prompt_raises_for_a_strict_run_and_resolves_it_otherwise(
        self, tmp_path
    ):
        db_path = tmp_path / "state.db"
        _pending_item(db_path, "Which colour?")
        with pytest.raises(UnscriptedPromptError):
            exercise_run._drain_hitl_items(db_path, _scripted_exercise(strict=True))
        exercise_run._drain_hitl_items(db_path, _scripted_exercise(strict=False))
        connection = sqlite3.connect(str(db_path))
        try:
            row = connection.execute("SELECT status, response FROM hitl_items").fetchone()
        finally:
            connection.close()
        assert row == ("resolved", "yes")

    def test_a_worker_stuck_on_an_unanswerable_prompt_is_killed_and_its_run_marked_failed(
        self, tmp_path, monkeypatch
    ):
        db_path = tmp_path / "state.db"
        _pending_item(db_path, "Which colour?")
        finished: list = []
        monkeypatch.setattr(
            exercise_run,
            "finish_test_run",
            lambda db, run_id, failure: finished.append((run_id, failure)),
        )
        command = [sys.executable, "-c", "import time; time.sleep(60)"]
        with pytest.raises(UnscriptedPromptError, match="Which colour"):
            exercise_run._execute_run(
                command, tmp_path, db_path, "run-1", _scripted_exercise(strict=True), None, 30
            )
        assert [run_id for run_id, _ in finished] == ["run-1"]
        assert isinstance(finished[0][1], UnscriptedPromptError)
