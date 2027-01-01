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

"""Unit tests for REQ-PLATFORM-060 exercise format, snapshot and startup validation."""

import json
import subprocess

import pytest

import tests._helpers as h
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.exercises import (
    Exercise,
    ExerciseError,
    GitIdentity,
    SnapshotRecipe,
    evaluate_checks,
    materialize_snapshot,
    parse_exercises,
    validate_snapshot_repo,
)

_CHECKS = [{"type": "run_status", "equals": "completed"}]
_RECIPE = {
    "commits": [{"message": "init", "files": {"a.txt": "one"}}],
    "branches": {
        "feature": {"from": "master", "commits": [{"message": "f", "files": {"b.txt": "x"}}]}
    },
}


def _exercise(**overrides):
    body = {
        "trigger_inputs": {"topic": "t"},
        "workspace_snapshot": {"recipe": _RECIPE},
        "checks": _CHECKS,
    }
    body.update(overrides)
    return body


def _write_gated_pipeline(tmp_path, exercises):
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "gate": {
                    "type": "agent_router",
                    "contract": "noop:pass",
                    "input": {"raw_text": "choose"},
                    "additional_context": "choose a branch",
                },
                "left": {
                    "type": "script",
                    "script": "echo left",
                    "input": {"upstream_output": "${nodes.gate.approve}"},
                },
                "right": {
                    "type": "script",
                    "script": "echo right",
                    "input": {"upstream_output": "${nodes.gate.reject}"},
                },
            },
            inputs={"topic": {"type": "text", "label": "Topic", "source": "external"}},
        ),
    )
    (tmp_path / "pipeline.exercises.json").write_text(
        json.dumps({"schema_version": 1, "exercises": exercises})
    )
    return pipeline_path


class TestStartupValidation:
    def test_valid_set_loads(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {"approve-path": _exercise(branch="gate=approve")})
        config = validate_pipeline_startup(tmp_path, path)
        assert set(config.exercises.exercises) == {"approve-path"}
        assert config.exercises.exercises["approve-path"].branch == "gate=approve"

    def test_absent_file_yields_empty_set(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {})
        (tmp_path / "pipeline.exercises.json").unlink()
        assert validate_pipeline_startup(tmp_path, path).exercises.exercises == {}

    def test_unknown_input_refused(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {"x": _exercise(trigger_inputs={"nope": 1})})
        with pytest.raises(PipelineStartupError, match=r"exercise 'x'.*'nope'.*topic"):
            validate_pipeline_startup(tmp_path, path)

    def test_unknown_branch_node_refused(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {"x": _exercise(branch="ghost=approve")})
        with pytest.raises(PipelineStartupError, match=r"exercise 'x'.*'ghost'.*gate"):
            validate_pipeline_startup(tmp_path, path)

    def test_unknown_branch_value_refused(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {"x": _exercise(branch="gate=maybe")})
        with pytest.raises(PipelineStartupError, match=r"exercise 'x'.*'maybe'.*approve"):
            validate_pipeline_startup(tmp_path, path)

    def test_declared_profile_and_config_load(self, tmp_path):
        path = _write_gated_pipeline(
            tmp_path,
            {"real": _exercise(binding_profile="default", config={"remote_provider": "none"})},
        )
        (tmp_path / "pipeline.config.json").write_text(json.dumps({"remote_provider": "github"}))
        exercise = validate_pipeline_startup(tmp_path, path).exercises.exercises["real"]
        assert exercise.binding_profile == "default"
        assert exercise.config == {"remote_provider": "none"}

    def test_unknown_binding_profile_refused(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {"x": _exercise(binding_profile="ghost")})
        with pytest.raises(
            PipelineStartupError, match=r"exercise 'x'.*binding_profile 'ghost'.*default"
        ):
            validate_pipeline_startup(tmp_path, path)

    def test_undeclared_config_key_refused(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {"x": _exercise(config={"nope": "1"})})
        (tmp_path / "pipeline.config.json").write_text(json.dumps({"remote_provider": "github"}))
        with pytest.raises(
            PipelineStartupError, match=r"exercise 'x'.*config key 'nope'.*remote_provider"
        ):
            validate_pipeline_startup(tmp_path, path)

    def test_invalid_json_refused(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {})
        (tmp_path / "pipeline.exercises.json").write_text("{nope")
        with pytest.raises(PipelineStartupError, match="not valid JSON"):
            validate_pipeline_startup(tmp_path, path)

    def test_duplicate_key_refused(self, tmp_path):
        path = _write_gated_pipeline(tmp_path, {})
        (tmp_path / "pipeline.exercises.json").write_text(
            '{"schema_version": 1, "exercises": {}, "exercises": {}}'
        )
        with pytest.raises(PipelineStartupError, match="duplicate key"):
            validate_pipeline_startup(tmp_path, path)


class TestParsing:
    def _parse(self, tmp_path, exercises):
        return parse_exercises({"schema_version": 1, "exercises": exercises}, tmp_path / "e.json")

    @pytest.mark.parametrize(
        "snapshot",
        [{}, {"recipe": _RECIPE, "path": "x"}],
    )
    def test_recipe_and_path_must_be_exclusive(self, tmp_path, snapshot):
        with pytest.raises(ExerciseError, match="exactly one"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot=snapshot)})

    def test_bad_name_refused(self, tmp_path):
        with pytest.raises(ExerciseError, match="must match"):
            self._parse(tmp_path, {"Bad_Name": _exercise()})

    @pytest.mark.parametrize("relpath", ["/abs.txt", "../up.txt"])
    def test_unsafe_recipe_path_refused(self, tmp_path, relpath):
        recipe = {"commits": [{"message": "m", "files": {relpath: "c"}}]}
        with pytest.raises(ExerciseError, match="relative path"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    @pytest.mark.parametrize(
        ("field", "value", "message"),
        [
            ("binding_profile", "", "non-empty string"),
            ("binding_profile", 3, "non-empty string"),
            ("config", ["x"], "mapping"),
            ("config", {"k": {"nested": 1}}, "scalar"),
        ],
    )
    def test_malformed_profile_or_config_refused(self, tmp_path, field, value, message):
        with pytest.raises(ExerciseError, match=message):
            self._parse(tmp_path, {"x": _exercise(**{field: value})})

    def test_config_values_are_carried_as_text(self, tmp_path):
        parsed = self._parse(
            tmp_path, {"x": _exercise(config={"flag": True, "count": 2, "name": "n"})}
        )
        assert parsed["x"].config == {"flag": "true", "count": "2", "name": "n"}

    def test_a_worktree_must_check_out_a_recipe_branch(self, tmp_path):
        recipe = {**_RECIPE, "worktrees": {".worktrees/ghost": "ghost"}}
        with pytest.raises(ExerciseError, match="worktree '.worktrees/ghost'.*'ghost'"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_a_branch_declared_not_local_needs_the_recipe_to_push(self, tmp_path):
        recipe = {
            **_RECIPE,
            "push": False,
            "branches": {"theirs": {"from": "master", "local": False}},
        }
        with pytest.raises(ExerciseError, match="'theirs'.*not local.*push"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_a_worktree_cannot_check_out_a_branch_declared_not_local(self, tmp_path):
        recipe = {
            **_RECIPE,
            "branches": {"theirs": {"from": "master", "local": False}},
            "worktrees": {".worktrees/theirs": "theirs"},
        }
        with pytest.raises(ExerciseError, match="'theirs'.*not local"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_origin_commits_need_the_recipe_to_push(self, tmp_path):
        recipe = {
            **_RECIPE,
            "push": False,
            "branches": {
                "develop": {"from": "master", "origin_commits": [{"message": "o", "files": {}}]}
            },
        }
        with pytest.raises(ExerciseError, match="'develop'.*origin_commits.*push"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_origin_commits_cannot_sit_on_a_branch_declared_not_local(self, tmp_path):
        recipe = {
            **_RECIPE,
            "branches": {
                "theirs": {
                    "from": "master",
                    "local": False,
                    "origin_commits": [{"message": "o", "files": {}}],
                }
            },
        }
        with pytest.raises(ExerciseError, match="'theirs'.*origin_commits.*not local"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_origin_commits_must_be_well_formed_commits(self, tmp_path):
        recipe = {
            **_RECIPE,
            "branches": {"develop": {"from": "master", "origin_commits": [{"files": {}}]}},
        }
        with pytest.raises(ExerciseError, match="string 'message'"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_uncommitted_files_must_sit_in_a_declared_worktree(self, tmp_path):
        recipe = {**_RECIPE, "uncommitted": {".worktrees/ghost": {"n.txt": "x"}}}
        with pytest.raises(ExerciseError, match="uncommitted.*'.worktrees/ghost'.*worktree"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    @pytest.mark.parametrize("relpath", ["../escape.txt", "/abs.txt"])
    def test_uncommitted_file_paths_stay_inside_the_worktree(self, tmp_path, relpath):
        recipe = {
            **_RECIPE,
            "worktrees": {".worktrees/feature": "feature"},
            "uncommitted": {".worktrees/feature": {relpath: "x"}},
        }
        with pytest.raises(ExerciseError, match="relative path without"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_uncommitted_content_must_be_text(self, tmp_path):
        recipe = {
            **_RECIPE,
            "worktrees": {".worktrees/feature": "feature"},
            "uncommitted": {".worktrees/feature": {"n.txt": 3}},
        }
        with pytest.raises(ExerciseError, match="string content"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_checkout_must_name_a_local_recipe_branch(self, tmp_path):
        recipe = {**_RECIPE, "checkout": "ghost"}
        with pytest.raises(ExerciseError, match="checkout"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    def test_checkout_may_not_name_a_branch_a_worktree_holds(self, tmp_path):
        recipe = {
            **_RECIPE,
            "branches": {"feature": {"from": "master"}},
            "worktrees": {".worktrees/feature": "feature"},
            "checkout": "feature",
        }
        with pytest.raises(ExerciseError, match="checkout"):
            self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"recipe": recipe})})

    @pytest.mark.parametrize(
        "merge",
        [
            {"head": "feature"},
            {"head": "", "into": "master"},
            "feature",
            {"head": "a", "into": "b", "x": "y"},
        ],
    )
    def test_a_gh_merge_effect_must_name_both_branches(self, tmp_path, merge):
        exercise = _exercise(gh_responses=[{"match": "^pr merge", "merge": merge}])
        with pytest.raises(ExerciseError, match="merge"):
            self._parse(tmp_path, {"x": exercise})

    def test_a_gh_after_must_be_a_regex(self, tmp_path):
        exercise = _exercise(gh_responses=[{"match": "^pr view", "after": "("}])
        with pytest.raises(ExerciseError, match="after"):
            self._parse(tmp_path, {"x": exercise})

    def test_exec_cwd_must_be_a_declared_worktree(self, tmp_path):
        with pytest.raises(ExerciseError, match="exec_cwd 'elsewhere'"):
            self._parse(tmp_path, {"x": _exercise(exec_cwd="elsewhere")})

    def test_path_form_resolves_relative_to_file(self, tmp_path):
        parsed = self._parse(tmp_path, {"x": _exercise(workspace_snapshot={"path": "snap"})})
        assert parsed["x"].snapshot_path == (tmp_path / "snap").resolve()


class TestPrepareHook:
    """The ``prepare`` field (REQ-EXTENSION-130): validated at load, an error always names the exercise."""

    def _parse(self, tmp_path, prepare, recipe=None):
        snapshot = {"recipe": recipe if recipe is not None else _RECIPE}
        return parse_exercises(
            {
                "schema_version": 1,
                "exercises": {"x": _exercise(workspace_snapshot=snapshot, prepare=prepare)},
            },
            tmp_path / "e.json",
        )["x"]

    def test_a_well_formed_hook_is_loaded(self, tmp_path):
        exercise = self._parse(
            tmp_path,
            {
                "mock_overrides": {
                    "pipe.agent": {
                        "outputs": {"ESCALATE": True},
                        "files": {"${DIR}/a.txt": "text\n"},
                        "git": [["-C", "${DIR}", "add", "a.txt"]],
                    }
                },
            },
        )
        override = exercise.prepare.mock_overrides[0]
        assert override.workflow == "pipe.agent"
        assert override.outputs == {"ESCALATE": True}
        assert override.files == {"${DIR}/a.txt": "text\n"}
        assert override.git == [["-C", "${DIR}", "add", "a.txt"]]

    def test_a_git_identity_is_loaded(self, tmp_path):
        exercise = self._parse(
            tmp_path, {"git_identity": {"name": "Ex", "email": "ex@example.invalid"}}
        )
        assert exercise.prepare.git_identity == GitIdentity(name="Ex", email="ex@example.invalid")

    def test_an_exercise_without_the_hook_has_none(self, tmp_path):
        parsed = parse_exercises(
            {"schema_version": 1, "exercises": {"x": _exercise()}}, tmp_path / "e.json"
        )
        assert parsed["x"].prepare is None

    @pytest.mark.parametrize(
        ("prepare", "message"),
        [
            ("base", "'prepare' must be a mapping"),
            ({}, "prepare declares nothing"),
            ({"hook": []}, r"prepare has unknown key\(s\): \['hook'\]"),
            (
                {"git_identity": "me"},
                "'git_identity' needs exactly a non-empty string 'name' and 'email'",
            ),
            ({"git_identity": {"name": "A"}}, "'git_identity' needs exactly"),
            ({"git_identity": {"name": "A", "email": ""}}, "'git_identity' needs exactly"),
            ({"mock_overrides": []}, "'mock_overrides' must map"),
            (
                {"mock_overrides": {"bad name": {"outputs": {"A": 1}}}},
                "mock override name 'bad name' must match",
            ),
            ({"mock_overrides": {"p.a": "x"}}, "mock override 'p.a' must be a mapping"),
            ({"mock_overrides": {"p.a": {}}}, "mock override 'p.a' declares nothing"),
            (
                {"mock_overrides": {"p.a": {"effects": []}}},
                r"mock override 'p.a' has unknown key\(s\)",
            ),
            ({"mock_overrides": {"p.a": {"outputs": ["A"]}}}, "'outputs' must map an output name"),
            (
                {"mock_overrides": {"p.a": {"files": {"a.txt": 3}}}},
                "'files' must map a path to its full text",
            ),
            ({"mock_overrides": {"p.a": {"files": {"../a.txt": "x"}}}}, "must not contain '..'"),
            (
                {"mock_overrides": {"p.a": {"git": [[]]}}},
                "'git' must be a list of non-empty git argument lists",
            ),
            (
                {"mock_overrides": {"p.a": {"git": ["add"]}}},
                "'git' must be a list of non-empty git argument lists",
            ),
        ],
    )
    def test_an_unknown_or_malformed_hook_is_rejected_naming_the_exercise(
        self, tmp_path, prepare, message
    ):
        recipe = {**_RECIPE, "branches": {"feature": _RECIPE["branches"]["feature"]}}
        with pytest.raises(ExerciseError, match=f"exercise 'x' .*{message}|exercise 'x' {message}"):
            self._parse(tmp_path, prepare, recipe)


class TestSnapshot:
    def _exercise(self):
        recipe = SnapshotRecipe(commits=_RECIPE["commits"], branches=_RECIPE["branches"], push=True)
        return Exercise(name="x", trigger_inputs={}, checks=_CHECKS, recipe=recipe)

    def _head(self, repo, ref):
        return subprocess.run(
            ["git", "rev-parse", ref], cwd=repo, capture_output=True, text=True, check=True
        ).stdout.strip()

    def test_materializes_repo_with_bare_origin_and_stable_shas(self, tmp_path):
        first = materialize_snapshot(self._exercise(), tmp_path / "one")
        second = materialize_snapshot(self._exercise(), tmp_path / "two")
        assert (first / "a.txt").read_text() == "one"
        assert self._head(first, "feature") == self._head(second, "feature")
        assert self._head(first, "master") == self._head(second, "master")
        origin_heads = subprocess.run(
            ["git", "branch", "--list"],
            cwd=tmp_path / "one" / "origin.git",
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        assert "feature" in origin_heads

    def test_recipe_worktrees_are_linked_checkouts_of_their_branches(self, tmp_path):
        recipe = SnapshotRecipe(
            commits=_RECIPE["commits"],
            branches=_RECIPE["branches"],
            push=True,
            worktrees={".worktrees/feature": "feature"},
        )
        exercise = Exercise(name="x", trigger_inputs={}, checks=_CHECKS, recipe=recipe)
        repo = materialize_snapshot(exercise, tmp_path / "one")
        linked = repo / ".worktrees" / "feature"
        current = subprocess.run(
            ["git", "branch", "--show-current"],
            cwd=linked,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        assert current == "feature"
        assert (linked / "b.txt").read_text() == "x"
        listed = subprocess.run(
            ["git", "worktree", "list", "--porcelain"],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        assert f"worktree {linked}" in listed

    def test_a_branch_cut_from_another_recipe_branch_is_created_after_it(self, tmp_path):
        recipe = SnapshotRecipe(
            commits=_RECIPE["commits"],
            branches={
                "a-feature": {
                    "from": "z-base",
                    "commits": [{"message": "f", "files": {"f.txt": "f"}}],
                },
                "z-base": {
                    "from": "master",
                    "commits": [{"message": "b", "files": {"b.txt": "b"}}],
                },
            },
            push=True,
        )
        repo = materialize_snapshot(
            Exercise(name="x", trigger_inputs={}, checks=_CHECKS, recipe=recipe), tmp_path / "one"
        )
        ancestor = subprocess.run(
            ["git", "merge-base", "--is-ancestor", "z-base", "a-feature"], cwd=repo
        )
        assert ancestor.returncode == 0

    def test_a_branch_declared_not_local_exists_only_on_the_origin(self, tmp_path):
        recipe = SnapshotRecipe(
            commits=_RECIPE["commits"],
            branches={
                "feature": _RECIPE["branches"]["feature"],
                "theirs": {
                    "from": "master",
                    "local": False,
                    "commits": [{"message": "t", "files": {"t.txt": "t"}}],
                },
            },
            push=True,
        )
        repo = materialize_snapshot(
            Exercise(name="x", trigger_inputs={}, checks=_CHECKS, recipe=recipe), tmp_path / "one"
        )
        local = subprocess.run(
            ["git", "branch", "--list", "theirs"],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        remote = subprocess.run(
            ["git", "ls-remote", "--heads", "origin", "theirs"],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        assert local.strip() == ""
        assert "refs/heads/theirs" in remote
        assert self._head(repo, "feature")

    def test_a_branch_declared_not_local_may_carry_its_own_author(self, tmp_path):
        recipe = SnapshotRecipe(
            commits=_RECIPE["commits"],
            branches={
                "theirs": {
                    "from": "master",
                    "local": False,
                    "author_email": "someone.else@example.invalid",
                    "commits": [{"message": "t", "files": {"t.txt": "t"}}],
                },
            },
            push=True,
        )
        repo = materialize_snapshot(
            Exercise(name="x", trigger_inputs={}, checks=_CHECKS, recipe=recipe), tmp_path / "one"
        )
        author = subprocess.run(
            ["git", "log", "-1", "--format=%ae", "origin/theirs"],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        assert author == "someone.else@example.invalid"

    def _git_out(self, cwd, *args):
        return subprocess.run(
            ["git", *args], cwd=cwd, capture_output=True, text=True, check=True
        ).stdout.strip()

    def _stale_recipe(self, **overrides):
        recipe = SnapshotRecipe(
            commits=_RECIPE["commits"],
            branches={
                "develop": {
                    "from": "master",
                    "origin_commits": [{"message": "origin only", "files": {"o.txt": "o"}}],
                },
                "feature": {
                    "from": "develop",
                    "commits": [{"message": "f", "files": {"f.txt": "f"}}],
                },
            },
            push=True,
            worktrees={".worktrees/develop": "develop"},
        )
        for key, value in overrides.items():
            setattr(recipe, key, value)
        return Exercise(name="x", trigger_inputs={}, checks=_CHECKS, recipe=recipe)

    def test_origin_commits_leave_the_branch_behind_its_origin_with_a_clean_checkout(
        self, tmp_path
    ):
        repo = materialize_snapshot(self._stale_recipe(), tmp_path / "one")
        linked = repo / ".worktrees" / "develop"
        origin_tip = self._git_out(repo, "ls-remote", "origin", "refs/heads/develop").split()[0]
        local_tip = self._head(repo, "develop")
        assert origin_tip != local_tip
        assert self._git_out(repo, "rev-list", "--count", f"{local_tip}..{origin_tip}") == "1"
        assert self._git_out(linked, "rev-list", "--count", "HEAD..origin/develop") == "1"
        assert self._git_out(linked, "status", "--porcelain") == ""
        assert not (linked / "o.txt").exists()

    def test_a_branch_cut_from_a_stale_branch_keeps_the_origin_commit(self, tmp_path):
        repo = materialize_snapshot(self._stale_recipe(), tmp_path / "one")
        assert (repo / "o.txt").exists() is False
        assert self._git_out(repo, "log", "-1", "--format=%s", "feature~1") == "origin only"
        assert self._git_out(repo, "rev-parse", "feature~2") == self._head(repo, "develop")

    def test_uncommitted_files_make_the_worktree_dirty_without_a_commit(self, tmp_path):
        exercise = self._stale_recipe(
            uncommitted={".worktrees/develop": {"notes/draft.txt": "draft\n"}}
        )
        repo = materialize_snapshot(exercise, tmp_path / "one")
        linked = repo / ".worktrees" / "develop"
        assert (linked / "notes" / "draft.txt").read_text() == "draft\n"
        assert self._git_out(linked, "status", "--porcelain") == "?? notes/"
        assert "draft" not in self._git_out(repo, "log", "--all", "--format=%s", "-S", "draft")

    def test_checkout_leaves_the_working_repo_on_that_branch_and_the_origin_on_the_default(
        self, tmp_path
    ):
        exercise = self._stale_recipe(checkout="feature", worktrees={})
        repo = materialize_snapshot(exercise, tmp_path / "one")
        assert self._git_out(repo, "branch", "--show-current") == "feature"
        origin_head = self._git_out(repo, "ls-remote", "--symref", "origin", "HEAD").splitlines()[0]
        assert origin_head.startswith("ref: refs/heads/master")

    def test_an_uncommitted_file_may_modify_a_tracked_file(self, tmp_path):
        exercise = self._stale_recipe(uncommitted={".worktrees/develop": {"a.txt": "changed"}})
        repo = materialize_snapshot(exercise, tmp_path / "one")
        assert self._git_out(repo / ".worktrees" / "develop", "status", "--porcelain") == "M a.txt"

    def test_path_form_still_validated_by_bare_origin_check(self, tmp_path):
        repo = tmp_path / "plain"
        repo.mkdir()
        subprocess.run(["git", "init"], cwd=repo, capture_output=True, check=True)
        with pytest.raises(ExerciseError, match="no 'origin' remote"):
            validate_snapshot_repo(repo)
        materialized = materialize_snapshot(self._exercise(), tmp_path / "ok")
        validate_snapshot_repo(materialized)


class TestChecks:
    def test_evaluates_each_check_type(self, tmp_path):
        (tmp_path / "f.txt").write_text("hello")
        exercise = Exercise(
            name="x",
            trigger_inputs={},
            checks=[
                {"type": "run_status", "equals": "completed"},
                {"type": "node_output_contains", "node": "n", "text": "ab"},
                {"type": "node_output_matches", "node": "n", "regex": "a.c"},
                {"type": "file_exists", "path": "f.txt"},
                {"type": "file_contains", "path": "f.txt", "text": "nope"},
                {"type": "command", "run": "true", "expect_exit": 0},
            ],
        )
        results = evaluate_checks(
            exercise,
            {"status": "completed", "node_outputs": {"n": "abc"}, "workspace": tmp_path},
        )
        assert [r.passed for r in results] == [True, True, True, True, False, True]


class TestAgentNodesRanCheck:
    """The agent_nodes_ran check compares the agent nodes that ran with the declared set."""

    @staticmethod
    def _exercise(nodes):
        return Exercise(
            name="x",
            trigger_inputs={},
            checks=[{"type": "agent_nodes_ran", "nodes": nodes}],
        )

    def test_equal_sets_pass(self):
        [result] = evaluate_checks(
            self._exercise(["refine", "design"]), {"agent_nodes_ran": ["design", "refine"]}
        )
        assert result.passed

    def test_an_extra_agent_node_fails_and_is_named(self):
        [result] = evaluate_checks(
            self._exercise(["refine"]), {"agent_nodes_ran": ["refine", "body_after_refine"]}
        )
        assert not result.passed
        assert "body_after_refine" in result.detail

    def test_a_missing_agent_node_fails_and_is_named(self):
        [result] = evaluate_checks(
            self._exercise(["refine", "design"]), {"agent_nodes_ran": ["refine"]}
        )
        assert not result.passed
        assert "design" in result.detail

    def test_an_empty_declared_set_means_no_agent_ran(self):
        [result] = evaluate_checks(self._exercise([]), {"agent_nodes_ran": []})
        assert result.passed

    @staticmethod
    def _exercise_with_optional(nodes, optional):
        return Exercise(
            name="x",
            trigger_inputs={},
            checks=[{"type": "agent_nodes_ran", "nodes": nodes, "optional": optional}],
        )

    @pytest.mark.parametrize(
        "ran", [["refine"], ["refine", "revise"], ["refine", "revise", "triage"]]
    )
    def test_an_optional_agent_node_may_or_may_not_run(self, ran):
        [result] = evaluate_checks(
            self._exercise_with_optional(["refine"], ["revise", "triage"]), {"agent_nodes_ran": ran}
        )
        assert result.passed

    def test_an_optional_node_never_excuses_a_missing_required_one(self):
        [result] = evaluate_checks(
            self._exercise_with_optional(["refine"], ["revise"]), {"agent_nodes_ran": ["revise"]}
        )
        assert not result.passed
        assert "refine" in result.detail

    def test_a_node_outside_both_lists_fails_and_is_named(self):
        [result] = evaluate_checks(
            self._exercise_with_optional(["refine"], ["revise"]),
            {"agent_nodes_ran": ["refine", "triage"]},
        )
        assert not result.passed
        assert "triage" in result.detail

    @pytest.mark.parametrize("optional", ["revise", [1], None])
    def test_optional_must_be_a_list_of_ids(self, optional):
        from artalized_pipeline.exercises import validate_check

        with pytest.raises(ExerciseError):
            validate_check({"type": "agent_nodes_ran", "nodes": ["refine"], "optional": optional})

    def test_a_run_result_without_the_ledger_set_is_an_error(self):
        with pytest.raises(ExerciseError):
            evaluate_checks(self._exercise([]), {})

    @pytest.mark.parametrize("nodes", ["refine", [1], None])
    def test_nodes_must_be_a_list_of_ids(self, nodes):
        from artalized_pipeline.exercises import validate_check

        with pytest.raises(ExerciseError):
            validate_check({"type": "agent_nodes_ran", "nodes": nodes})
