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

"""Named pipeline exercises (REQ-PLATFORM-060).

A pipeline ``<dir>/<stem>.yaml`` may carry a sibling ``<stem>.exercises.json``
declaring named, runnable scenarios: trigger inputs, a workspace snapshot
(a deterministic recipe or an existing repository path), an optional branch
(``"<decision_node>=<value>"``, the ``stub_paths`` path id form) and the
outcome checks that decide pass/fail. The sibling is JSON, not YAML, so pack
discovery globs for ``*.yaml`` never mistake it for a pipeline.

This module owns the format, the snapshot materializer and the check
evaluator, so the exercise runner and the pipeline improver share one
definition.
"""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

SCHEMA_VERSION = 1
EXERCISES_SUFFIX = ".exercises.json"

_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9-]*$")
_ALLOWED_EXERCISE_KEYS = {
    "trigger_inputs",
    "workspace_snapshot",
    "checks",
    "intent",
    "answers",
    "branch",
    "mode",
    "description",
    "gh_responses",
    "binding_profile",
    "config",
    "exec_cwd",
    "non_interactive",
    "prepare",
}
_REQUIRED_EXERCISE_KEYS = {"trigger_inputs", "workspace_snapshot", "checks"}

REQUIRED_KEYS_BY_CHECK_TYPE: dict[str, set[str]] = {
    "run_status": {"equals"},
    "node_output_contains": {"node", "text"},
    "node_output_matches": {"node", "regex"},
    "file_exists": {"path"},
    "file_contains": {"path", "text"},
    "command": {"run", "expect_exit"},
    "agent_nodes_ran": {"nodes"},
}

_GIT_IDENTITY = {
    "GIT_AUTHOR_NAME": "Exercise Author",
    "GIT_AUTHOR_EMAIL": "exercise@example.invalid",
    "GIT_COMMITTER_NAME": "Exercise Author",
    "GIT_COMMITTER_EMAIL": "exercise@example.invalid",
}
_BASE_EPOCH = 1_700_000_000

_ALLOWED_PREPARE_KEYS = {"refs", "mock_overrides", "git_identity"}
_ALLOWED_MOCK_OVERRIDE_KEYS = {"outputs", "files", "git"}
_MOCK_WORKFLOW_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+(:[A-Za-z0-9_.-]+)?$")


class ExerciseError(Exception):
    """A malformed or unusable exercise, with a human-readable message."""


class UnscriptedPromptError(ExerciseError):
    """A strict exercise run was asked a prompt its scripted answers do not settle.

    ``prompt`` is the prompt text as asked. ``reason`` is ``unmatched`` when no scripted answer matches it
    and ``re-asked`` when the engine asked it again because the previous answer was refused.
    """

    def __init__(self, prompt: str, reason: str) -> None:
        self.prompt = prompt
        self.reason = reason
        one_line = " ".join(prompt.split())
        explanation = (
            "no scripted answer matches the prompt"
            if reason == "unmatched"
            else "the prompt was asked again because the scripted answer was refused"
        )
        super().__init__(f"{explanation}: {one_line}")


@dataclass
class SnapshotRecipe:
    """Deterministic recipe for a git working repo plus its local bare origin."""

    default_branch: str = "master"
    commits: list[dict[str, Any]] = field(default_factory=list)
    branches: dict[str, dict[str, Any]] = field(default_factory=dict)
    push: bool = True
    worktrees: dict[str, str] = field(default_factory=dict)
    uncommitted: dict[str, dict[str, str]] = field(default_factory=dict)
    checkout: str | None = None


@dataclass(frozen=True)
class PreparedRef:
    """A git ref the exercise's scratch repository carries, and publishes to origin, before the run.

    It points at the merge base of the two branches in ``merge_base``, or at a blob holding
    ``content``; exactly one of the two is set.
    """

    ref: str
    merge_base: tuple[str, str] | None = None
    content: str | None = None


@dataclass(frozen=True)
class GitIdentity:
    """The identity the scratch repository commits as, so the commits of a recipe and of the run agree.

    A check that every branch commit was authored by ``git config user.email`` (the implement
    completion gate's commit evidence) would otherwise compare a recipe commit's identity with the
    operator's own configuration, which no committed exercise can know.
    """

    name: str
    email: str


@dataclass(frozen=True)
class MockOverride:
    """What a scripted mock agent does in this exercise, in place of what its committed mock does.

    ``workflow`` names the mock workflow (``<pipeline>.<node>``). ``outputs`` replaces the value of
    each typed output the committed mock scripts; ``files`` (relative path or ``${NAME}`` path to
    full text) and ``git`` (argument lists of ``git`` commands) are the effects the agent leaves
    before it answers.
    """

    workflow: str
    outputs: dict[str, Any] = field(default_factory=dict)
    files: dict[str, str] = field(default_factory=dict)
    git: list[list[str]] = field(default_factory=list)


@dataclass(frozen=True)
class ExercisePreparation:
    """The preparation hook of an exercise: state the recipe cannot describe, applied in the scratch repository."""

    refs: tuple[PreparedRef, ...] = ()
    mock_overrides: tuple[MockOverride, ...] = ()
    git_identity: GitIdentity | None = None


@dataclass
class Exercise:
    """One named, runnable pipeline scenario."""

    name: str
    trigger_inputs: dict[str, Any]
    checks: list[dict[str, Any]]
    recipe: SnapshotRecipe | None = None
    snapshot_path: Path | None = None
    branch: str | None = None
    mode: str | None = None
    description: str | None = None
    intent: str | None = None
    answers: list[dict[str, str]] = field(default_factory=list)
    gh_responses: list[dict[str, Any]] = field(default_factory=list)
    binding_profile: str | None = None
    config: dict[str, str] = field(default_factory=dict)
    exec_cwd: str | None = None
    non_interactive: bool = False
    prepare: ExercisePreparation | None = None
    #: A strict run fails at the first prompt no scripted answer matches, or that is asked again after a
    #: refused answer, instead of answering "yes" until it times out. A chained run sets it; it is not
    #: declarable in an exercises file.
    strict_answers: bool = False


@dataclass
class ExerciseSet:
    """All exercises declared by one pipeline's sibling file."""

    exercises: dict[str, Exercise] = field(default_factory=dict)
    path: Path | None = None


@dataclass
class CheckResult:
    """The outcome of evaluating one check against a run result."""

    check: dict[str, Any]
    passed: bool
    detail: str


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    seen: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate key '{key}'")
        seen[key] = value
    return seen


def load_exercises(pipeline_path: Path, pipeline_id: str) -> ExerciseSet:
    """Load the sibling ``<stem>.exercises.json``; absent file yields an empty set."""
    from .engine import PipelineStartupError

    exercises_path = pipeline_path.parent / f"{pipeline_path.stem}{EXERCISES_SUFFIX}"
    if not exercises_path.exists():
        return ExerciseSet()
    prefix = f"Pipeline '{pipeline_id}' cannot start — exercises file '{exercises_path}'"
    try:
        with exercises_path.open(encoding="utf-8") as handle:
            raw = json.load(handle, object_pairs_hook=_reject_duplicate_keys)
    except OSError as exc:
        raise PipelineStartupError(f"{prefix} is unreadable: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise PipelineStartupError(f"{prefix} is not valid JSON: {exc}") from exc
    except ValueError as exc:
        raise PipelineStartupError(f"{prefix}: {exc}") from exc

    try:
        exercises = parse_exercises(raw, exercises_path)
    except ExerciseError as exc:
        raise PipelineStartupError(f"{prefix}: {exc}") from exc
    return ExerciseSet(exercises=exercises, path=exercises_path)


def parse_exercises(raw: Any, exercises_path: Path) -> dict[str, Exercise]:
    """Validate the document shape and build the exercises."""
    if not isinstance(raw, dict):
        raise ExerciseError(f"must be a mapping, got {type(raw).__name__}")
    if raw.get("schema_version") != SCHEMA_VERSION:
        raise ExerciseError(
            f"'schema_version' must be {SCHEMA_VERSION}, got {raw.get('schema_version')!r}"
        )
    unknown = set(raw) - {"schema_version", "exercises"}
    if unknown:
        raise ExerciseError(f"unknown top-level key(s): {sorted(unknown)}")
    declared = raw.get("exercises")
    if not isinstance(declared, dict):
        raise ExerciseError("'exercises' must be a mapping of name to exercise")
    return {name: _parse_exercise(name, body, exercises_path) for name, body in declared.items()}


def _parse_exercise(name: str, body: Any, exercises_path: Path) -> Exercise:
    if not isinstance(name, str) or not _NAME_PATTERN.match(name):
        raise ExerciseError(f"exercise name {name!r} must match {_NAME_PATTERN.pattern}")
    if not isinstance(body, dict):
        raise ExerciseError(f"exercise '{name}' must be a mapping")
    unknown = set(body) - _ALLOWED_EXERCISE_KEYS
    if unknown:
        raise ExerciseError(f"exercise '{name}' has unknown key(s): {sorted(unknown)}")
    missing = _REQUIRED_EXERCISE_KEYS - set(body)
    if missing:
        raise ExerciseError(f"exercise '{name}' is missing key(s): {sorted(missing)}")

    trigger_inputs = body["trigger_inputs"]
    if not isinstance(trigger_inputs, dict):
        raise ExerciseError(f"exercise '{name}' 'trigger_inputs' must be a mapping")
    checks = body["checks"]
    if not isinstance(checks, list) or not checks:
        raise ExerciseError(f"exercise '{name}' 'checks' must be a non-empty list")
    for check in checks:
        validate_check(check)

    for text_key in ("intent", "mode", "description"):
        if body.get(text_key) is not None and not isinstance(body[text_key], str):
            raise ExerciseError(f"exercise '{name}' '{text_key}' must be a string")
    branch = body.get("branch")
    if branch is not None and (not isinstance(branch, str) or "=" not in branch):
        raise ExerciseError(f"exercise '{name}' 'branch' must be '<decision_node>=<value>'")

    answers: list[dict[str, str]] = []
    answers_raw = body.get("answers", [])
    if not isinstance(answers_raw, list):
        raise ExerciseError(f"exercise '{name}' 'answers' must be a list")
    for entry in answers_raw:
        if not isinstance(entry, dict) or "match" not in entry or "response" not in entry:
            raise ExerciseError(f"exercise '{name}' answers entries need 'match' and 'response'")
        answers.append({"match": str(entry["match"]), "response": str(entry["response"])})

    gh_responses = _parse_gh_responses(name, body.get("gh_responses", []))
    binding_profile = body.get("binding_profile")
    if binding_profile is not None and (
        not isinstance(binding_profile, str) or not binding_profile.strip()
    ):
        raise ExerciseError(f"exercise '{name}' 'binding_profile' must be a non-empty string")
    config = _parse_config(name, body.get("config", {}))
    recipe, snapshot_path = _parse_snapshot(name, body["workspace_snapshot"], exercises_path)
    exec_cwd = body.get("exec_cwd")
    if exec_cwd is not None and (recipe is None or exec_cwd not in recipe.worktrees):
        declared = sorted(recipe.worktrees) if recipe is not None else []
        raise ExerciseError(
            f"exercise '{name}' exec_cwd '{exec_cwd}' is not a worktree its recipe declares ({declared})"
        )
    non_interactive = body.get("non_interactive", False)
    if not isinstance(non_interactive, bool):
        raise ExerciseError(f"exercise '{name}' 'non_interactive' must be a boolean")
    prepare = _parse_prepare(name, body["prepare"], recipe) if "prepare" in body else None
    return Exercise(
        name=name,
        trigger_inputs=trigger_inputs,
        checks=checks,
        recipe=recipe,
        snapshot_path=snapshot_path,
        branch=branch,
        mode=body.get("mode"),
        description=body.get("description"),
        intent=body.get("intent"),
        answers=answers,
        gh_responses=gh_responses,
        binding_profile=binding_profile.strip() if binding_profile else None,
        config=config,
        exec_cwd=exec_cwd,
        non_interactive=non_interactive,
        prepare=prepare,
    )


def _parse_prepare(name: str, raw: Any, recipe: SnapshotRecipe | None) -> ExercisePreparation:
    """Validate the optional ``prepare`` hook: refs to create, the commit identity and the mock agents to override."""
    if not isinstance(raw, dict):
        raise ExerciseError(f"exercise '{name}' 'prepare' must be a mapping")
    unknown = set(raw) - _ALLOWED_PREPARE_KEYS
    if unknown:
        raise ExerciseError(f"exercise '{name}' prepare has unknown key(s): {sorted(unknown)}")
    if not raw:
        raise ExerciseError(
            f"exercise '{name}' prepare declares nothing; give it {sorted(_ALLOWED_PREPARE_KEYS)} or drop it"
        )
    refs = _parse_refs(name, raw.get("refs", []), recipe)
    overrides = _parse_mock_overrides(name, raw.get("mock_overrides", {}))
    identity = _parse_git_identity(name, raw["git_identity"]) if "git_identity" in raw else None
    return ExercisePreparation(refs=refs, mock_overrides=overrides, git_identity=identity)


def _parse_git_identity(name: str, raw: Any) -> GitIdentity:
    if (
        not isinstance(raw, dict)
        or set(raw) != {"name", "email"}
        or not all(isinstance(value, str) and value.strip() for value in raw.values())
    ):
        raise ExerciseError(
            f"exercise '{name}' prepare 'git_identity' needs exactly a non-empty string 'name' and 'email', got {raw!r}"
        )
    return GitIdentity(name=raw["name"], email=raw["email"])


def _parse_refs(name: str, raw: Any, recipe: SnapshotRecipe | None) -> tuple[PreparedRef, ...]:
    if not isinstance(raw, list):
        raise ExerciseError(f"exercise '{name}' prepare 'refs' must be a list")
    declared_branches = {recipe.default_branch, *recipe.branches} if recipe is not None else None
    refs: list[PreparedRef] = []
    for entry in raw:
        keys = set(entry) if isinstance(entry, dict) else set()
        if keys not in ({"ref", "merge_base"}, {"ref", "content"}):
            raise ExerciseError(
                f"exercise '{name}' prepare refs entries need 'ref' and exactly one of "
                f"'merge_base' or 'content', got {entry!r}"
            )
        ref = entry["ref"]
        if not isinstance(ref, str) or not ref.startswith("refs/") or ref.startswith("refs/heads/"):
            raise ExerciseError(
                f"exercise '{name}' prepare refs 'ref' must be a full ref name outside "
                f"refs/heads/ (declare branches in the recipe), got {ref!r}"
            )
        merge_base = entry.get("merge_base")
        content = entry.get("content")
        if "content" in keys and not isinstance(content, str):
            raise ExerciseError(f"exercise '{name}' prepare refs '{ref}' content must be a string")
        if "merge_base" in keys:
            if (
                not isinstance(merge_base, list)
                or len(merge_base) != 2
                or not all(isinstance(branch, str) and branch.strip() for branch in merge_base)
            ):
                raise ExerciseError(
                    f"exercise '{name}' prepare refs '{ref}' merge_base needs two branch names"
                )
            for branch in merge_base:
                if declared_branches is not None and branch not in declared_branches:
                    raise ExerciseError(
                        f"exercise '{name}' prepare refs '{ref}' merge_base '{branch}' is not a "
                        f"branch its recipe declares ({sorted(declared_branches)})"
                    )
            merge_base = (merge_base[0], merge_base[1])
        refs.append(PreparedRef(ref=ref, merge_base=merge_base, content=content))
    return tuple(refs)


def _parse_mock_overrides(name: str, raw: Any) -> tuple[MockOverride, ...]:
    if not isinstance(raw, dict):
        raise ExerciseError(
            f"exercise '{name}' prepare 'mock_overrides' must map a mock workflow to its override"
        )
    overrides: list[MockOverride] = []
    for workflow, body in raw.items():
        if not isinstance(workflow, str) or not _MOCK_WORKFLOW_NAME_PATTERN.match(workflow):
            raise ExerciseError(
                f"exercise '{name}' prepare mock override name {workflow!r} must match "
                f"{_MOCK_WORKFLOW_NAME_PATTERN.pattern}"
            )
        overrides.append(_parse_mock_override(name, workflow, body))
    return tuple(overrides)


def _parse_mock_override(name: str, workflow: str, body: Any) -> MockOverride:
    context = f"exercise '{name}' prepare mock override '{workflow}'"
    if not isinstance(body, dict):
        raise ExerciseError(f"{context} must be a mapping")
    unknown = set(body) - _ALLOWED_MOCK_OVERRIDE_KEYS
    if unknown:
        raise ExerciseError(f"{context} has unknown key(s): {sorted(unknown)}")
    if not body:
        raise ExerciseError(
            f"{context} declares nothing; give it {sorted(_ALLOWED_MOCK_OVERRIDE_KEYS)}"
        )
    outputs = body.get("outputs", {})
    if not isinstance(outputs, dict) or not all(isinstance(key, str) and key for key in outputs):
        raise ExerciseError(f"{context} 'outputs' must map an output name to its value")
    files = body.get("files", {})
    if not isinstance(files, dict) or not all(
        isinstance(path, str) and path and isinstance(content, str)
        for path, content in files.items()
    ):
        raise ExerciseError(f"{context} 'files' must map a path to its full text")
    for relpath in files:
        if ".." in PurePosixPath(relpath).parts:
            raise ExerciseError(f"{context} file path {relpath!r} must not contain '..'")
    git_commands = body.get("git", [])
    if not isinstance(git_commands, list) or not all(
        _is_list_of_strings(arguments) and arguments for arguments in git_commands
    ):
        raise ExerciseError(
            f"{context} 'git' must be a list of non-empty git argument lists of strings"
        )
    return MockOverride(
        workflow=workflow,
        outputs=dict(outputs),
        files=dict(files),
        git=[list(arguments) for arguments in git_commands],
    )


def _parse_config(name: str, raw: Any) -> dict[str, str]:
    """Validate the optional trigger-time ``config`` overrides and render each scalar as text.

    The text is passed to the run as ``--config <setting>=<value>``, so the CLI's one
    assignment parser reads it; this only turns a YAML scalar into that text.
    """
    if not isinstance(raw, dict):
        raise ExerciseError(f"exercise '{name}' 'config' must be a mapping of setting to value")
    parsed: dict[str, str] = {}
    for key, value in raw.items():
        if isinstance(value, bool):
            parsed[str(key)] = "true" if value else "false"
        elif isinstance(value, (str, int, float)):
            parsed[str(key)] = str(value)
        else:
            raise ExerciseError(f"exercise '{name}' config '{key}' must be a scalar value")
    return parsed


def _parse_gh_responses(name: str, raw: Any) -> list[dict[str, Any]]:
    """Validate the optional ``gh_responses`` overrides for the exercise's ``gh`` stub."""
    if not isinstance(raw, list):
        raise ExerciseError(f"exercise '{name}' 'gh_responses' must be a list")
    parsed: list[dict[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, dict) or not isinstance(entry.get("match"), str):
            raise ExerciseError(f"exercise '{name}' gh_responses entries need a string 'match'")
        unknown = set(entry) - {"match", "stdout", "exit", "after", "merge"}
        if unknown:
            raise ExerciseError(
                f"exercise '{name}' gh_responses entry has unknown key(s): {sorted(unknown)}"
            )
        try:
            re.compile(entry["match"])
        except re.error as exc:
            raise ExerciseError(
                f"exercise '{name}' gh_responses 'match' is not a valid regex: {exc}"
            ) from exc
        if not isinstance(entry.get("stdout", ""), str) or not isinstance(
            entry.get("exit", 0), int
        ):
            raise ExerciseError(
                f"exercise '{name}' gh_responses 'stdout' must be a string and 'exit' an integer"
            )
        parsed_entry: dict[str, Any] = {
            "match": entry["match"],
            "stdout": entry.get("stdout", ""),
            "exit": entry.get("exit", 0),
        }
        if "after" in entry:
            parsed_entry["after"] = _parse_gh_after(name, entry["after"])
        if "merge" in entry:
            parsed_entry["merge"] = _parse_gh_merge(name, entry["merge"])
        parsed.append(parsed_entry)
    return parsed


def _parse_gh_after(name: str, raw: Any) -> str:
    """Validate a ``gh_responses`` ``after``: a regex over the argv of an earlier call that gates the entry."""
    if not isinstance(raw, str):
        raise ExerciseError(f"exercise '{name}' gh_responses 'after' must be a regex string")
    try:
        re.compile(raw)
    except re.error as exc:
        raise ExerciseError(
            f"exercise '{name}' gh_responses 'after' is not a valid regex: {exc}"
        ) from exc
    return raw


def _parse_gh_merge(name: str, raw: Any) -> dict[str, str]:
    """Validate a ``gh_responses`` ``merge``: the branches the stub merges on the local origin when the entry answers."""
    keys = ("head", "into")
    if (
        not isinstance(raw, dict)
        or not all(isinstance(raw.get(key), str) and raw[key] for key in keys)
        or not isinstance(raw.get("message", ""), str)
        or set(raw) - {"head", "into", "message"}
    ):
        raise ExerciseError(
            f"exercise '{name}' gh_responses 'merge' must name 'head' and 'into' branches "
            "(and may carry a 'message')"
        )
    return {key: str(value) for key, value in raw.items()}


def _parse_snapshot(
    name: str, snapshot: Any, exercises_path: Path
) -> tuple[SnapshotRecipe | None, Path | None]:
    if not isinstance(snapshot, dict):
        raise ExerciseError(f"exercise '{name}' 'workspace_snapshot' must be a mapping")
    has_recipe = "recipe" in snapshot
    has_path = "path" in snapshot
    if has_recipe == has_path or set(snapshot) - {"recipe", "path"}:
        raise ExerciseError(
            f"exercise '{name}' 'workspace_snapshot' must hold exactly one of 'recipe' or 'path'"
        )
    if has_path:
        candidate = Path(str(snapshot["path"]))
        resolved = candidate if candidate.is_absolute() else (exercises_path.parent / candidate)
        return None, resolved.resolve()
    return _parse_recipe(name, snapshot["recipe"]), None


def _parse_recipe(name: str, raw: Any) -> SnapshotRecipe:
    if not isinstance(raw, dict):
        raise ExerciseError(f"exercise '{name}' snapshot recipe must be a mapping")
    unknown = set(raw) - {
        "default_branch",
        "commits",
        "branches",
        "push",
        "worktrees",
        "uncommitted",
        "checkout",
    }
    if unknown:
        raise ExerciseError(
            f"exercise '{name}' snapshot recipe has unknown key(s): {sorted(unknown)}"
        )
    commits = raw.get("commits", [])
    _validate_commits(name, commits)
    branches = raw.get("branches", {})
    if not isinstance(branches, dict):
        raise ExerciseError(f"exercise '{name}' recipe 'branches' must be a mapping")
    for branch_name, spec in branches.items():
        if not isinstance(spec, dict) or "from" not in spec:
            raise ExerciseError(f"exercise '{name}' recipe branch '{branch_name}' needs 'from'")
        _validate_commits(name, spec.get("commits", []))
        _validate_commits(name, spec.get("origin_commits", []))
    worktrees = _parse_worktrees(name, raw.get("worktrees", {}), branches)
    _validate_remote_only_branches(name, branches, bool(raw.get("push", True)), worktrees)
    default_branch = str(raw.get("default_branch", "master"))
    checkout = _parse_checkout(name, raw.get("checkout"), default_branch, branches, worktrees)
    return SnapshotRecipe(
        default_branch=str(raw.get("default_branch", "master")),
        commits=commits,
        branches=branches,
        push=bool(raw.get("push", True)),
        worktrees=worktrees,
        uncommitted=_parse_uncommitted(name, raw.get("uncommitted", {}), worktrees),
        checkout=checkout,
    )


def _parse_checkout(
    name: str,
    raw: Any,
    default_branch: str,
    branches: dict[str, Any],
    worktrees: dict[str, str],
) -> str | None:
    """Validate the recipe's ``checkout``: a local recipe branch the working repo is left on.

    The origin's own default branch stays ``default_branch``, so a run that starts on a feature
    branch can delete that branch from the origin the way a hosting service allows it.
    """
    if raw is None:
        return None
    local_branches = {default_branch} | {
        branch for branch, spec in branches.items() if spec.get("local", True)
    }
    if not isinstance(raw, str) or raw not in local_branches or raw in worktrees.values():
        raise ExerciseError(
            f"exercise '{name}' recipe 'checkout' must name the default branch or a local recipe "
            f"branch that no worktree checks out ({sorted(local_branches - set(worktrees.values()))})"
        )
    return raw


def _parse_uncommitted(name: str, raw: Any, worktrees: dict[str, str]) -> dict[str, dict[str, str]]:
    """Validate the recipe's uncommitted files: text written into a declared worktree and never committed."""
    if not isinstance(raw, dict):
        raise ExerciseError(
            f"exercise '{name}' recipe 'uncommitted' must map a worktree path to files"
        )
    for worktree_path, files in raw.items():
        if worktree_path not in worktrees:
            raise ExerciseError(
                f"exercise '{name}' recipe uncommitted files name '{worktree_path}', "
                f"which is not a recipe worktree ({sorted(worktrees)})"
            )
        _validate_files(name, files)
    return {str(worktree_path): dict(files) for worktree_path, files in raw.items()}


def _validate_remote_only_branches(
    name: str, branches: dict[str, Any], push: bool, worktrees: dict[str, str]
) -> None:
    """Refuse a branch declared ``local: false`` that cannot exist on the origin alone.

    Such a branch is pushed and then dropped locally, so the recipe must push and no linked
    worktree may check it out. A branch with ``origin_commits`` is pushed with them and then reset
    locally, so it must be local and the recipe must push.
    """
    for branch_name, spec in branches.items():
        if spec.get("origin_commits"):
            if not push:
                raise ExerciseError(
                    f"exercise '{name}' recipe branch '{branch_name}' has origin_commits, so the recipe must push"
                )
            if not spec.get("local", True):
                raise ExerciseError(
                    f"exercise '{name}' recipe branch '{branch_name}' has origin_commits but is not local"
                )
        if spec.get("local", True):
            continue
        if not push:
            raise ExerciseError(
                f"exercise '{name}' recipe branch '{branch_name}' is not local, so the recipe must push"
            )
        if branch_name in worktrees.values():
            raise ExerciseError(
                f"exercise '{name}' recipe branch '{branch_name}' is not local, so no worktree can check it out"
            )


def _parse_worktrees(name: str, raw: Any, branches: dict[str, Any]) -> dict[str, str]:
    """Validate the recipe's linked worktrees: a safe relative path to the recipe branch it checks out."""
    if not isinstance(raw, dict):
        raise ExerciseError(f"exercise '{name}' recipe 'worktrees' must map a path to a branch")
    for relpath, branch in raw.items():
        posix = PurePosixPath(relpath)
        if posix.is_absolute() or ".." in posix.parts:
            raise ExerciseError(
                f"exercise '{name}' recipe worktree {relpath!r} must be a relative path without '..'"
            )
        if branch not in branches:
            raise ExerciseError(
                f"exercise '{name}' recipe worktree '{relpath}' checks out '{branch}', "
                f"which is not a recipe branch ({sorted(branches)})"
            )
    return {str(relpath): str(branch) for relpath, branch in raw.items()}


def _validate_commits(name: str, commits: Any) -> None:
    if not isinstance(commits, list):
        raise ExerciseError(f"exercise '{name}' recipe commits must be a list")
    for commit in commits:
        if not isinstance(commit, dict) or not isinstance(commit.get("message"), str):
            raise ExerciseError(f"exercise '{name}' each recipe commit needs a string 'message'")
        files = commit.get("files", {})
        if not isinstance(files, dict):
            raise ExerciseError(f"exercise '{name}' recipe commit 'files' must be a mapping")
        _validate_files(name, files)


def _validate_files(name: str, files: Any) -> None:
    if not isinstance(files, dict):
        raise ExerciseError(f"exercise '{name}' recipe 'files' must be a mapping")
    for relpath, content in files.items():
        posix = PurePosixPath(relpath)
        if posix.is_absolute() or ".." in posix.parts or not isinstance(content, str):
            raise ExerciseError(
                f"exercise '{name}' recipe file path {relpath!r} must be a relative path "
                "without '..' and carry string content"
            )


def validate_check(check: Any) -> None:
    """Raise ``ExerciseError`` unless ``check`` is a well-formed check mapping."""
    if not isinstance(check, dict) or "type" not in check:
        raise ExerciseError(f"each check must be a mapping with a 'type' key, got {check!r}")
    check_type = check["type"]
    if check_type not in REQUIRED_KEYS_BY_CHECK_TYPE:
        raise ExerciseError(f"check has unknown 'type': {check_type!r}")
    missing = REQUIRED_KEYS_BY_CHECK_TYPE[check_type] - set(check)
    if missing:
        raise ExerciseError(f"check of type {check_type!r} is missing key(s): {sorted(missing)}")
    if check_type == "agent_nodes_ran" and not _is_list_of_strings(check["nodes"]):
        raise ExerciseError("check of type 'agent_nodes_ran' needs 'nodes' as a list of node ids")
    if (
        check_type == "agent_nodes_ran"
        and "optional" in check
        and not _is_list_of_strings(check["optional"])
    ):
        raise ExerciseError(
            "check of type 'agent_nodes_ran' needs 'optional' as a list of node ids"
        )


def _is_list_of_strings(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _git(
    cwd: Path,
    *args: str,
    epoch: int | None = None,
    author_email: str | None = None,
    input_text: str | None = None,
) -> str:
    import os

    env = {**os.environ, **_GIT_IDENTITY}
    if author_email is not None:
        env["GIT_AUTHOR_EMAIL"] = author_email
        env["GIT_COMMITTER_EMAIL"] = author_email
    if epoch is not None:
        stamp = f"{epoch} +0000"
        env["GIT_AUTHOR_DATE"] = stamp
        env["GIT_COMMITTER_DATE"] = stamp
    completed = subprocess.run(
        ["git", *args],
        cwd=cwd,
        env=env,
        input=input_text,
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise ExerciseError(f"git {' '.join(args)} failed: {completed.stderr.strip()}")
    return completed.stdout.strip()


def run_git(cwd: Path, *args: str, input_text: str | None = None) -> str:
    """Run one git command in ``cwd`` under the exercise identity; raise :class:`ExerciseError` when it fails.

    ``input_text`` is written to the command's standard input.
    """
    return _git(cwd, *args, input_text=input_text)


def _apply_commits(
    repo: Path, commits: list[dict[str, Any]], epoch: int, author_email: str | None = None
) -> int:
    for commit in commits:
        for relpath, content in commit.get("files", {}).items():
            target = repo / relpath
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
        _git(repo, "add", "-A")
        _git(
            repo,
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--allow-empty",
            "-m",
            commit["message"],
            epoch=epoch,
            author_email=author_email,
        )
        epoch += 60
    return epoch


def _creation_order(branches: dict[str, dict[str, Any]]) -> list[str]:
    """Order recipe branches so one cut from another recipe branch is created after it.

    Declaration order is kept otherwise; a JSON document whose keys were sorted
    must still materialize a branch after the branch it starts from.
    """
    ordered: list[str] = []
    pending = list(branches)
    while pending:
        ready = [name for name in pending if branches[name]["from"] not in pending]
        if not ready:
            raise ExerciseError(
                f"recipe branches start from one another in a cycle: {sorted(pending)}"
            )
        ordered += ready
        pending = [name for name in pending if name not in ready]
    return ordered


def materialize_snapshot(exercise: Exercise, into: Path) -> Path:
    """Build the exercise's working repo under ``into`` with a local bare origin."""
    if exercise.recipe is None:
        raise ExerciseError(f"exercise '{exercise.name}' has no snapshot recipe to materialize")
    recipe = exercise.recipe
    repo = into / "repo"
    origin = into / "origin.git"
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-b", recipe.default_branch)
    epoch = _apply_commits(repo, recipe.commits, _BASE_EPOCH)
    local_tips: dict[str, str] = {}
    for branch_name in _creation_order(recipe.branches):
        spec = recipe.branches[branch_name]
        _git(repo, "checkout", "-b", branch_name, str(spec["from"]))
        epoch = _apply_commits(repo, spec.get("commits", []), epoch, spec.get("author_email"))
        if spec.get("origin_commits"):
            local_tips[branch_name] = _git(repo, "rev-parse", "HEAD")
            epoch = _apply_commits(repo, spec["origin_commits"], epoch, spec.get("author_email"))
    _git(repo, "checkout", recipe.default_branch)
    origin.mkdir(parents=True, exist_ok=True)
    _git(origin, "init", "--bare", "-b", recipe.default_branch)
    _git(repo, "remote", "add", "origin", str(origin))
    if recipe.push:
        _git(repo, "push", "origin", "--all")
        for branch_name, spec in recipe.branches.items():
            if not spec.get("local", True):
                _git(repo, "branch", "-D", branch_name)
        for branch_name, local_tip in local_tips.items():
            # The origin keeps the commits; the local branch (and so any worktree added below) lacks them.
            _git(repo, "update-ref", f"refs/heads/{branch_name}", local_tip)
    if recipe.checkout is not None:
        _git(repo, "checkout", recipe.checkout)
    for relpath, branch in recipe.worktrees.items():
        _git(repo, "worktree", "add", str(repo / relpath), branch)
    _write_uncommitted(repo, recipe.uncommitted)
    validate_snapshot_repo(repo)
    return repo


def _write_uncommitted(repo: Path, uncommitted: dict[str, dict[str, str]]) -> None:
    """Write each recipe worktree's uncommitted files without staging or committing them."""
    for worktree_path, files in uncommitted.items():
        for relpath, content in files.items():
            target = repo / worktree_path / relpath
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")


def validate_snapshot_repo(snapshot_path: Path) -> None:
    """Refuse a snapshot that is not a git repo whose ``origin`` is a local bare repo."""
    if not snapshot_path.is_dir():
        raise ExerciseError(f"workspace snapshot is not a directory: {snapshot_path}")
    if not (snapshot_path / ".git").exists():
        raise ExerciseError(f"workspace snapshot is not a git repository: {snapshot_path}")
    origin_url = subprocess.run(
        ["git", "config", "--get", "remote.origin.url"],
        cwd=snapshot_path,
        capture_output=True,
        text=True,
        check=False,
    )
    if origin_url.returncode != 0 or not origin_url.stdout.strip():
        raise ExerciseError(f"workspace snapshot has no 'origin' remote: {snapshot_path}")
    origin_path = Path(origin_url.stdout.strip())
    if not origin_path.is_absolute():
        origin_path = (snapshot_path / origin_path).resolve()
    is_bare = (
        subprocess.run(
            ["git", "rev-parse", "--is-bare-repository"],
            cwd=origin_path,
            capture_output=True,
            text=True,
            check=False,
        )
        if origin_path.is_dir()
        else None
    )
    if is_bare is None or is_bare.returncode != 0 or is_bare.stdout.strip() != "true":
        raise ExerciseError(
            f"workspace snapshot origin remote is not a local bare repository: {origin_path}"
        )


def evaluate_checks(exercise: Exercise, run_result: dict[str, Any]) -> list[CheckResult]:
    """Evaluate every check of ``exercise`` against one run result.

    ``run_result`` carries ``status`` (str), ``node_outputs`` (node id to str)
    and ``workspace`` (Path), plus ``agent_nodes_ran`` (the agent node ids that ran, child
    pipelines included) when an ``agent_nodes_ran`` check needs it. Pure except for the
    ``command`` check type.
    """
    return [_evaluate_one(check, run_result) for check in exercise.checks]


def _evaluate_one(check: dict[str, Any], run_result: dict[str, Any]) -> CheckResult:
    check_type = check["type"]
    if check_type == "run_status":
        actual = run_result.get("status")
        return CheckResult(
            check,
            actual == check["equals"],
            f"run status was {actual!r}, expected {check['equals']!r}",
        )
    if check_type == "node_output_contains":
        output = run_result.get("node_outputs", {}).get(check["node"], "")
        return CheckResult(
            check,
            check["text"] in output,
            f"node {check['node']!r} output did not contain {check['text']!r}",
        )
    if check_type == "node_output_matches":
        output = run_result.get("node_outputs", {}).get(check["node"], "")
        return CheckResult(
            check,
            re.search(check["regex"], output) is not None,
            f"node {check['node']!r} output did not match {check['regex']!r}",
        )

    if check_type == "agent_nodes_ran":
        return _evaluate_agent_nodes_ran(check, run_result)

    workspace = Path(run_result["workspace"])
    if check_type == "file_exists":
        target = workspace / check["path"]
        return CheckResult(check, target.exists(), f"file did not exist: {target}")
    if check_type == "file_contains":
        target = workspace / check["path"]
        try:
            content = target.read_text(encoding="utf-8")
        except OSError:
            content = ""
        return CheckResult(
            check, check["text"] in content, f"file {target} did not contain {check['text']!r}"
        )
    if check_type == "command":
        completed = subprocess.run(
            check["run"], shell=True, cwd=workspace, capture_output=True, text=True, check=False
        )
        return CheckResult(
            check,
            completed.returncode == check["expect_exit"],
            f"command exited {completed.returncode}, expected {check['expect_exit']}: "
            f"{completed.stderr.strip()}",
        )
    raise ExerciseError(f"unhandled check type: {check_type!r}")


def _evaluate_agent_nodes_ran(check: dict[str, Any], run_result: dict[str, Any]) -> CheckResult:
    """Compare the agent node ids that ran with the declared set; any difference fails.

    ``optional`` names agent nodes whose running is a runtime branch of what a real agent finds (a revise
    that runs only when a reviewer raised a finding): each may run or not, and none excuses a missing ``nodes`` entry.
    """
    if "agent_nodes_ran" not in run_result:
        raise ExerciseError("run result carries no 'agent_nodes_ran' for an agent_nodes_ran check")
    expected = set(check["nodes"])
    actual = set(run_result["agent_nodes_ran"])
    unexpected = sorted(actual - expected - set(check.get("optional", [])))
    missing = sorted(expected - actual)
    return CheckResult(
        check,
        not unexpected and not missing,
        f"agent nodes that ran differ from the declared set: unexpected {unexpected}, "
        f"did not run {missing}",
    )
